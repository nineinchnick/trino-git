/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package pl.net.was.trino.git;

import com.google.common.collect.ImmutableSet;
import com.google.inject.Inject;
import io.airlift.bootstrap.LifeCycleManager;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.spi.connector.Connector;
import io.trino.spi.connector.ConnectorMetadata;
import io.trino.spi.connector.ConnectorPageSourceProvider;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ConnectorSplitManager;
import io.trino.spi.connector.ConnectorTableHandle;
import io.trino.spi.connector.ConnectorTableMetadata;
import io.trino.spi.connector.ConnectorTableProperties;
import io.trino.spi.connector.ConnectorTableVersion;
import io.trino.spi.connector.ConnectorTransactionHandle;
import io.trino.spi.connector.Constraint;
import io.trino.spi.connector.ConstraintApplicationResult;
import io.trino.spi.connector.LimitApplicationResult;
import io.trino.spi.connector.RelationColumnsMetadata;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.connector.SystemTable;
import io.trino.spi.connector.TableFunctionApplicationResult;
import io.trino.spi.function.BoundSignature;
import io.trino.spi.function.FunctionDependencyDeclaration;
import io.trino.spi.function.FunctionId;
import io.trino.spi.function.FunctionMetadata;
import io.trino.spi.function.FunctionProvider;
import io.trino.spi.function.SchemaFunctionName;
import io.trino.spi.function.table.ConnectorTableFunction;
import io.trino.spi.function.table.ConnectorTableFunctionHandle;
import io.trino.spi.procedure.Procedure;
import io.trino.spi.session.PropertyMetadata;
import io.trino.spi.statistics.TableStatistics;
import io.trino.spi.transaction.IsolationLevel;

import java.util.Collection;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.UnaryOperator;

import static java.util.Objects.requireNonNull;
import static java.util.UUID.randomUUID;

public class GitConnector
        implements Connector
{
    private final LifeCycleManager lifeCycleManager;
    private final GitMetadata metadata;
    private final GitSplitManager splitManager;
    private final GitPageSourceProvider pageSourceProvider;
    private final Set<Procedure> procedures;
    private final Set<SystemTable> systemTables;
    private final Set<ConnectorTableFunction> tableFunctions;
    private final PinnedSnapshots pinnedSnapshots;
    private final GitFunctionProvider functionProvider;
    private final List<PropertyMetadata<?>> sessionProperties;

    @Inject
    public GitConnector(
            LifeCycleManager lifeCycleManager,
            GitMetadata metadata,
            GitSplitManager splitManager,
            GitPageSourceProvider pageSourceProvider,
            Set<Procedure> procedures,
            Set<SystemTable> systemTables,
            Set<ConnectorTableFunction> tableFunctions,
            PinnedSnapshots pinnedSnapshots,
            GitFunctionProvider functionProvider,
            GitSessionProperties sessionProperties)
    {
        this.lifeCycleManager = requireNonNull(lifeCycleManager, "lifeCycleManager is null");
        this.metadata = requireNonNull(metadata, "metadata is null");
        this.splitManager = requireNonNull(splitManager, "splitManager is null");
        this.pageSourceProvider = requireNonNull(pageSourceProvider, "pageSourceProvider is null");
        this.procedures = ImmutableSet.copyOf(requireNonNull(procedures, "procedures is null"));
        this.systemTables = ImmutableSet.copyOf(requireNonNull(systemTables, "systemTables is null"));
        this.tableFunctions = ImmutableSet.copyOf(requireNonNull(tableFunctions, "tableFunctions is null"));
        this.pinnedSnapshots = requireNonNull(pinnedSnapshots, "pinnedSnapshots is null");
        this.functionProvider = requireNonNull(functionProvider, "functionProvider is null");
        this.sessionProperties = List.copyOf(requireNonNull(sessionProperties, "sessionProperties is null").getSessionProperties());
    }

    @Override
    public ConnectorTransactionHandle beginTransaction(IsolationLevel isolationLevel, boolean readOnly, boolean autoCommit)
    {
        GitTransactionHandle handle = new GitTransactionHandle(randomUUID());
        pinnedSnapshots.begin(handle);
        return handle;
    }

    @Override
    public void commit(ConnectorTransactionHandle transactionHandle)
    {
        pinnedSnapshots.release((GitTransactionHandle) transactionHandle);
    }

    @Override
    public void rollback(ConnectorTransactionHandle transactionHandle)
    {
        pinnedSnapshots.release((GitTransactionHandle) transactionHandle);
    }

    @Override
    public ConnectorMetadata getMetadata(ConnectorSession session, ConnectorTransactionHandle transactionHandle)
    {
        GitTransactionHandle gitTransaction = (GitTransactionHandle) transactionHandle;
        pinnedSnapshots.bindQuery(session.getQueryId(), gitTransaction);
        return new TransactionGitMetadata(metadata, pinnedSnapshots, functionProvider, gitTransaction);
    }

    @Override
    public ConnectorSplitManager getSplitManager()
    {
        return splitManager;
    }

    @Override
    public ConnectorPageSourceProvider getPageSourceProvider()
    {
        return pageSourceProvider;
    }

    @Override
    public Set<Procedure> getProcedures()
    {
        return procedures;
    }

    @Override
    public Set<SystemTable> getSystemTables()
    {
        return systemTables;
    }

    @Override
    public Set<ConnectorTableFunction> getTableFunctions()
    {
        return tableFunctions;
    }

    @Override
    public Optional<FunctionProvider> getFunctionProvider()
    {
        return Optional.of(functionProvider);
    }

    @Override
    public List<PropertyMetadata<?>> getSessionProperties()
    {
        return sessionProperties;
    }

    @Override
    public final void shutdown()
    {
        lifeCycleManager.stop();
    }

    private static final class TransactionGitMetadata
            implements ConnectorMetadata
    {
        private final GitMetadata delegate;
        private final PinnedSnapshots pinnedSnapshots;
        private final GitFunctionProvider functionProvider;
        private final GitTransactionHandle transaction;

        private TransactionGitMetadata(
                GitMetadata delegate,
                PinnedSnapshots pinnedSnapshots,
                GitFunctionProvider functionProvider,
                GitTransactionHandle transaction)
        {
            this.delegate = delegate;
            this.pinnedSnapshots = pinnedSnapshots;
            this.functionProvider = functionProvider;
            this.transaction = transaction;
        }

        @Override
        public void beginQuery(ConnectorSession session)
        {
            pinnedSnapshots.bindQuery(session.getQueryId(), transaction);
        }

        @Override
        public void cleanupQuery(ConnectorSession session)
        {
            pinnedSnapshots.unbindQuery(session.getQueryId(), transaction);
            functionProvider.cleanupQuery(session.getQueryId());
        }

        @Override
        public List<String> listSchemaNames(ConnectorSession session)
        {
            return delegate.listSchemaNames(session);
        }

        @Override
        public Collection<FunctionMetadata> listFunctions(ConnectorSession session, String schemaName)
        {
            return delegate.listFunctions(session, schemaName);
        }

        @Override
        public Collection<FunctionMetadata> getFunctions(ConnectorSession session, SchemaFunctionName name)
        {
            return delegate.getFunctions(session, name);
        }

        @Override
        public FunctionMetadata getFunctionMetadata(ConnectorSession session, FunctionId functionId)
        {
            pinnedSnapshots.markUsesScalarFunctions(session.getQueryId());
            return delegate.getFunctionMetadata(session, functionId);
        }

        @Override
        public FunctionDependencyDeclaration getFunctionDependencies(ConnectorSession session, FunctionId functionId, BoundSignature boundSignature)
        {
            pinnedSnapshots.markUsesScalarFunctions(session.getQueryId());
            return delegate.getFunctionDependencies(session, functionId, boundSignature);
        }

        @Override
        public GitTableHandle getTableHandle(ConnectorSession session, SchemaTableName tableName, Optional<ConnectorTableVersion> startVersion, Optional<ConnectorTableVersion> endVersion)
        {
            return delegate.getTableHandle(session, tableName, startVersion, endVersion);
        }

        @Override
        public Optional<TableFunctionApplicationResult<ConnectorTableHandle>> applyTableFunction(ConnectorSession session, ConnectorTableFunctionHandle handle)
        {
            return delegate.applyTableFunction(session, handle);
        }

        @Override
        public ConnectorTableMetadata getTableMetadata(ConnectorSession session, ConnectorTableHandle table)
        {
            return delegate.getTableMetadata(session, table);
        }

        @Override
        public List<SchemaTableName> listTables(ConnectorSession session, Optional<String> schemaName)
        {
            return delegate.listTables(session, schemaName);
        }

        @Override
        public Map<String, ColumnHandle> getColumnHandles(ConnectorSession session, ConnectorTableHandle tableHandle)
        {
            return delegate.getColumnHandles(session, tableHandle);
        }

        @Override
        public Iterator<RelationColumnsMetadata> streamRelationColumns(ConnectorSession session, Optional<String> schemaName, UnaryOperator<Set<SchemaTableName>> relationFilter)
        {
            return delegate.streamRelationColumns(session, schemaName, relationFilter);
        }

        @Override
        public ColumnMetadata getColumnMetadata(ConnectorSession session, ConnectorTableHandle tableHandle, ColumnHandle columnHandle)
        {
            return delegate.getColumnMetadata(session, tableHandle, columnHandle);
        }

        @Override
        public ConnectorTableProperties getTableProperties(ConnectorSession session, ConnectorTableHandle table)
        {
            return delegate.getTableProperties(session, table);
        }

        @Override
        public TableStatistics getTableStatistics(ConnectorSession session, ConnectorTableHandle tableHandle)
        {
            return delegate.getTableStatistics(session, tableHandle);
        }

        @Override
        public Optional<LimitApplicationResult<ConnectorTableHandle>> applyLimit(ConnectorSession session, ConnectorTableHandle tableHandle, long limit)
        {
            return delegate.applyLimit(session, tableHandle, limit);
        }

        @Override
        public Optional<ConstraintApplicationResult<ConnectorTableHandle>> applyFilter(ConnectorSession session, ConnectorTableHandle table, Constraint constraint)
        {
            return delegate.applyFilter(session, table, constraint);
        }
    }
}
