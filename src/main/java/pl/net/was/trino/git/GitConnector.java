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
import io.airlift.slice.Slice;
import io.trino.plugin.base.classloader.ClassLoaderSafeConnectorAccessControl;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.spi.connector.Connector;
import io.trino.spi.connector.ConnectorAccessControl;
import io.trino.spi.connector.ConnectorInsertTableHandle;
import io.trino.spi.connector.ConnectorMergeTableHandle;
import io.trino.spi.connector.ConnectorMetadata;
import io.trino.spi.connector.ConnectorOutputMetadata;
import io.trino.spi.connector.ConnectorPageSinkProvider;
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
import io.trino.spi.connector.RetryMode;
import io.trino.spi.connector.RowChangeParadigm;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.connector.SystemTable;
import io.trino.spi.connector.TableFunctionApplicationResult;
import io.trino.spi.connector.WriterScalingOptions;
import io.trino.spi.function.BoundSignature;
import io.trino.spi.function.FunctionDependencyDeclaration;
import io.trino.spi.function.FunctionId;
import io.trino.spi.function.FunctionMetadata;
import io.trino.spi.function.FunctionProvider;
import io.trino.spi.function.SchemaFunctionName;
import io.trino.spi.function.table.ConnectorTableFunction;
import io.trino.spi.function.table.ConnectorTableFunctionHandle;
import io.trino.spi.procedure.Procedure;
import io.trino.spi.security.TrinoPrincipal;
import io.trino.spi.session.PropertyMetadata;
import io.trino.spi.statistics.ComputedStatistics;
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
    private final GitPageSinkProvider pageSinkProvider;
    private final Set<Procedure> procedures;
    private final Set<SystemTable> systemTables;
    private final Set<ConnectorTableFunction> tableFunctions;
    private final PinnedSnapshots pinnedSnapshots;
    private final GitFunctionProvider functionProvider;
    private final List<PropertyMetadata<?>> sessionProperties;
    private final Optional<ConnectorAccessControl> accessControl;

    @Inject
    public GitConnector(
            LifeCycleManager lifeCycleManager,
            GitMetadata metadata,
            GitSplitManager splitManager,
            GitPageSourceProvider pageSourceProvider,
            GitPageSinkProvider pageSinkProvider,
            Set<Procedure> procedures,
            Set<SystemTable> systemTables,
            Set<ConnectorTableFunction> tableFunctions,
            PinnedSnapshots pinnedSnapshots,
            GitFunctionProvider functionProvider,
            GitSessionProperties sessionProperties,
            Optional<ConnectorAccessControl> accessControl)
    {
        this.lifeCycleManager = requireNonNull(lifeCycleManager, "lifeCycleManager is null");
        this.metadata = requireNonNull(metadata, "metadata is null");
        this.splitManager = requireNonNull(splitManager, "splitManager is null");
        this.pageSourceProvider = requireNonNull(pageSourceProvider, "pageSourceProvider is null");
        this.pageSinkProvider = requireNonNull(pageSinkProvider, "pageSinkProvider is null");
        this.procedures = ImmutableSet.copyOf(requireNonNull(procedures, "procedures is null"));
        this.systemTables = ImmutableSet.copyOf(requireNonNull(systemTables, "systemTables is null"));
        this.tableFunctions = ImmutableSet.copyOf(requireNonNull(tableFunctions, "tableFunctions is null"));
        this.pinnedSnapshots = requireNonNull(pinnedSnapshots, "pinnedSnapshots is null");
        this.functionProvider = requireNonNull(functionProvider, "functionProvider is null");
        this.sessionProperties = List.copyOf(requireNonNull(sessionProperties, "sessionProperties is null").getSessionProperties());
        this.accessControl = requireNonNull(accessControl, "accessControl is null")
                .map(ac -> new ClassLoaderSafeConnectorAccessControl(ac, GitConnector.class.getClassLoader()));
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
    public ConnectorPageSinkProvider getPageSinkProvider()
    {
        return pageSinkProvider;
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
    public List<PropertyMetadata<?>> getSchemaProperties()
    {
        return GitSchemaProperties.getSchemaProperties();
    }

    @Override
    public ConnectorAccessControl getAccessControl()
    {
        return accessControl.orElseThrow(UnsupportedOperationException::new);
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
        public boolean schemaExists(ConnectorSession session, String schemaName)
        {
            return delegate.schemaExists(session, schemaName);
        }

        @Override
        public void createSchema(ConnectorSession session, String schemaName, Map<String, Object> properties, TrinoPrincipal owner)
        {
            delegate.createSchema(session, schemaName, properties, owner);
        }

        @Override
        public void dropSchema(ConnectorSession session, String schemaName, boolean cascade)
        {
            delegate.dropSchema(session, schemaName, cascade);
        }

        @Override
        public Map<String, Object> getSchemaProperties(ConnectorSession session, String schemaName)
        {
            return delegate.getSchemaProperties(session, schemaName);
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

        @Override
        public boolean supportsMissingColumnsOnInsert()
        {
            return delegate.supportsMissingColumnsOnInsert();
        }

        @Override
        public WriterScalingOptions getInsertWriterScalingOptions(ConnectorSession session, ConnectorTableHandle tableHandle)
        {
            return delegate.getInsertWriterScalingOptions(session, tableHandle);
        }

        @Override
        public ConnectorInsertTableHandle beginInsert(ConnectorSession session, ConnectorTableHandle tableHandle, List<ColumnHandle> columns, RetryMode retryMode)
        {
            return delegate.beginInsert(session, tableHandle, columns, retryMode);
        }

        @Override
        public Optional<ConnectorOutputMetadata> finishInsert(
                ConnectorSession session,
                ConnectorInsertTableHandle insertHandle,
                List<ConnectorTableHandle> sourceTableHandles,
                Collection<Slice> fragments,
                Collection<ComputedStatistics> computedStatistics)
        {
            return delegate.finishInsert(session, insertHandle, sourceTableHandles, fragments, computedStatistics);
        }

        @Override
        public RowChangeParadigm getRowChangeParadigm(ConnectorSession session, ConnectorTableHandle tableHandle)
        {
            return delegate.getRowChangeParadigm(session, tableHandle);
        }

        @Override
        public ColumnHandle getMergeRowIdColumnHandle(ConnectorSession session, ConnectorTableHandle tableHandle)
        {
            return delegate.getMergeRowIdColumnHandle(session, tableHandle);
        }

        @Override
        public ConnectorMergeTableHandle beginMerge(
                ConnectorSession session,
                ConnectorTableHandle tableHandle,
                Map<Integer, Collection<ColumnHandle>> updateCaseColumns,
                RetryMode retryMode)
        {
            return delegate.beginMerge(session, tableHandle, updateCaseColumns, retryMode);
        }

        @Override
        public Optional<ConnectorOutputMetadata> finishMerge(
                ConnectorSession session,
                ConnectorMergeTableHandle mergeTableHandle,
                List<ConnectorTableHandle> sourceTableHandles,
                Collection<Slice> fragments,
                Collection<ComputedStatistics> computedStatistics)
        {
            return delegate.finishMerge(session, mergeTableHandle, sourceTableHandles, fragments, computedStatistics);
        }
    }
}
