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

import com.google.common.collect.ImmutableList;
import com.google.inject.Inject;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ConnectorPageSource;
import io.trino.spi.connector.ConnectorPageSourceProvider;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ConnectorSplit;
import io.trino.spi.connector.ConnectorTableCredentials;
import io.trino.spi.connector.ConnectorTableHandle;
import io.trino.spi.connector.ConnectorTransactionHandle;
import io.trino.spi.connector.DynamicFilter;
import io.trino.spi.connector.EmptyPageSource;
import io.trino.spi.connector.MemoryContext;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.predicate.TupleDomain;
import org.eclipse.jgit.api.Git;
import org.eclipse.jgit.errors.MissingObjectException;
import org.eclipse.jgit.lib.Ref;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.CompletableFuture;

import static com.google.common.base.Throwables.getCausalChain;
import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static java.util.Objects.requireNonNull;
import static pl.net.was.trino.git.GitErrorCode.GIT_CONFLICT;
import static pl.net.was.trino.git.GitErrorCode.GIT_READ_ERROR;
import static pl.net.was.trino.git.GitSplitManager.validatePartialCloneSupport;
import static pl.net.was.trino.git.GitSplitManager.validateTableFunctionPartialCloneSupport;

public class GitPageSourceProvider
        implements ConnectorPageSourceProvider
{
    private final GitRepositoryManager repositoryManager;
    private final GitClient gitClient;
    private final Optional<GitFunctionProvider> functionProvider;
    private final GitTracing tracing;

    @Inject
    public GitPageSourceProvider(
            GitRepositoryManager repositoryManager,
            GitClient gitClient,
            GitFunctionProvider functionProvider,
            GitTracing tracing)
    {
        this(repositoryManager, gitClient, Optional.of(requireNonNull(functionProvider, "functionProvider is null")), tracing);
    }

    GitPageSourceProvider(GitRepositoryManager repositoryManager, GitClient gitClient)
    {
        this(repositoryManager, gitClient, Optional.empty(), GitTracing.noop());
    }

    private GitPageSourceProvider(
            GitRepositoryManager repositoryManager,
            GitClient gitClient,
            Optional<GitFunctionProvider> functionProvider,
            GitTracing tracing)
    {
        this.repositoryManager = requireNonNull(repositoryManager, "repositoryManager is null");
        this.gitClient = requireNonNull(gitClient, "gitClient is null");
        this.functionProvider = requireNonNull(functionProvider, "functionProvider is null");
        this.tracing = requireNonNull(tracing, "tracing is null");
    }

    @Override
    public ConnectorPageSource createPageSource(
            ConnectorTransactionHandle transaction,
            ConnectorSession session,
            ConnectorSplit split,
            ConnectorTableHandle table,
            Optional<ConnectorTableCredentials> tableCredentials,
            List<ColumnHandle> columns,
            DynamicFilter dynamicFilter,
            MemoryContext memoryContext)
    {
        if (dynamicFilter.getCurrentPredicate().isNone()) {
            return new EmptyPageSource();
        }
        GitSplit gitSplit = (GitSplit) split;
        GitTableHandle gitTableHandle = (GitTableHandle) table;
        String schemaName = gitSplit.table().getSchemaName();
        RepositorySpec spec = gitSplit.repositorySpec()
                .map(repositoryManager::registerWorkerSplitSpec)
                .orElseGet(() -> repositoryManager.getRepositorySpec(schemaName));
        if (gitTableHandle.registrationId().isPresent()
                && !spec.registrationId().equals(gitTableHandle.registrationId().orElseThrow())) {
            throw new TrinoException(
                    GIT_CONFLICT,
                    "Schema '%s' was dropped and recreated during the query; retry the query".formatted(schemaName));
        }

        boolean registeredSplitSnapshot = false;
        if (functionProvider.isPresent() && gitSplit.snapshot().refs().isPresent()) {
            functionProvider.orElseThrow().registerSplitSnapshot(session.getQueryId(), schemaName, spec, gitSplit.snapshot());
            registeredSplitSnapshot = true;
        }

        try {
            ConnectorPageSource pageSource = createPageSourceInternal(
                    spec,
                    gitSplit,
                    gitTableHandle,
                    columns,
                    dynamicFilter,
                    memoryContext);
            if (registeredSplitSnapshot) {
                GitFunctionProvider provider = functionProvider.orElseThrow();
                return new ManagedPageSource(pageSource, null, null, () -> provider.unregisterSplitSnapshot(session.getQueryId(), schemaName));
            }
            return pageSource;
        }
        catch (Throwable t) {
            if (registeredSplitSnapshot) {
                functionProvider.orElseThrow().unregisterSplitSnapshot(session.getQueryId(), schemaName);
            }
            throw t;
        }
    }

    private ConnectorPageSource createPageSourceInternal(
            RepositorySpec spec,
            GitSplit gitSplit,
            GitTableHandle gitTableHandle,
            List<ColumnHandle> columns,
            DynamicFilter dynamicFilter,
            MemoryContext memoryContext)
    {
        ImmutableList.Builder<GitColumnHandle> handles = ImmutableList.builderWithExpectedSize(columns.size());
        for (ColumnHandle handle : columns) {
            handles.add((GitColumnHandle) handle);
        }

        List<GitColumnHandle> projectedColumns = handles.build();
        if (gitTableHandle.tableFunction().isPresent()) {
            return createTableFunctionPageSource(
                    gitSplit,
                    gitTableHandle,
                    gitTableHandle.tableFunction().orElseThrow(),
                    spec,
                    projectedColumns,
                    dynamicFilter,
                    memoryContext);
        }
        GitClient.Table gitTable = GitClient.Table.fromName(gitSplit.table().getTableName());
        validatePartialCloneSupport(spec, new GitRepositoryManager.RepositoryCapabilities(spec.filter(), spec.cloneDepth().isPresent()), gitTable, projectedColumns);
        Optional<List<String>> commitIds = gitSplit.commitIds();
        Optional<List<String>> requiredObjectIds = (gitTable.isSplitByCommits() || gitTable == GitClient.Table.OBJECTS || gitTable == GitClient.Table.FILES)
                ? commitIds
                : Optional.empty();
        GitRepositoryManager.RepositoryLease lease = repositoryManager.openRepositoryLease(spec, gitSplit.snapshot(), requiredObjectIds);
        boolean isDiffTable = gitTable == GitClient.Table.DIFFS || gitTable == GitClient.Table.DIFF_STATS;
        GitTracing.AsyncSpan diffSpan = isDiffTable
                ? tracing.startAsyncSpan("git.diff", spec.schemaName(), Map.of("git.table", gitTable.getName()))
                : null;
        try {
            Git repo = lease.git();
            GitRepositoryManager.RepositoryCapabilities capabilities = GitRepositoryManager.inspectRepository(lease.repository(), spec);
            validatePartialCloneSupport(spec, capabilities, gitTable, projectedColumns);

            TupleDomain<ColumnHandle> dynamicPredicate = dynamicFilter.getCurrentPredicate();
            TupleDomain<GitColumnHandle> effectiveConstraint = dynamicPredicate.isAll()
                    ? gitTableHandle.constraint()
                    : gitTableHandle.constraint().intersect(dynamicPredicate.transformKeys(GitColumnHandle.class::cast));
            if (effectiveConstraint.isNone()) {
                if (diffSpan != null) {
                    diffSpan.close();
                }
                lease.close();
                return new EmptyPageSource();
            }

            Optional<List<String>> paths = gitSplit.paths().or(() -> gitTable.getPathColumn()
                    .flatMap(pathColumn -> GitMetadata.getPaths(effectiveConstraint, pathColumn)));
            GitMetadata.CommitTimeBounds commitTimeBounds = GitMetadata.getCommitTimeBounds(effectiveConstraint);
            ScanFilter filter = ScanFilter.builder()
                    .setIds(commitIds)
                    .setPaths(paths)
                    .setPathPrefix(gitTable.getPathColumn().flatMap(pathColumn -> GitMetadata.getPathPrefix(effectiveConstraint, pathColumn)))
                    .setMaxDepth(GitMetadata.getMaxDepth(effectiveConstraint))
                    .setChangeTypes(GitMetadata.getChangeTypes(effectiveConstraint))
                    .setOldPaths(GitMetadata.getPaths(effectiveConstraint, "old_path_name"))
                    .setRefNames(GitMetadata.getRefNames(effectiveConstraint, gitTable))
                    .setMinCommitEpochSeconds(commitTimeBounds.minEpochSeconds())
                    .setMaxCommitEpochSeconds(commitTimeBounds.maxEpochSeconds())
                    .setLimit(gitTableHandle.limit())
                    .build();
            List<Ref> refs = readRefs(gitSplit, repo, commitIds);
            ConnectorPageSource delegate;
            try {
                delegate = gitClient.getReader(gitTable).createPageSource(projectedColumns, repo, refs, filter, dynamicFilter, memoryContext);
            }
            catch (TrinoException e) {
                if (gitTable == GitClient.Table.IDENTS
                        && capabilities.effectiveFilter().isPresent()
                        && getCausalChain(e).stream().anyMatch(MissingObjectException.class::isInstance)) {
                    throw new TrinoException(
                            NOT_SUPPORTED,
                            "Table 'idents' requires .mailmap blob which is omitted by partial clone filter '%s' on '%s'"
                                    .formatted(capabilities.effectiveFilter().orElseThrow(), spec.schemaName()),
                            e);
                }
                throw e;
            }
            return new ManagedPageSource(delegate, lease, diffSpan, null);
        }
        catch (Throwable t) {
            if (diffSpan != null) {
                diffSpan.recordFailure(t);
                diffSpan.close();
            }
            lease.close();
            throw t;
        }
    }

    private ConnectorPageSource createTableFunctionPageSource(
            GitSplit gitSplit,
            GitTableHandle gitTableHandle,
            GitTableFunctionSpec functionSpec,
            RepositorySpec spec,
            List<GitColumnHandle> projectedColumns,
            DynamicFilter dynamicFilter,
            MemoryContext memoryContext)
    {
        validateTableFunctionPartialCloneSupport(
                spec,
                new GitRepositoryManager.RepositoryCapabilities(spec.filter(), spec.cloneDepth().isPresent()),
                functionSpec,
                projectedColumns);
        Optional<List<String>> commitIds = gitSplit.commitIds();
        GitRepositoryManager.RepositoryLease lease = repositoryManager.openRepositoryLease(spec, gitSplit.snapshot(), commitIds);
        GitTracing.AsyncSpan diffSpan = functionSpec.kind() == GitTableFunctionSpec.Kind.DIFF
                ? tracing.startAsyncSpan("git.diff", spec.schemaName(), Map.of("git.table", functionSpec.kind().syntheticTableName()))
                : null;
        try {
            Git repo = lease.git();
            GitRepositoryManager.RepositoryCapabilities capabilities = GitRepositoryManager.inspectRepository(lease.repository(), spec);
            validateTableFunctionPartialCloneSupport(spec, capabilities, functionSpec, projectedColumns);

            TupleDomain<ColumnHandle> dynamicPredicate = dynamicFilter.getCurrentPredicate();
            TupleDomain<GitColumnHandle> effectiveConstraint = dynamicPredicate.isAll()
                    ? gitTableHandle.constraint()
                    : gitTableHandle.constraint().intersect(dynamicPredicate.transformKeys(GitColumnHandle.class::cast));
            if (effectiveConstraint.isNone()) {
                if (diffSpan != null) {
                    diffSpan.close();
                }
                lease.close();
                return new EmptyPageSource();
            }

            Optional<String> pathColumn = switch (functionSpec.kind()) {
                case DIFF -> Optional.of("path_name");
                case TREE, GREP -> Optional.of("path");
                case LOG, BLAME -> Optional.empty();
            };
            Optional<List<String>> paths = gitSplit.paths().or(() -> pathColumn
                    .flatMap(col -> GitMetadata.getPaths(effectiveConstraint, col)));
            ScanFilter filter = ScanFilter.builder()
                    .setIds(commitIds)
                    .setPaths(paths)
                    .setObjectIds(gitSplit.objectIds())
                    .setPathPrefix(pathColumn.flatMap(col -> GitMetadata.getPathPrefix(effectiveConstraint, col)))
                    .setMaxDepth(GitMetadata.getMaxDepth(effectiveConstraint))
                    .setChangeTypes(GitMetadata.getChangeTypes(effectiveConstraint))
                    .setOldPaths(GitMetadata.getPaths(effectiveConstraint, "old_path_name"))
                    .setLimit(gitTableHandle.limit())
                    .build();

            GitTableReader<?> reader = switch (functionSpec.kind()) {
                case LOG -> new LogTableFunctionReader(functionSpec);
                case DIFF -> new DiffTableFunctionReader(functionSpec, gitClient.getMaxPatchBytes());
                case BLAME -> new BlameTableFunctionReader(functionSpec, gitClient.getMaxBlobBytes());
                case TREE -> new TreeTableFunctionReader(gitClient.getTypeManager(), functionSpec);
                case GREP -> new GrepTableFunctionReader(functionSpec, gitClient.getMaxBlobBytes());
            };
            ConnectorPageSource delegate = reader.createPageSource(projectedColumns, repo, List.of(), filter, dynamicFilter, memoryContext);
            return new ManagedPageSource(delegate, lease, diffSpan, null);
        }
        catch (Throwable t) {
            if (diffSpan != null) {
                diffSpan.recordFailure(t);
                diffSpan.close();
            }
            lease.close();
            throw t;
        }
    }

    private static List<Ref> readRefs(GitSplit split, Git repo, Optional<List<String>> commitIds)
    {
        if (commitIds.isPresent()) {
            return List.of();
        }
        try {
            return split.snapshot().getRefs(repo.getRepository());
        }
        catch (IOException e) {
            throw new TrinoException(GIT_READ_ERROR, "Failed to read refs", e);
        }
    }

    private static final class ManagedPageSource
            implements ConnectorPageSource
    {
        private final ConnectorPageSource delegate;
        private final GitRepositoryManager.RepositoryLease lease;
        private final GitTracing.AsyncSpan span;
        private final Runnable onClose;
        private long pagesRead;
        private boolean closed;

        private ManagedPageSource(
                ConnectorPageSource delegate,
                GitRepositoryManager.RepositoryLease lease,
                GitTracing.AsyncSpan span,
                Runnable onClose)
        {
            this.delegate = delegate;
            this.lease = lease;
            this.span = span;
            this.onClose = onClose;
        }

        @Override
        public long getCompletedBytes()
        {
            return delegate.getCompletedBytes();
        }

        @Override
        public OptionalLong getCompletedPositions()
        {
            return delegate.getCompletedPositions();
        }

        @Override
        public long getReadTimeNanos()
        {
            return delegate.getReadTimeNanos();
        }

        @Override
        public boolean isFinished()
        {
            return delegate.isFinished();
        }

        @Override
        public SourcePage getNextSourcePage()
        {
            try {
                SourcePage page = delegate.getNextSourcePage();
                if (page != null) {
                    pagesRead++;
                }
                return page;
            }
            catch (Throwable t) {
                if (span != null) {
                    span.recordFailure(t);
                }
                throw t;
            }
        }

        @Override
        public CompletableFuture<?> isBlocked()
        {
            return delegate.isBlocked();
        }

        @Override
        public void close()
                throws IOException
        {
            try {
                delegate.close();
            }
            finally {
                if (!closed) {
                    closed = true;
                    try {
                        if (lease != null) {
                            lease.close();
                        }
                    }
                    finally {
                        try {
                            if (span != null) {
                                span.setAttribute("git.pages_read", pagesRead);
                                span.close();
                            }
                        }
                        finally {
                            if (onClose != null) {
                                onClose.run();
                            }
                        }
                    }
                }
            }
        }
    }
}
