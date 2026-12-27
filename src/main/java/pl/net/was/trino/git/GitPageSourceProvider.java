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
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.CompletableFuture;

import static com.google.common.base.Throwables.getCausalChain;
import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static java.util.Objects.requireNonNull;
import static pl.net.was.trino.git.GitErrorCode.GIT_READ_ERROR;
import static pl.net.was.trino.git.GitSplitManager.validatePartialCloneSupport;
import static pl.net.was.trino.git.GitSplitManager.validateTableFunctionPartialCloneSupport;

public class GitPageSourceProvider
        implements ConnectorPageSourceProvider
{
    private final GitRepositoryManager repositoryManager;
    private final GitClient gitClient;
    private final Optional<GitFunctionProvider> functionProvider;

    @Inject
    public GitPageSourceProvider(GitRepositoryManager repositoryManager, GitClient gitClient, GitFunctionProvider functionProvider)
    {
        this(repositoryManager, gitClient, Optional.of(requireNonNull(functionProvider, "functionProvider is null")));
    }

    GitPageSourceProvider(GitRepositoryManager repositoryManager, GitClient gitClient)
    {
        this(repositoryManager, gitClient, Optional.empty());
    }

    private GitPageSourceProvider(GitRepositoryManager repositoryManager, GitClient gitClient, Optional<GitFunctionProvider> functionProvider)
    {
        this.repositoryManager = requireNonNull(repositoryManager, "repositoryManager is null");
        this.gitClient = requireNonNull(gitClient, "gitClient is null");
        this.functionProvider = requireNonNull(functionProvider, "functionProvider is null");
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
        boolean registeredSplitSnapshot = false;
        if (functionProvider.isPresent() && gitSplit.snapshot().refs().isPresent()) {
            functionProvider.orElseThrow().registerSplitSnapshot(session.getQueryId(), schemaName, gitSplit.snapshot());
            registeredSplitSnapshot = true;
        }

        try {
            ConnectorPageSource pageSource = createPageSourceInternal(
                    gitSplit,
                    gitTableHandle,
                    columns,
                    dynamicFilter,
                    memoryContext);
            if (registeredSplitSnapshot) {
                GitFunctionProvider provider = functionProvider.orElseThrow();
                return new SplitSnapshotPageSource(pageSource, () -> provider.unregisterSplitSnapshot(session.getQueryId(), schemaName));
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
        RepositorySpec spec = repositoryManager.getRepositorySpec(gitSplit.table().getSchemaName());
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
        Git repo = repositoryManager.getRepository(gitSplit.table().getSchemaName(), gitSplit.snapshot(), requiredObjectIds);
        GitRepositoryManager.RepositoryCapabilities capabilities = GitRepositoryManager.inspectRepository(repo.getRepository(), spec);
        validatePartialCloneSupport(spec, capabilities, gitTable, projectedColumns);

        TupleDomain<ColumnHandle> dynamicPredicate = dynamicFilter.getCurrentPredicate();
        TupleDomain<GitColumnHandle> effectiveConstraint = dynamicPredicate.isAll()
                ? gitTableHandle.constraint()
                : gitTableHandle.constraint().intersect(dynamicPredicate.transformKeys(GitColumnHandle.class::cast));
        if (effectiveConstraint.isNone()) {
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
        try {
            return gitClient.getReader(gitTable).createPageSource(projectedColumns, repo, refs, filter, dynamicFilter, memoryContext);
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
        Git repo = repositoryManager.getRepository(gitSplit.table().getSchemaName(), gitSplit.snapshot(), commitIds);
        GitRepositoryManager.RepositoryCapabilities capabilities = GitRepositoryManager.inspectRepository(repo.getRepository(), spec);
        validateTableFunctionPartialCloneSupport(spec, capabilities, functionSpec, projectedColumns);

        TupleDomain<ColumnHandle> dynamicPredicate = dynamicFilter.getCurrentPredicate();
        TupleDomain<GitColumnHandle> effectiveConstraint = dynamicPredicate.isAll()
                ? gitTableHandle.constraint()
                : gitTableHandle.constraint().intersect(dynamicPredicate.transformKeys(GitColumnHandle.class::cast));
        if (effectiveConstraint.isNone()) {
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
        return reader.createPageSource(projectedColumns, repo, List.of(), filter, dynamicFilter, memoryContext);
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

    private static final class SplitSnapshotPageSource
            implements ConnectorPageSource
    {
        private final ConnectorPageSource delegate;
        private final Runnable onClose;
        private boolean unregistered;

        private SplitSnapshotPageSource(ConnectorPageSource delegate, Runnable onClose)
        {
            this.delegate = delegate;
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
            return delegate.getNextSourcePage();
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
                if (!unregistered) {
                    unregistered = true;
                    onClose.run();
                }
            }
        }
    }
}
