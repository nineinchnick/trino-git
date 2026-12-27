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

import com.google.common.collect.AbstractIterator;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.Iterators;
import com.google.inject.Inject;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ConnectorSplit;
import io.trino.spi.connector.ConnectorSplitManager;
import io.trino.spi.connector.ConnectorSplitSource;
import io.trino.spi.connector.ConnectorTableHandle;
import io.trino.spi.connector.ConnectorTransactionHandle;
import io.trino.spi.connector.Constraint;
import io.trino.spi.connector.DynamicFilterSnapshot;
import io.trino.spi.connector.FixedSplitSource;
import io.trino.spi.predicate.TupleDomain;
import org.eclipse.jgit.lib.FileMode;
import org.eclipse.jgit.lib.ObjectId;
import org.eclipse.jgit.lib.Ref;
import org.eclipse.jgit.lib.Repository;
import org.eclipse.jgit.revwalk.RevCommit;
import org.eclipse.jgit.revwalk.RevWalk;
import org.eclipse.jgit.treewalk.TreeWalk;

import java.io.IOException;
import java.util.Iterator;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.function.Function;

import static io.trino.spi.StandardErrorCode.INVALID_ARGUMENTS;
import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static java.util.Locale.ENGLISH;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.CompletableFuture.completedFuture;
import static pl.net.was.trino.git.CommitWalks.filterReachableCommits;
import static pl.net.was.trino.git.CommitWalks.walkCommits;
import static pl.net.was.trino.git.GitErrorCode.GIT_READ_ERROR;
import static pl.net.was.trino.git.GitMetadata.getIds;
import static pl.net.was.trino.git.GitMetadata.getPaths;
import static pl.net.was.trino.git.GitRevisionResolver.mergeBase;
import static pl.net.was.trino.git.GitRevisionResolver.resolveCommitExpression;
import static pl.net.was.trino.git.GitRevisionResolver.resolveHeadCommit;
import static pl.net.was.trino.git.GitRevisionResolver.resolveOptionalCommit;
import static pl.net.was.trino.git.GitRevisionResolver.resolveRefCommit;

public class GitSplitManager
        implements ConnectorSplitManager
{
    // limit work per batch so the first splits return promptly on large repositories instead of walking up to 1M commits
    private static final int MAX_SPLITS_PER_BATCH = 16;

    private final PinnedSnapshots pinnedSnapshots;
    private final GitRepositoryManager repositoryManager;
    private final int commitsPerSplit;
    private final boolean splitAffinity;

    @Inject
    public GitSplitManager(PinnedSnapshots pinnedSnapshots, GitRepositoryManager repositoryManager, GitConfig config)
    {
        this.pinnedSnapshots = requireNonNull(pinnedSnapshots, "pinnedSnapshots is null");
        this.repositoryManager = requireNonNull(repositoryManager, "repositoryManager is null");
        this.commitsPerSplit = config.getCommitsPerSplit();
        this.splitAffinity = config.isSplitAffinity();
    }

    @Override
    public ConnectorSplitSource getSplits(
            ConnectorTransactionHandle transaction,
            ConnectorSession session,
            ConnectorTableHandle connectorTableHandle,
            Set<ColumnHandle> dynamicFilterColumns,
            Constraint constraint)
    {
        GitTableHandle table = (GitTableHandle) connectorTableHandle;
        RepositorySpec spec = repositoryManager.getRepositorySpec(table.schemaName());
        boolean includePinnedRefsInSplits = pinnedSnapshots.usesScalarFunctions(session.getQueryId());
        if (table.tableFunction().isPresent()) {
            GitTableFunctionSpec functionSpec = table.tableFunction().orElseThrow();
            validateTableFunctionPartialCloneSupport(spec, new GitRepositoryManager.RepositoryCapabilities(spec.filter(), spec.cloneDepth().isPresent()), functionSpec, List.of());
            Snapshot snapshot = pinnedSnapshots.get((GitTransactionHandle) transaction, table.schemaName());
            return getTableFunctionSplitSource(table, functionSpec, spec, snapshot, includePinnedRefsInSplits);
        }
        GitClient.Table gitTable = GitClient.Table.fromName(table.tableName());
        validatePartialCloneSupport(spec, new GitRepositoryManager.RepositoryCapabilities(spec.filter(), spec.cloneDepth().isPresent()), gitTable, List.of());
        Snapshot snapshot = pinnedSnapshots.get((GitTransactionHandle) transaction, table.schemaName());
        if (spec.mode() == RepositoryMode.LOCAL_DIRECT) {
            Repository repository = repositoryManager.getRepository(table.schemaName(), snapshot).getRepository();
            validatePartialCloneSupport(spec, GitRepositoryManager.inspectRepository(repository, spec), gitTable, List.of());
        }
        if (!usesDynamicFilter(gitTable, dynamicFilterColumns)) {
            return getSplitSource(table, snapshot, DynamicFilterSnapshot.EMPTY, includePinnedRefsInSplits);
        }
        return new GitDynamicFilteringSplitSource(dynamicFilterSnapshot -> getSplitSource(table, snapshot, dynamicFilterSnapshot, includePinnedRefsInSplits));
    }

    private static final int GREP_PATHS_PER_SPLIT = 256;
    private static final Set<String> TREE_PTF_BLOB_COLUMNS = Set.of("size", "is_binary", "attributes");

    static void validateTableFunctionPartialCloneSupport(
            RepositorySpec spec,
            GitRepositoryManager.RepositoryCapabilities capabilities,
            GitTableFunctionSpec functionSpec,
            List<GitColumnHandle> projectedColumns)
    {
        if (capabilities.shallow() && functionSpec.kind() == GitTableFunctionSpec.Kind.BLAME) {
            throw new TrinoException(
                    NOT_SUPPORTED,
                    "Table function 'blame' is not supported on shallow clone '%s' because shallow boundary commits truncate line history"
                            .formatted(spec.schemaName()));
        }
        if (capabilities.effectiveFilter().isEmpty()) {
            return;
        }
        String filter = capabilities.effectiveFilter().orElseThrow();
        boolean blobOnlyFilter = filter.startsWith("blob:");
        switch (functionSpec.kind()) {
            case LOG -> {
                if (functionSpec.path().isPresent() && !blobOnlyFilter) {
                    throw new TrinoException(
                            NOT_SUPPORTED,
                            "Table function 'log' with path filter is not supported on non-blob partial clone '%s' (filter='%s')"
                                    .formatted(spec.schemaName(), filter));
                }
            }
            case DIFF, BLAME, GREP -> throw new TrinoException(
                    NOT_SUPPORTED,
                    "Table function '%s' is not supported on filtered partial clone '%s' (filter='%s') because omitted objects are not fetched on demand"
                            .formatted(functionSpec.kind().name().toLowerCase(ENGLISH), spec.schemaName(), filter));
            case TREE -> {
                if (!blobOnlyFilter) {
                    throw new TrinoException(
                            NOT_SUPPORTED,
                            "Table function 'tree' is not supported on non-blob partial clone '%s' (filter='%s') because omitted trees are not fetched on demand"
                                    .formatted(spec.schemaName(), filter));
                }
                Optional<String> unsupportedColumn = projectedColumns.stream()
                        .map(GitColumnHandle::columnName)
                        .filter(TREE_PTF_BLOB_COLUMNS::contains)
                        .findFirst();
                if (unsupportedColumn.isPresent()) {
                    throw new TrinoException(
                            NOT_SUPPORTED,
                            "Column 'tree.%s' is not supported on filtered partial clone '%s' (filter='%s') because blobs may be omitted"
                                    .formatted(unsupportedColumn.orElseThrow(), spec.schemaName(), filter));
                }
            }
        }
    }

    private ConnectorSplitSource getTableFunctionSplitSource(
            GitTableHandle table,
            GitTableFunctionSpec functionSpec,
            RepositorySpec spec,
            Snapshot snapshot,
            boolean includePinnedRefsInSplits)
    {
        if (table.constraint().isNone()) {
            return new FixedSplitSource(List.of());
        }
        Repository repository = repositoryManager.getRepository(table.schemaName(), snapshot).getRepository();
        validateTableFunctionPartialCloneSupport(spec, GitRepositoryManager.inspectRepository(repository, spec), functionSpec, List.of());
        Snapshot singleSplitSnapshot = includePinnedRefsInSplits ? snapshot : Snapshot.latest(snapshot.refreshGeneration());
        try {
            List<Ref> refs = snapshot.getRefs(repository);
            return switch (functionSpec.kind()) {
                case LOG -> {
                    Optional<String> toCommit = resolveOptionalCommit(repository, refs, functionSpec.toRef().orElseThrow());
                    if (toCommit.isEmpty()) {
                        yield new FixedSplitSource(List.of());
                    }
                    ImmutableList.Builder<String> ids = ImmutableList.<String>builder().add(toCommit.orElseThrow());
                    if (functionSpec.fromRef().isPresent()) {
                        ids.add(resolveCommitExpression(repository, refs, functionSpec.fromRef().orElseThrow()));
                    }
                    yield new FixedSplitSource(List.of(newSplit(table, Optional.of(ids.build()), Optional.empty(), singleSplitSnapshot)));
                }
                case DIFF -> {
                    String toCommit = resolveCommitExpression(repository, refs, functionSpec.toRef().orElseThrow());
                    String fromRef = functionSpec.fromRef().orElseThrow();
                    String oldCommit;
                    if (functionSpec.threeDot()) {
                        oldCommit = mergeBase(repository, refs, fromRef, functionSpec.toRef().orElseThrow())
                                .orElseThrow(() -> new TrinoException(
                                        INVALID_ARGUMENTS,
                                        "No merge base found between '%s' and '%s'".formatted(fromRef, functionSpec.toRef().orElseThrow())));
                    }
                    else {
                        oldCommit = resolveCommitExpression(repository, refs, fromRef);
                    }
                    yield new FixedSplitSource(List.of(newSplit(table, Optional.of(List.of(toCommit, oldCommit)), Optional.empty(), singleSplitSnapshot)));
                }
                case BLAME, TREE -> {
                    Optional<String> targetCommit = resolveOptionalCommit(repository, refs, functionSpec.toRef().orElseThrow());
                    if (targetCommit.isEmpty()) {
                        yield new FixedSplitSource(List.of());
                    }
                    yield new FixedSplitSource(List.of(newSplit(table, Optional.of(List.of(targetCommit.orElseThrow())), Optional.empty(), singleSplitSnapshot)));
                }
                case GREP -> {
                    Optional<String> targetCommit = resolveOptionalCommit(repository, refs, functionSpec.toRef().orElseThrow());
                    if (targetCommit.isEmpty()) {
                        yield new FixedSplitSource(List.of());
                    }
                    yield buildGrepSplits(table, functionSpec, repository, targetCommit.orElseThrow(), singleSplitSnapshot);
                }
            };
        }
        catch (IOException e) {
            throw new TrinoException(GIT_READ_ERROR, "Failed to plan table function " + functionSpec.kind(), e);
        }
    }

    private record GrepTarget(String path, String objectId) {}

    private ConnectorSplitSource buildGrepSplits(
            GitTableHandle table,
            GitTableFunctionSpec functionSpec,
            Repository repository,
            String targetCommitId,
            Snapshot splitSnapshot)
            throws IOException
    {
        Optional<GlobMatcher> globMatcher = functionSpec.pathGlob().map(GlobMatcher::compile);
        Optional<Set<String>> discretePaths = getPaths(table.constraint(), "path").map(Set::copyOf);
        Optional<String> pathPrefix = GitMetadata.getPathPrefix(table.constraint(), "path");
        RevWalk walk = new RevWalk(repository);
        TreeWalk treeWalk = null;
        try {
            walk.setRetainBody(false);
            RevCommit commit = walk.parseCommit(ObjectId.fromString(targetCommitId));
            treeWalk = new TreeWalk(repository);
            treeWalk.addTree(commit.getTree());
            treeWalk.setRecursive(true);
            TreeWalk activeTreeWalk = treeWalk;
            Iterator<GrepTarget> targets = new AbstractIterator<>()
            {
                @Override
                protected GrepTarget computeNext()
                {
                    try {
                        while (activeTreeWalk.next()) {
                            FileMode mode = activeTreeWalk.getFileMode(0);
                            if (mode == FileMode.TREE || mode == FileMode.GITLINK) {
                                continue;
                            }
                            String path = activeTreeWalk.getPathString();
                            if (discretePaths.isPresent() && !discretePaths.orElseThrow().contains(path)) {
                                continue;
                            }
                            if (pathPrefix.isPresent() && !path.startsWith(pathPrefix.orElseThrow() + "/")) {
                                continue;
                            }
                            if (globMatcher.isPresent() && !globMatcher.orElseThrow().matches(path)) {
                                continue;
                            }
                            return new GrepTarget(path, activeTreeWalk.getObjectId(0).getName());
                        }
                        return endOfData();
                    }
                    catch (IOException e) {
                        throw new TrinoException(GIT_READ_ERROR, "Failed to walk tree for grep", e);
                    }
                }
            };
            Iterator<GitSplit> splits = Iterators.transform(
                    Iterators.partition(targets, GREP_PATHS_PER_SPLIT),
                    chunk -> {
                        ImmutableList.Builder<String> paths = ImmutableList.builderWithExpectedSize(chunk.size());
                        ImmutableList.Builder<String> objectIds = ImmutableList.builderWithExpectedSize(chunk.size());
                        for (GrepTarget target : chunk) {
                            paths.add(target.path());
                            objectIds.add(target.objectId());
                        }
                        return GitSplit.builder(table.toSchemaTableName(), splitSnapshot)
                                .setCommitIds(Optional.of(List.of(targetCommitId)))
                                .setPaths(Optional.of(paths.build()))
                                .setObjectIds(Optional.of(objectIds.build()))
                                .setSplitAffinity(splitAffinity)
                                .build();
                    });
            return new LazySplitSource(splits, () -> {
                try {
                    activeTreeWalk.close();
                }
                finally {
                    walk.close();
                }
            });
        }
        catch (Throwable t) {
            if (treeWalk != null) {
                treeWalk.close();
            }
            walk.close();
            throw t;
        }
    }

    private static final Set<String> FILES_BLOB_COLUMNS = Set.of("size", "is_binary", "contents", "text", "attributes");

    static void validatePartialCloneSupport(
            RepositorySpec spec,
            GitRepositoryManager.RepositoryCapabilities capabilities,
            GitClient.Table gitTable,
            List<GitColumnHandle> projectedColumns)
    {
        if (capabilities.shallow()
                && (gitTable == GitClient.Table.DIFF_STATS
                || gitTable == GitClient.Table.COMMIT_STATS
                || gitTable == GitClient.Table.DIFFS)) {
            throw new TrinoException(
                    NOT_SUPPORTED,
                    "Table '%s' is not supported on shallow clone '%s' because shallow boundary commits lack parent history"
                            .formatted(gitTable.getName(), spec.schemaName()));
        }
        if (capabilities.effectiveFilter().isEmpty()) {
            return;
        }
        String filter = capabilities.effectiveFilter().orElseThrow();
        if (gitTable == GitClient.Table.OBJECTS
                || gitTable == GitClient.Table.DIFF_STATS
                || gitTable == GitClient.Table.COMMIT_STATS
                || gitTable == GitClient.Table.DIFFS
                || gitTable == GitClient.Table.SUBMODULES
                || gitTable == GitClient.Table.NOTES) {
            throw new TrinoException(
                    NOT_SUPPORTED,
                    "Table '%s' is not supported on filtered partial clone '%s' (filter='%s') because omitted objects are not fetched on demand"
                            .formatted(gitTable.getName(), spec.schemaName(), filter));
        }
        boolean blobOnlyFilter = filter.startsWith("blob:");
        if (gitTable == GitClient.Table.TREES) {
            if (!blobOnlyFilter) {
                throw new TrinoException(
                        NOT_SUPPORTED,
                        "Table 'trees' is not supported on non-blob partial clone '%s' (filter='%s') because omitted trees are not fetched on demand"
                                .formatted(spec.schemaName(), filter));
            }
            if (projectedColumns.stream().anyMatch(column -> "attributes".equals(column.columnName()))) {
                throw new TrinoException(
                        NOT_SUPPORTED,
                        "Column 'trees.attributes' is not supported on filtered partial clone '%s' (filter='%s') because .gitattributes blobs may be omitted"
                                .formatted(spec.schemaName(), filter));
            }
        }
        if (gitTable == GitClient.Table.FILES) {
            if (!blobOnlyFilter) {
                throw new TrinoException(
                        NOT_SUPPORTED,
                        "Table 'files' is not supported on non-blob partial clone '%s' (filter='%s') because omitted trees are not fetched on demand"
                                .formatted(spec.schemaName(), filter));
            }
            Optional<String> unsupportedColumn = projectedColumns.stream()
                    .map(GitColumnHandle::columnName)
                    .filter(FILES_BLOB_COLUMNS::contains)
                    .findFirst();
            if (unsupportedColumn.isPresent()) {
                throw new TrinoException(
                        NOT_SUPPORTED,
                        "Column 'files.%s' is not supported on filtered partial clone '%s' (filter='%s') because blobs may be omitted"
                                .formatted(unsupportedColumn.orElseThrow(), spec.schemaName(), filter));
            }
        }
        if (gitTable == GitClient.Table.IDENTS && !blobOnlyFilter) {
            throw new TrinoException(
                    NOT_SUPPORTED,
                    "Table 'idents' is not supported on non-blob partial clone '%s' (filter='%s') because .mailmap trees may be omitted"
                            .formatted(spec.schemaName(), filter));
        }
    }

    private static boolean usesDynamicFilter(GitClient.Table gitTable, Set<ColumnHandle> dynamicFilterColumns)
    {
        if (dynamicFilterColumns.isEmpty()) {
            return false;
        }
        for (ColumnHandle column : dynamicFilterColumns) {
            String columnName = ((GitColumnHandle) column).columnName();
            if (gitTable.getIdColumn().map(columnName::equals).orElse(false)
                    || gitTable.getPathColumn().map(columnName::equals).orElse(false)
                    || ((gitTable == GitClient.Table.TREES || gitTable == GitClient.Table.FILES) && "depth".equals(columnName))) {
                return true;
            }
        }
        return false;
    }

    private ConnectorSplitSource getSplitSource(
            GitTableHandle table,
            Snapshot snapshot,
            DynamicFilterSnapshot dynamicFilterSnapshot,
            boolean includePinnedRefsInSplits)
    {
        GitClient.Table gitTable = GitClient.Table.fromName(table.tableName());
        if (gitTable.getIdColumn().isEmpty() && gitTable.getPathColumn().isEmpty()) {
            return new FixedSplitSource(List.of(newSplit(table, Optional.empty(), Optional.empty(), snapshot)));
        }

        TupleDomain<GitColumnHandle> dynamicPredicate = dynamicFilterSnapshot.currentPredicate().transformKeys(GitColumnHandle.class::cast);
        TupleDomain<GitColumnHandle> constraint = table.constraint().intersect(dynamicPredicate);
        if (constraint.isNone()) {
            return new FixedSplitSource(List.of());
        }
        Optional<List<String>> ids = gitTable.getIdColumn().flatMap(idColumn -> getIds(constraint, idColumn));
        // only serialize dynamic path filters in splits when the dynamic predicate narrows the path selection
        Optional<List<String>> staticPaths = gitTable.getPathColumn().flatMap(pathColumn -> getPaths(table.constraint(), pathColumn));
        Optional<List<String>> dynamicPaths = gitTable.getPathColumn()
                .filter(pathColumn -> hasDomainForColumn(dynamicPredicate, pathColumn))
                .flatMap(pathColumn -> getPaths(constraint, pathColumn))
                .filter(combined -> !Optional.of(combined).equals(staticPaths));
        Snapshot compactSplitSnapshot = includePinnedRefsInSplits ? snapshot : Snapshot.latest(snapshot.refreshGeneration());
        if (gitTable == GitClient.Table.OBJECTS && ids.isPresent()) {
            List<String> requestedIds = ids.orElseThrow();
            if (requestedIds.isEmpty()) {
                return new FixedSplitSource(List.of());
            }
            Repository repository = repositoryManager.getRepository(table.schemaName(), snapshot).getRepository();
            List<String> existingIds = filterExistingObjects(repository, requestedIds);
            if (existingIds.isEmpty()) {
                return new FixedSplitSource(List.of());
            }
            return new LazySplitSource(splits(table, compactSplitSnapshot, Optional.empty(), existingIds.iterator()), () -> {});
        }
        if (gitTable == GitClient.Table.FILES) {
            if (table.pinnedCommitId().isPresent()) {
                String pinnedId = table.pinnedCommitId().orElseThrow();
                if (pinnedId.equals(ObjectId.zeroId().getName())) {
                    return new FixedSplitSource(List.of());
                }
                return new FixedSplitSource(List.of(newSplit(table, Optional.of(List.of(pinnedId)), dynamicPaths, compactSplitSnapshot)));
            }
            Repository repository = repositoryManager.getRepository(table.schemaName(), snapshot).getRepository();
            Optional<String> commitId = resolveFilesCommit(table.schemaName(), repository, snapshot, table.version());
            if (commitId.isEmpty()) {
                return new FixedSplitSource(List.of());
            }
            return new FixedSplitSource(List.of(newSplit(table, Optional.of(List.of(commitId.orElseThrow())), dynamicPaths, compactSplitSnapshot)));
        }
        if (!gitTable.isSplitByCommits()) {
            return new FixedSplitSource(List.of(newSplit(table, ids, dynamicPaths, snapshot)));
        }
        // commit-chunked splits carry explicit commit ids, so omit the full refs map unless the query also calls scalar functions
        if (ids.isPresent()) {
            List<String> requestedIds = ids.orElseThrow();
            if (requestedIds.isEmpty()) {
                return new FixedSplitSource(List.of());
            }
            Repository repository = repositoryManager.getRepository(table.schemaName(), snapshot).getRepository();
            try (RevWalk revWalk = new RevWalk(repository)) {
                revWalk.setRetainBody(false);
                List<String> reachableIds = filterReachableCommits(revWalk, snapshot.getRefs(repository), requestedIds);
                return new LazySplitSource(splits(table, compactSplitSnapshot, dynamicPaths, reachableIds.iterator()), () -> {});
            }
            catch (IOException e) {
                throw new TrinoException(GIT_READ_ERROR, "Failed to read refs", e);
            }
        }
        // the coordinator has a clone with the pinned commits, since it read the refs from it
        Repository repository = repositoryManager.getRepository(table.schemaName(), snapshot).getRepository();
        RevWalk revWalk = new RevWalk(repository);
        revWalk.setRetainBody(false);
        try {
            Iterator<RevCommit> commitIterator = walkCommits(revWalk, snapshot.getRefs(repository), Optional.empty());
            Iterator<String> allCommitIds = Iterators.transform(commitIterator, RevCommit::getName);
            if (table.limit().isPresent()
                    && (gitTable == GitClient.Table.COMMITS || gitTable == GitClient.Table.COMMIT_STATS)
                    && !GitMetadata.getCommitTimeBounds(table.constraint()).isBounded()) {
                allCommitIds = limitIterator(allCommitIds, table.limit().orElseThrow());
            }
            return new LazySplitSource(splits(table, compactSplitSnapshot, dynamicPaths, allCommitIds), revWalk::close);
        }
        catch (IOException e) {
            revWalk.close();
            throw new TrinoException(GIT_READ_ERROR, "Failed to read refs", e);
        }
        catch (Throwable t) {
            revWalk.close();
            throw t;
        }
    }

    private static Optional<String> resolveFilesCommit(String schemaName, Repository repository, Snapshot snapshot, Optional<GitTableHandle.TableVersion> version)
    {
        try {
            List<Ref> refs = snapshot.getRefs(repository);
            if (version.isEmpty()) {
                return resolveHeadCommit(repository, refs);
            }
            GitTableHandle.TableVersion target = version.orElseThrow();
            if (target.kind() == GitTableHandle.TableVersion.Kind.REF) {
                return Optional.of(resolveRefCommit(repository, refs, target.ref().orElseThrow()));
            }
            return resolveTimestampCommit(schemaName, repository, refs, target.epochSeconds().orElseThrow());
        }
        catch (IOException e) {
            throw new TrinoException(GIT_READ_ERROR, "Failed to resolve version for files table", e);
        }
    }

    private static Optional<String> resolveTimestampCommit(String schemaName, Repository repository, List<Ref> refs, long targetEpochSeconds)
            throws IOException
    {
        Optional<String> headCommitId = resolveHeadCommit(repository, refs);
        if (headCommitId.isEmpty()) {
            return Optional.empty();
        }
        Set<ObjectId> shallowCommits = repository.getObjectDatabase().getShallowCommits();
        try (RevWalk walk = new RevWalk(repository)) {
            // follow first-parent mainline history of HEAD so time-travel does not jump onto unmerged side branches
            RevCommit commit = walk.parseCommit(ObjectId.fromString(headCommitId.orElseThrow()));
            while (commit != null) {
                long commitEpochSeconds = commit.getCommitterIdent().getWhenAsInstant().getEpochSecond();
                RevCommit firstParent = commit.getParentCount() > 0 ? commit.getParent(0) : null;
                commit.disposeBody();
                if (commitEpochSeconds <= targetEpochSeconds) {
                    return Optional.of(commit.getName());
                }
                if (firstParent == null && !shallowCommits.isEmpty() && shallowCommits.contains(commit)) {
                    throw new TrinoException(
                            NOT_SUPPORTED,
                            "Cannot resolve FOR TIMESTAMP AS OF before shallow clone boundary on '%s'".formatted(schemaName));
                }
                commit = firstParent != null ? walk.parseCommit(firstParent) : null;
            }
            return Optional.empty();
        }
    }

    private Iterator<GitSplit> splits(GitTableHandle table, Snapshot snapshot, Optional<List<String>> paths, Iterator<String> commitIds)
    {
        return Iterators.transform(
                Iterators.partition(commitIds, commitsPerSplit),
                chunk -> newSplit(table, Optional.of(chunk), paths, snapshot));
    }

    private GitSplit newSplit(GitTableHandle table, Optional<List<String>> commitIds, Optional<List<String>> paths, Snapshot snapshot)
    {
        return GitSplit.builder(table.toSchemaTableName(), snapshot)
                .setCommitIds(commitIds)
                .setPaths(paths)
                .setSplitAffinity(splitAffinity)
                .build();
    }

    private static <T> Iterator<T> limitIterator(Iterator<T> delegate, long limit)
    {
        return new AbstractIterator<>()
        {
            private long returned;

            @Override
            protected T computeNext()
            {
                if (returned >= limit || !delegate.hasNext()) {
                    return endOfData();
                }
                returned++;
                return delegate.next();
            }
        };
    }

    private static boolean hasDomainForColumn(TupleDomain<GitColumnHandle> predicate, String columnName)
    {
        return predicate.getDomains()
                .map(domains -> domains.keySet().stream().anyMatch(column -> column.columnName().equals(columnName)))
                .orElse(false);
    }

    private static List<String> filterExistingObjects(Repository repository, List<String> requestedIds)
    {
        ImmutableList.Builder<String> existing = ImmutableList.builder();
        try {
            for (String id : requestedIds) {
                if (repository.getObjectDatabase().has(ObjectId.fromString(id))) {
                    existing.add(id);
                }
            }
        }
        catch (IOException e) {
            throw new TrinoException(GIT_READ_ERROR, "Failed to check objects", e);
        }
        return existing.build();
    }

    /**
     * Creates splits only when they are requested, so all commit ids of a large repository are never in memory at once.
     */
    private static class LazySplitSource
            implements ConnectorSplitSource
    {
        private final Iterator<GitSplit> splits;
        private final Runnable onClose;
        private boolean closed;

        private LazySplitSource(Iterator<GitSplit> splits, Runnable onClose)
        {
            this.splits = requireNonNull(splits, "splits is null");
            this.onClose = requireNonNull(onClose, "onClose is null");
        }

        @Override
        public synchronized CompletableFuture<List<ConnectorSplit>> getNextBatch(int maxSize, DynamicFilterSnapshot dynamicFilterSnapshot)
        {
            if (closed) {
                return completedFuture(List.of());
            }
            if (dynamicFilterSnapshot.currentPredicate().isNone()) {
                close();
                return completedFuture(List.of());
            }
            int limit = Math.min(maxSize, MAX_SPLITS_PER_BATCH);
            ImmutableList.Builder<ConnectorSplit> batch = ImmutableList.builder();
            for (int i = 0; i < limit && splits.hasNext(); i++) {
                batch.add(splits.next());
            }
            return completedFuture(batch.build());
        }

        @Override
        public synchronized void close()
        {
            if (closed) {
                return;
            }
            closed = true;
            onClose.run();
        }

        @Override
        public synchronized boolean isFinished()
        {
            return closed || !splits.hasNext();
        }
    }

    private static class GitDynamicFilteringSplitSource
            implements ConnectorSplitSource
    {
        private static final long DYNAMIC_FILTERING_WAIT_TIMEOUT_MILLIS = 20_000;

        private final Function<DynamicFilterSnapshot, ConnectorSplitSource> splitSourceFactory;
        private ConnectorSplitSource delegateSplitSource;
        private boolean closed;

        private GitDynamicFilteringSplitSource(Function<DynamicFilterSnapshot, ConnectorSplitSource> splitSourceFactory)
        {
            this.splitSourceFactory = requireNonNull(splitSourceFactory, "splitSourceFactory is null");
        }

        @Override
        public long getRequestedDynamicFilterWaitTimeoutMillis()
        {
            return DYNAMIC_FILTERING_WAIT_TIMEOUT_MILLIS;
        }

        @Override
        public synchronized CompletableFuture<List<ConnectorSplit>> getNextBatch(int maxSize, DynamicFilterSnapshot dynamicFilterSnapshot)
        {
            if (closed) {
                return completedFuture(List.of());
            }
            if (delegateSplitSource == null) {
                delegateSplitSource = splitSourceFactory.apply(dynamicFilterSnapshot);
            }
            return delegateSplitSource.getNextBatch(maxSize, dynamicFilterSnapshot);
        }

        @Override
        public synchronized void close()
        {
            if (closed) {
                return;
            }
            closed = true;
            if (delegateSplitSource != null) {
                delegateSplitSource.close();
            }
        }

        @Override
        public synchronized boolean isFinished()
        {
            return closed || (delegateSplitSource != null && delegateSplitSource.isFinished());
        }
    }
}
