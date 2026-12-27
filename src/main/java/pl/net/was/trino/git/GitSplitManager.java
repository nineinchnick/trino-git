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
import org.eclipse.jgit.errors.AmbiguousObjectException;
import org.eclipse.jgit.errors.MissingObjectException;
import org.eclipse.jgit.lib.AbbreviatedObjectId;
import org.eclipse.jgit.lib.ObjectId;
import org.eclipse.jgit.lib.ObjectReader;
import org.eclipse.jgit.lib.Ref;
import org.eclipse.jgit.lib.Repository;
import org.eclipse.jgit.revwalk.RevCommit;
import org.eclipse.jgit.revwalk.RevObject;
import org.eclipse.jgit.revwalk.RevWalk;

import java.io.IOException;
import java.util.Collection;
import java.util.Iterator;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.function.Function;

import static io.trino.spi.StandardErrorCode.INVALID_ARGUMENTS;
import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.CompletableFuture.completedFuture;
import static org.eclipse.jgit.lib.Constants.HEAD;
import static org.eclipse.jgit.lib.Constants.OBJ_COMMIT;
import static org.eclipse.jgit.lib.Constants.R_HEADS;
import static org.eclipse.jgit.lib.Constants.R_REFS;
import static org.eclipse.jgit.lib.Constants.R_REMOTES;
import static org.eclipse.jgit.lib.Constants.R_TAGS;
import static pl.net.was.trino.git.CommitWalks.filterReachableCommits;
import static pl.net.was.trino.git.CommitWalks.walkCommits;
import static pl.net.was.trino.git.GitErrorCode.GIT_READ_ERROR;
import static pl.net.was.trino.git.GitMetadata.getIds;
import static pl.net.was.trino.git.GitMetadata.getPaths;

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
        GitClient.Table gitTable = GitClient.Table.fromName(table.tableName());
        RepositorySpec spec = repositoryManager.getRepositorySpec(table.schemaName());
        validatePartialCloneSupport(spec, new GitRepositoryManager.RepositoryCapabilities(spec.filter(), spec.cloneDepth().isPresent()), gitTable, List.of());
        Snapshot snapshot = pinnedSnapshots.get((GitTransactionHandle) transaction, table.schemaName());
        if (spec.mode() == RepositoryMode.LOCAL_DIRECT) {
            Repository repository = repositoryManager.getRepository(table.schemaName(), snapshot).getRepository();
            validatePartialCloneSupport(spec, GitRepositoryManager.inspectRepository(repository, spec), gitTable, List.of());
        }
        if (!usesDynamicFilter(gitTable, dynamicFilterColumns)) {
            return getSplitSource(table, snapshot, DynamicFilterSnapshot.EMPTY);
        }
        return new GitDynamicFilteringSplitSource(dynamicFilterSnapshot -> getSplitSource(table, snapshot, dynamicFilterSnapshot));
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
            DynamicFilterSnapshot dynamicFilterSnapshot)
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
            Snapshot objectSplitSnapshot = Snapshot.latest(snapshot.refreshGeneration());
            return new LazySplitSource(splits(table, objectSplitSnapshot, Optional.empty(), existingIds.iterator()), () -> {});
        }
        if (gitTable == GitClient.Table.FILES) {
            Repository repository = repositoryManager.getRepository(table.schemaName(), snapshot).getRepository();
            Optional<String> commitId = resolveFilesCommit(table.schemaName(), repository, snapshot, table.version());
            if (commitId.isEmpty()) {
                return new FixedSplitSource(List.of());
            }
            Snapshot singleCommitSnapshot = Snapshot.latest(snapshot.refreshGeneration());
            return new FixedSplitSource(List.of(newSplit(table, Optional.of(List.of(commitId.orElseThrow())), dynamicPaths, singleCommitSnapshot)));
        }
        if (!gitTable.isSplitByCommits()) {
            return new FixedSplitSource(List.of(newSplit(table, ids, dynamicPaths, snapshot)));
        }
        // commit-chunked splits carry explicit commit ids, so omit the full refs map to avoid duplicating it across every split
        Snapshot commitSplitSnapshot = Snapshot.latest(snapshot.refreshGeneration());
        if (ids.isPresent()) {
            List<String> requestedIds = ids.orElseThrow();
            if (requestedIds.isEmpty()) {
                return new FixedSplitSource(List.of());
            }
            Repository repository = repositoryManager.getRepository(table.schemaName(), snapshot).getRepository();
            try (RevWalk revWalk = new RevWalk(repository)) {
                revWalk.setRetainBody(false);
                List<String> reachableIds = filterReachableCommits(revWalk, snapshot.getRefs(repository), requestedIds);
                return new LazySplitSource(splits(table, commitSplitSnapshot, dynamicPaths, reachableIds.iterator()), () -> {});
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
            return new LazySplitSource(splits(table, commitSplitSnapshot, dynamicPaths, allCommitIds), revWalk::close);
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
                return Optional.of(resolveRefVersionCommit(repository, refs, target.ref().orElseThrow()));
            }
            return resolveTimestampCommit(schemaName, repository, refs, target.epochSeconds().orElseThrow());
        }
        catch (IOException e) {
            throw new TrinoException(GIT_READ_ERROR, "Failed to resolve version for files table", e);
        }
    }

    private static Optional<String> resolveHeadCommit(Repository repository, List<Ref> refs)
            throws IOException
    {
        Optional<ObjectId> headId = refs.stream()
                .filter(ref -> HEAD.equals(ref.getName()) && ref.getObjectId() != null)
                .map(Ref::getObjectId)
                .findFirst();
        if (headId.isEmpty()) {
            return Optional.empty();
        }
        try (RevWalk walk = new RevWalk(repository)) {
            walk.setRetainBody(false);
            RevObject peeled = TagsTable.peelTagChain(walk, walk.parseAny(headId.orElseThrow()));
            return peeled.getType() == OBJ_COMMIT ? Optional.of(walk.parseCommit(peeled).getName()) : Optional.empty();
        }
    }

    private static String resolveRefVersionCommit(Repository repository, List<Ref> refs, String refSpec)
            throws IOException
    {
        // follow gitrevisions(7) precedence: exact ref, refs/<name>, refs/tags/<name>, refs/heads/<name>, refs/remotes/<name>, refs/remotes/<name>/HEAD
        boolean resolvedFromRefs = true;
        ObjectId candidate = findRefObjectId(refs, refSpec)
                .or(() -> findRefObjectId(refs, R_REFS + refSpec))
                .or(() -> findRefObjectId(refs, R_TAGS + refSpec))
                .or(() -> findRefObjectId(refs, R_HEADS + refSpec))
                .or(() -> findRefObjectId(refs, R_REMOTES + refSpec))
                .or(() -> findRefObjectId(refs, R_REMOTES + refSpec + "/" + HEAD))
                .orElse(null);

        if (candidate == null && AbbreviatedObjectId.isId(refSpec) && refSpec.length() >= 4) {
            resolvedFromRefs = false;
            if (ObjectId.isId(refSpec)) {
                ObjectId exact = ObjectId.fromString(refSpec);
                if (repository.getObjectDatabase().has(exact)) {
                    candidate = exact;
                }
            }
            else {
                try (ObjectReader reader = repository.newObjectReader()) {
                    Collection<ObjectId> matches = reader.resolve(AbbreviatedObjectId.fromString(refSpec));
                    if (matches.size() == 1) {
                        candidate = matches.iterator().next();
                    }
                    else if (matches.size() > 1) {
                        throw new TrinoException(INVALID_ARGUMENTS, "Ambiguous version reference: " + refSpec);
                    }
                }
            }
        }
        if (candidate == null) {
            throw new TrinoException(INVALID_ARGUMENTS, "Unknown version reference: " + refSpec);
        }
        try (RevWalk walk = new RevWalk(repository)) {
            walk.setRetainBody(false);
            RevObject peeled = TagsTable.peelTagChain(walk, walk.parseAny(candidate));
            if (peeled.getType() != OBJ_COMMIT) {
                throw new TrinoException(INVALID_ARGUMENTS, "Version reference does not point to a commit: " + refSpec);
            }
            RevCommit commit = walk.parseCommit(peeled);
            String commitName = commit.getName();
            if (!resolvedFromRefs) {
                walk.reset();
                if (filterReachableCommits(walk, refs, List.of(commitName)).isEmpty()) {
                    throw new TrinoException(INVALID_ARGUMENTS, "Unknown version reference: " + refSpec);
                }
            }
            return commitName;
        }
        catch (MissingObjectException | AmbiguousObjectException e) {
            throw new TrinoException(INVALID_ARGUMENTS, "Unknown version reference: " + refSpec, e);
        }
    }

    private static Optional<ObjectId> findRefObjectId(List<Ref> refs, String name)
    {
        return refs.stream()
                .filter(ref -> name.equals(ref.getName()) && ref.getObjectId() != null)
                .map(Ref::getObjectId)
                .findFirst();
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
