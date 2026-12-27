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

import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;
import com.google.inject.Inject;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.spi.statistics.ColumnStatistics;
import io.trino.spi.statistics.Estimate;
import io.trino.spi.statistics.TableStatistics;
import io.trino.spi.type.FixedWidthType;
import org.eclipse.jgit.lib.Ref;
import org.eclipse.jgit.lib.Repository;
import org.eclipse.jgit.revwalk.RevCommit;
import org.eclipse.jgit.revwalk.RevObject;
import org.eclipse.jgit.revwalk.RevWalk;
import org.eclipse.jgit.treewalk.TreeWalk;

import java.io.IOException;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

import static java.util.Objects.requireNonNull;
import static org.eclipse.jgit.lib.Constants.HEAD;
import static org.eclipse.jgit.lib.Constants.OBJ_COMMIT;
import static org.eclipse.jgit.lib.Constants.R_HEADS;
import static org.eclipse.jgit.lib.Constants.R_TAGS;

/**
 * Computes lightweight, revision-cached table and column row-count estimates so Trino's optimizer can reorder joins
 * (for example placing commits on the build side when joined with trees or diff_stats).
 */
public class GitTableStatistics
{
    private static final int MAX_COUNTED_COMMITS = 50_000;
    private static final int MAX_COUNTED_TREE_ENTRIES = 100_000;
    private static final double ESTIMATED_FILES_PER_COMMIT = 4.0;
    private static final int MAX_CACHED_STATS = 512;

    private final GitRepositoryManager repositoryManager;
    private final RefreshGenerations refreshGenerations;
    private final Cache<String, CachedStats> cache = CacheBuilder.newBuilder()
            .maximumSize(MAX_CACHED_STATS)
            .expireAfterAccess(Duration.ofMinutes(30))
            .build();
    private final ConcurrentMap<StatsKey, CompletableFuture<RepoStats>> inFlight = new ConcurrentHashMap<>();

    @Inject
    public GitTableStatistics(GitRepositoryManager repositoryManager, RefreshGenerations refreshGenerations)
    {
        this.repositoryManager = requireNonNull(repositoryManager, "repositoryManager is null");
        this.refreshGenerations = requireNonNull(refreshGenerations, "refreshGenerations is null");
    }

    public void evict(String repositoryKey)
    {
        cache.invalidate(requireNonNull(repositoryKey, "repositoryKey is null"));
    }

    public TableStatistics getTableStatistics(GitTableHandle handle, GitTable gitTable)
    {
        GitClient.Table table = GitClient.Table.fromName(handle.tableName());
        if (handle.constraint().isNone()) {
            return buildStatistics(table, gitTable, 0.0, 0.0, new RepoStats(0, 0, 0, 0, 0));
        }
        Optional<List<String>> ids = table.getIdColumn().flatMap(idColumn -> GitMetadata.getIds(handle.constraint(), idColumn));
        if (ids.isPresent() && ids.orElseThrow().isEmpty()) {
            return buildStatistics(table, gitTable, 0.0, 0.0, new RepoStats(0, 0, 0, 0, 0));
        }

        RepoStats stats = getRepoStats(handle.schemaName());
        if (stats == null) {
            return TableStatistics.empty();
        }
        double commitsEstimate = ids.isPresent() ? ids.orElseThrow().size() : (double) stats.commitCount();
        double rowCount = switch (table) {
            case BRANCHES -> estimateRefTable(handle, stats.branchCount());
            case TAGS -> estimateRefTable(handle, stats.tagCount());
            case REFS -> estimateRefTable(handle, stats.refCount());
            case COMMITS, COMMIT_STATS -> commitsEstimate;
            case IDENTS -> Math.max(1.0, Math.min((double) stats.commitCount(), Math.ceil(stats.commitCount() / 10.0)));
            case DIFF_STATS, DIFFS -> commitsEstimate * ESTIMATED_FILES_PER_COMMIT;
            case TREES -> commitsEstimate * Math.max(1.0, (double) stats.headTreeEntries());
            case FILES -> Math.max(1.0, (double) stats.headTreeEntries());
            case OBJECTS -> ids.isPresent()
                    ? ids.orElseThrow().size()
                    : Math.max((double) stats.headTreeEntries(), stats.commitCount() * 2.0);
            case SUBMODULES -> Math.max(1.0, commitsEstimate);
            case NOTES -> Math.max(1.0, Math.ceil(stats.commitCount() / 10.0));
            case CONFIG -> 10.0;
            case REFLOG -> Math.max(1.0, (double) stats.branchCount() * 2.0);
        };
        if (handle.limit().isPresent()) {
            rowCount = Math.min(rowCount, (double) handle.limit().orElseThrow());
        }
        return buildStatistics(table, gitTable, rowCount, commitsEstimate, stats);
    }

    private static TableStatistics buildStatistics(
            GitClient.Table table,
            GitTable gitTable,
            double rowCount,
            double commitsEstimate,
            RepoStats stats)
    {
        TableStatistics.Builder builder = TableStatistics.builder()
                .setRowCount(Estimate.of(rowCount));
        List<ColumnMetadata> columns = gitTable.columnsMetadata();
        for (int index = 0; index < columns.size(); index++) {
            ColumnMetadata column = columns.get(index);
            GitColumnHandle handle = new GitColumnHandle(column.getName(), column.getType(), index);
            builder.setColumnStatistics(handle, estimateColumnStatistics(table, column, rowCount, commitsEstimate, stats));
        }
        return builder.build();
    }

    private static ColumnStatistics estimateColumnStatistics(
            GitClient.Table table,
            ColumnMetadata column,
            double rowCount,
            double commitsEstimate,
            RepoStats stats)
    {
        double distinctValues = estimateDistinctValues(table, column.getName(), rowCount, commitsEstimate, stats);
        ColumnStatistics.Builder builder = ColumnStatistics.builder()
                .setDistinctValuesCount(Estimate.of(distinctValues));
        if (rowCount == 0.0 || isNonNullColumn(table, column.getName())) {
            builder.setNullsFraction(Estimate.zero());
        }
        if (!(column.getType() instanceof FixedWidthType)) {
            builder.setDataSize(Estimate.of(rowCount * averageBytes(column.getName())));
        }
        return builder.build();
    }

    private static boolean isNonNullColumn(GitClient.Table table, String columnName)
    {
        return switch (table) {
            case COMMITS -> !columnName.equals("signature_type") && !columnName.equals("signature");
            case COMMIT_STATS -> !columnName.equals("similarity_score");
            case TREES -> true;
            case FILES -> !columnName.equals("size")
                    && !columnName.equals("is_binary")
                    && !columnName.equals("contents")
                    && !columnName.equals("text");
            case BRANCHES -> !columnName.equals("is_merged") && !columnName.equals("ahead_of_head") && !columnName.equals("behind_head");
            case TAGS -> columnName.equals("object_id")
                    || columnName.equals("name")
                    || columnName.equals("is_annotated")
                    || columnName.equals("target_type")
                    || columnName.equals("is_signed");
            case REFS -> columnName.equals("name") || columnName.equals("ref_type") || columnName.equals("is_symbolic");
            case DIFF_STATS -> columnName.equals("commit_id") || columnName.equals("change_type") || columnName.equals("similarity_score");
            case DIFFS -> columnName.equals("commit_id")
                    || columnName.equals("change_type")
                    || columnName.equals("similarity_score")
                    || columnName.equals("patch")
                    || columnName.equals("is_truncated")
                    || columnName.equals("hunks");
            case OBJECTS -> columnName.equals("object_id") || columnName.equals("size") || columnName.equals("is_binary");
            case SUBMODULES -> columnName.equals("commit_id") || columnName.equals("path");
            case NOTES -> !columnName.equals("contents");
            case CONFIG -> !columnName.equals("subsection") && !columnName.equals("value");
            case REFLOG -> true;
            case IDENTS -> true;
        };
    }

    private static double estimateDistinctValues(
            GitClient.Table table,
            String columnName,
            double rowCount,
            double commitsEstimate,
            RepoStats stats)
    {
        if (rowCount == 0.0) {
            return 0.0;
        }
        return switch (columnName) {
            case "commit_id", "tree_id" -> Math.min(rowCount, Math.max(1.0, commitsEstimate));
            case "object_id" -> table == GitClient.Table.TREES
                    ? Math.min(rowCount, Math.max(1.0, stats.headTreeEntries() * 2.0))
                    : rowCount;
            case "path_name", "old_path_name", "file_name" -> Math.min(rowCount, Math.max(1.0, (double) stats.headTreeEntries()));
            case "author_name", "author_email", "committer_name", "committer_email", "email" -> Math.min(rowCount, Math.max(1.0, Math.ceil(commitsEstimate / 10.0)));
            case "change_type", "file_mode", "mode" -> Math.min(rowCount, 5.0);
            case "is_merged", "is_head", "is_merge", "is_signed", "is_annotated", "is_binary", "is_symbolic", "is_truncated" -> Math.min(rowCount, 2.0);
            case "depth" -> Math.min(rowCount, 10.0);
            default -> rowCount;
        };
    }

    private static double averageBytes(String columnName)
    {
        return switch (columnName) {
            case "object_id", "commit_id", "tree_id", "old_commit_id", "old_object_id", "peeled_object_id", "target_object_id", "note_object_id", "submodule_commit_id" -> 40.0;
            case "message" -> 64.0;
            case "subject", "comment" -> 48.0;
            case "path", "path_name", "old_path_name", "directory" -> 32.0;
            case "contents", "text", "patch" -> 1024.0;
            case "signature" -> 512.0;
            case "file_name", "name", "short_name", "ref_name", "note_ref", "author_name", "committer_name", "author_email", "committer_email", "email", "tagger_name", "tagger_email", "who_name", "who_email" -> 24.0;
            default -> 16.0;
        };
    }

    private static double estimateRefTable(GitTableHandle handle, long totalRefs)
    {
        Optional<List<String>> names = GitMetadata.getValues(handle.constraint(), "name");
        if (names.isPresent()) {
            return Math.min(totalRefs, names.orElseThrow().size());
        }
        return totalRefs;
    }

    private RepoStats getRepoStats(String schemaName)
    {
        long generation = refreshGenerations.get(schemaName);
        String repositoryKey = repositoryManager.getRepositoryKey(schemaName);
        long revision = repositoryManager.getRepositoryRevision(schemaName);
        CachedStats cached = cache.getIfPresent(repositoryKey);
        if (cached != null
                && revision != 0L
                && cached.generation() == generation
                && cached.revision() == revision
                && repositoryManager.isFreshForLatest(schemaName, generation)) {
            return cached.stats();
        }
        StatsKey key = new StatsKey(repositoryKey, generation);
        CompletableFuture<RepoStats> existing = inFlight.get(key);
        if (existing != null) {
            return existing.join();
        }
        CompletableFuture<RepoStats> created = new CompletableFuture<>();
        existing = inFlight.putIfAbsent(key, created);
        if (existing != null) {
            return existing.join();
        }
        try (GitRepositoryManager.RepositoryLease lease = repositoryManager.openRepositoryLease(schemaName, Snapshot.latest(generation), Optional.empty())) {
            Repository repository = lease.repository();
            long updatedRevision = repositoryManager.getRepositoryRevision(schemaName);
            CachedStats refreshed = cache.getIfPresent(repositoryKey);
            if (refreshed != null && updatedRevision != 0L && refreshed.generation() == generation && refreshed.revision() == updatedRevision) {
                created.complete(refreshed.stats());
                return refreshed.stats();
            }
            RepoStats computed = computeRepoStats(repository);
            CachedStats next = new CachedStats(generation, updatedRevision, computed);
            cache.asMap().compute(repositoryKey, (_, current) ->
                    current != null && (current.generation() > next.generation() || (current.generation() == next.generation() && current.revision() > next.revision()))
                            ? current
                            : next);
            created.complete(computed);
            return computed;
        }
        catch (RuntimeException | IOException _) {
            created.complete(null);
            return null;
        }
        catch (Throwable t) {
            created.completeExceptionally(t);
            throw t;
        }
        finally {
            inFlight.remove(key, created);
        }
    }

    private static RepoStats computeRepoStats(Repository repository)
            throws IOException
    {
        List<Ref> refs = repository.getRefDatabase().getRefs().stream()
                .filter(GitWriteGuard::isPublishedRef)
                .toList();
        long branchCount = 0;
        long tagCount = 0;
        Ref headRef = null;
        for (Ref ref : refs) {
            String name = ref.getName();
            if (name.startsWith(R_HEADS)) {
                branchCount++;
            }
            else if (name.startsWith(R_TAGS)) {
                tagCount++;
            }
            else if (name.equals(HEAD)) {
                headRef = ref;
            }
        }

        long commitCount = 0;
        long headTreeEntries = 0;
        try (RevWalk revWalk = new RevWalk(repository)) {
            revWalk.setRetainBody(false);
            for (Ref ref : refs) {
                if (ref.getObjectId() == null) {
                    continue;
                }
                RevObject peeled = TagsTable.peelTagChain(revWalk, revWalk.parseAny(ref.getObjectId()));
                if (peeled.getType() == OBJ_COMMIT) {
                    revWalk.markStart(revWalk.parseCommit(peeled));
                }
            }
            while (commitCount < MAX_COUNTED_COMMITS && revWalk.next() != null) {
                commitCount++;
            }
            if (headRef != null && headRef.getObjectId() != null) {
                RevObject headObj = TagsTable.peelTagChain(revWalk, revWalk.parseAny(headRef.getObjectId()));
                if (headObj.getType() == OBJ_COMMIT) {
                    RevCommit headCommit = revWalk.parseCommit(headObj);
                    try (TreeWalk treeWalk = new TreeWalk(repository)) {
                        treeWalk.reset(headCommit.getTree());
                        treeWalk.setRecursive(false);
                        while (headTreeEntries < MAX_COUNTED_TREE_ENTRIES && treeWalk.next()) {
                            headTreeEntries++;
                            if (treeWalk.isSubtree()) {
                                treeWalk.enterSubtree();
                            }
                        }
                    }
                }
            }
        }
        return new RepoStats(branchCount, tagCount, refs.size(), commitCount, headTreeEntries);
    }

    private record StatsKey(String repositoryKey, long generation) {}

    private record CachedStats(long generation, long revision, RepoStats stats) {}

    private record RepoStats(long branchCount, long tagCount, long refCount, long commitCount, long headTreeEntries) {}
}
