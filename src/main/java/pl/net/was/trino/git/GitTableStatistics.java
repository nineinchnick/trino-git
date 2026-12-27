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
import java.util.List;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

import static java.util.Objects.requireNonNull;
import static org.eclipse.jgit.lib.Constants.HEAD;
import static org.eclipse.jgit.lib.Constants.R_HEADS;
import static org.eclipse.jgit.lib.Constants.R_TAGS;

/**
 * Computes lightweight, refresh-cached table row-count estimates so Trino's optimizer can reorder joins
 * (for example placing commits on the build side when joined with trees or diff_stats).
 */
public class GitTableStatistics
{
    private static final int MAX_COUNTED_COMMITS = 50_000;
    private static final double ESTIMATED_FILES_PER_COMMIT = 4.0;

    private final GitRepositoryManager repositoryManager;
    private final RefreshGenerations refreshGenerations;
    private final ConcurrentMap<String, CachedStats> cache = new ConcurrentHashMap<>();

    @Inject
    public GitTableStatistics(GitRepositoryManager repositoryManager, RefreshGenerations refreshGenerations)
    {
        this.repositoryManager = requireNonNull(repositoryManager, "repositoryManager is null");
        this.refreshGenerations = requireNonNull(refreshGenerations, "refreshGenerations is null");
    }

    public TableStatistics getTableStatistics(GitTableHandle handle, GitTable gitTable)
    {
        GitClient.Table table = GitClient.Table.fromName(handle.tableName());
        if (handle.constraint().isNone()) {
            return buildStatistics(table, gitTable, 0.0, 0.0, new RepoStats(0, 0, 0, 0));
        }
        Optional<List<String>> ids = table.getIdColumn().flatMap(idColumn -> GitMetadata.getIds(handle.constraint(), idColumn));
        if (ids.isPresent() && ids.orElseThrow().isEmpty()) {
            return buildStatistics(table, gitTable, 0.0, 0.0, new RepoStats(0, 0, 0, 0));
        }

        RepoStats stats = getRepoStats(handle.schemaName());
        if (stats == null) {
            return TableStatistics.empty();
        }
        double commitsEstimate = ids.isPresent() ? ids.orElseThrow().size() : (double) stats.commitCount();
        double rowCount = switch (table) {
            case BRANCHES -> estimateRefTable(handle, stats.branchCount());
            case TAGS -> estimateRefTable(handle, stats.tagCount());
            case COMMITS, COMMIT_STATS -> commitsEstimate;
            case IDENTS -> Math.max(1.0, Math.min((double) stats.commitCount(), Math.ceil(stats.commitCount() / 10.0)));
            case DIFF_STATS -> commitsEstimate * ESTIMATED_FILES_PER_COMMIT;
            case TREES -> commitsEstimate * Math.max(1.0, (double) stats.headTreeEntries());
            case OBJECTS -> ids.isPresent()
                    ? ids.orElseThrow().size()
                    : Math.max((double) stats.headTreeEntries(), stats.commitCount() * 2.0);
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
        List<ColumnMetadata> columns = gitTable.getColumnsMetadata();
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
                .setNullsFraction(Estimate.zero())
                .setDistinctValuesCount(Estimate.of(distinctValues));
        if (!(column.getType() instanceof FixedWidthType)) {
            builder.setDataSize(Estimate.of(rowCount * averageBytes(column.getName())));
        }
        return builder.build();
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
            case "change_type", "mode", "type" -> Math.min(rowCount, 6.0);
            case "is_merged", "is_annotated" -> Math.min(rowCount, 2.0);
            case "depth" -> Math.min(rowCount, 10.0);
            default -> rowCount;
        };
    }

    private static double averageBytes(String columnName)
    {
        return switch (columnName) {
            case "object_id", "commit_id", "tree_id" -> 40.0;
            case "message" -> 64.0;
            case "path_name", "old_path_name" -> 32.0;
            case "contents" -> 1024.0;
            case "file_name", "name", "author_name", "committer_name", "author_email", "committer_email", "email" -> 24.0;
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
        CachedStats cached = cache.get(schemaName);
        if (cached != null && cached.generation() == generation) {
            return cached.stats();
        }
        try {
            Repository repository = repositoryManager.getRepository(schemaName, Snapshot.latest(generation)).getRepository();
            RepoStats computed = computeRepoStats(repository);
            cache.put(schemaName, new CachedStats(generation, computed));
            return computed;
        }
        catch (RuntimeException | IOException _) {
            return null;
        }
    }

    private static RepoStats computeRepoStats(Repository repository)
            throws IOException
    {
        List<Ref> refs = repository.getRefDatabase().getRefs();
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
                RevObject peeled = revWalk.peel(revWalk.parseAny(ref.getObjectId()));
                if (peeled instanceof RevCommit commit) {
                    revWalk.markStart(commit);
                }
            }
            while (commitCount < MAX_COUNTED_COMMITS && revWalk.next() != null) {
                commitCount++;
            }
            if (headRef != null && headRef.getObjectId() != null) {
                RevObject headObj = revWalk.peel(revWalk.parseAny(headRef.getObjectId()));
                if (headObj instanceof RevCommit headCommit) {
                    try (TreeWalk treeWalk = new TreeWalk(repository)) {
                        treeWalk.reset(headCommit.getTree());
                        treeWalk.setRecursive(false);
                        while (treeWalk.next()) {
                            headTreeEntries++;
                            if (treeWalk.isSubtree()) {
                                treeWalk.enterSubtree();
                            }
                        }
                    }
                }
            }
        }
        return new RepoStats(branchCount, tagCount, commitCount, headTreeEntries);
    }

    private record CachedStats(long generation, RepoStats stats) {}

    private record RepoStats(long branchCount, long tagCount, long commitCount, long headTreeEntries) {}
}
