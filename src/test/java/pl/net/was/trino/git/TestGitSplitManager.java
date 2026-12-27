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

import io.trino.spi.connector.ConnectorSplit;
import io.trino.spi.connector.ConnectorSplitSource;
import io.trino.spi.connector.Constraint;
import io.trino.spi.connector.DynamicFilterSnapshot;
import io.trino.spi.predicate.TupleDomain;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.spi.predicate.Domain.multipleValues;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.testing.TestingConnectorSession.SESSION;
import static java.util.UUID.randomUUID;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;

@TestInstance(PER_CLASS)
public class TestGitSplitManager
{
    private TestingGitRepository repository;
    private Path cacheDirectory;
    private GitRepositoryManager repositoryManager;
    private PinnedSnapshots pinnedSnapshots;
    private GitSplitManager splitManager;

    @BeforeAll
    public void setUp(@TempDir Path tempDir)
            throws Exception
    {
        repository = new TestingGitRepository();
        cacheDirectory = tempDir.resolve("cache");
        GitConfig config = new GitConfig()
                .setUrl(repository.getUri())
                .setCacheDirectory(cacheDirectory.toFile())
                .setCommitsPerSplit(3);
        repositoryManager = new GitRepositoryManager(config);
        pinnedSnapshots = new PinnedSnapshots(repositoryManager, new RefreshGenerations(config));
        splitManager = new GitSplitManager(pinnedSnapshots, repositoryManager, config);
    }

    @AfterAll
    public void tearDown()
            throws Exception
    {
        repositoryManager.close();
        repository.close();
    }

    @Test
    public void testSplitsCommitsIntoChunks()
    {
        List<GitSplit> splits = getSplits(new GitTableHandle("default", "commits", TupleDomain.all()));
        // the fixture has 8 commits
        assertThat(splits).hasSize(3);
        assertThat(splits).extracting(split -> split.commitIds().orElseThrow().size()).containsExactly(3, 3, 2);
        assertThat(splits.stream().flatMap(split -> split.commitIds().orElseThrow().stream()).distinct()).hasSize(8);
        // commit-chunked splits omit the full refs map so it is not duplicated across every split
        assertThat(splits).allSatisfy(split -> assertThat(split.snapshot().refs()).isEmpty());
        assertThat(splits.stream().map(GitSplit::snapshot).distinct()).hasSize(1);
    }

    @Test
    public void testSplitsFilteredCommits()
    {
        GitColumnHandle objectId = new GitColumnHandle("object_id", VARCHAR, 0);
        TupleDomain<GitColumnHandle> constraint = TupleDomain.withColumnDomains(Map.of(objectId, multipleValues(VARCHAR, List.of(
                utf8Slice(repository.getInitialCommit().getName()),
                utf8Slice(repository.getMergeCommit().getName())))));
        List<GitSplit> splits = getSplits(new GitTableHandle("default", "commits", constraint));
        assertThat(splits).hasSize(1);
        assertThat(splits.getFirst().commitIds().orElseThrow()).hasSize(2);
    }

    @Test
    public void testSingleSplitForOtherTables()
    {
        List<GitSplit> splits = getSplits(new GitTableHandle("default", "branches", TupleDomain.all()));
        assertThat(splits).hasSize(1);
        assertThat(splits.getFirst().commitIds()).isEmpty();
        assertThat(splits.getFirst().getAffinityKey()).contains("default");
    }

    @Test
    public void testSplitsFilteredObjects()
    {
        GitColumnHandle objectId = new GitColumnHandle("object_id", VARCHAR, 0);
        // include 4 existing object ids plus 1 missing id; with commitsPerSplit=3 this yields 2 splits
        TupleDomain<GitColumnHandle> constraint = TupleDomain.withColumnDomains(Map.of(objectId, multipleValues(VARCHAR, List.of(
                utf8Slice(repository.getInitialCommit().getName()),
                utf8Slice(repository.getMergeCommit().getName()),
                utf8Slice(repository.getInitialCommit().getTree().getName()),
                utf8Slice(repository.getMergeCommit().getTree().getName()),
                utf8Slice("0000000000000000000000000000000000000000")))));
        List<GitSplit> splits = getSplits(new GitTableHandle("default", "objects", constraint));
        assertThat(splits).hasSize(2);
        assertThat(splits).extracting(split -> split.commitIds().orElseThrow().size()).containsExactly(3, 1);
        assertThat(splits).allSatisfy(split -> assertThat(split.snapshot().refs()).isEmpty());
    }

    @Test
    public void testDisabledSplitAffinity()
    {
        GitConfig config = new GitConfig()
                .setUrl(repository.getUri())
                .setCacheDirectory(cacheDirectory.toFile())
                .setSplitAffinity(false);
        PinnedSnapshots noAffinitySnapshots = new PinnedSnapshots(repositoryManager, new RefreshGenerations(config));
        GitSplitManager noAffinityManager = new GitSplitManager(noAffinitySnapshots, repositoryManager, config);
        GitTransactionHandle transaction = new GitTransactionHandle(randomUUID());
        noAffinitySnapshots.begin(transaction);
        List<GitSplit> splits = new ArrayList<>();
        try (ConnectorSplitSource splitSource = noAffinityManager.getSplits(
                transaction,
                SESSION,
                new GitTableHandle("default", "branches", TupleDomain.all()),
                Set.of(),
                Constraint.alwaysTrue())) {
            while (!splitSource.isFinished()) {
                for (ConnectorSplit split : splitSource.getNextBatch(2, DynamicFilterSnapshot.EMPTY).join()) {
                    splits.add((GitSplit) split);
                }
            }
        }
        finally {
            noAffinitySnapshots.release(transaction);
        }
        assertThat(splits).hasSize(1);
        assertThat(splits.getFirst().getAffinityKey()).isEmpty();
    }

    @Test
    public void testSplitSourceCloseStopsBatches()
    {
        GitTransactionHandle transaction = new GitTransactionHandle(randomUUID());
        pinnedSnapshots.begin(transaction);
        try (ConnectorSplitSource lazy = splitManager.getSplits(
                transaction,
                SESSION,
                new GitTableHandle("default", "commits", TupleDomain.all()),
                Set.of(),
                Constraint.alwaysTrue())) {
            assertThat(lazy.getNextBatch(1, DynamicFilterSnapshot.EMPTY).join()).hasSize(1);
            lazy.close();
            // idempotent close and empty post-close batch
            lazy.close();
            assertThat(lazy.isFinished()).isTrue();
            assertThat(lazy.getNextBatch(1, DynamicFilterSnapshot.EMPTY).join()).isEmpty();
        }
        finally {
            pinnedSnapshots.release(transaction);
        }

        // closing dynamic-filtering wrapper before first batch must not create delegate later
        GitTransactionHandle dfTx = new GitTransactionHandle(randomUUID());
        pinnedSnapshots.begin(dfTx);
        try (ConnectorSplitSource dynamic = splitManager.getSplits(
                dfTx,
                SESSION,
                new GitTableHandle("default", "trees", TupleDomain.all()),
                Set.of(new GitColumnHandle("commit_id", VARCHAR, 0)),
                Constraint.alwaysTrue())) {
            dynamic.close();
            assertThat(dynamic.isFinished()).isTrue();
            assertThat(dynamic.getNextBatch(1, DynamicFilterSnapshot.EMPTY).join()).isEmpty();
        }
        finally {
            pinnedSnapshots.release(dfTx);
        }
    }

    private List<GitSplit> getSplits(GitTableHandle table)
    {
        GitTransactionHandle transaction = new GitTransactionHandle(randomUUID());
        pinnedSnapshots.begin(transaction);
        List<GitSplit> splits = new ArrayList<>();
        try (ConnectorSplitSource splitSource = splitManager.getSplits(transaction, SESSION, table, Set.of(), Constraint.alwaysTrue())) {
            while (!splitSource.isFinished()) {
                for (ConnectorSplit split : splitSource.getNextBatch(2, DynamicFilterSnapshot.EMPTY).join()) {
                    splits.add((GitSplit) split);
                }
            }
        }
        finally {
            pinnedSnapshots.release(transaction);
        }
        return splits;
    }
}
