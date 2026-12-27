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

import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ConnectorPageSource;
import io.trino.spi.connector.DynamicFilter;
import io.trino.spi.connector.EmptyPageSource;
import io.trino.spi.connector.MemoryContext;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.IntegerType;
import io.trino.spi.type.TimestampWithTimeZoneType;
import io.trino.spi.type.VarbinaryType;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.io.TempDir;

import java.net.URI;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;

import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.spi.type.VarcharType.createUnboundedVarcharType;
import static io.trino.testing.TestingConnectorSession.SESSION;
import static io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER;
import static java.util.Arrays.asList;
import static java.util.UUID.randomUUID;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static pl.net.was.trino.git.TestingPageSources.emptyDynamicFilter;
import static pl.net.was.trino.git.TestingPageSources.readRows;

@TestInstance(PER_CLASS)
public class TestGitPageSource
{
    private GitRepositoryManager repositoryManager;
    private GitPageSourceProvider pageSourceProvider;

    @BeforeAll
    public void setUp(@TempDir Path tempDir)
            throws Exception
    {
        URI uri = TestGitClient.setupRepo(tempDir.resolve("source"));
        GitConfig config = new GitConfig()
                .setUrl(uri)
                .setCacheDirectory(tempDir.resolve("cache").toFile());
        repositoryManager = new GitRepositoryManager(config);
        pageSourceProvider = new GitPageSourceProvider(repositoryManager, new GitClient(config, TESTING_TYPE_MANAGER));
    }

    @AfterAll
    public void tearDown()
    {
        repositoryManager.close();
    }

    @Test
    public void testCommitsPageSourceAndMetrics()
            throws Exception
    {
        List<GitColumnHandle> columns = List.of(
                new GitColumnHandle("object_id", createUnboundedVarcharType(), 0),
                new GitColumnHandle("author_name", createUnboundedVarcharType(), 1),
                new GitColumnHandle("commit_time", TimestampWithTimeZoneType.TIMESTAMP_TZ_SECONDS, 2));
        ConnectorPageSource pageSource = createPageSource("commits", columns);
        List<List<Object>> rows = readRows(pageSource, columns);

        assertThat(pageSource.getCompletedBytes()).isGreaterThan(0);
        assertThat(pageSource.getCompletedPositions()).hasValue(2L);
        assertThat(pageSource.getReadTimeNanos()).isGreaterThan(0);

        Map<String, List<Object>> data = new LinkedHashMap<>();
        for (List<Object> row : rows) {
            data.put((String) row.get(0), List.of(row.get(1), row.get(2)));
        }
        assertThat(data).isEqualTo(Map.of(
                "080dfdf0aac7d302dc31d57f62942bb6533944f7", List.of("test", 6475355394048000L),
                "c3b14e59f88d0d6597b98ee93cf61e7556d540a4", List.of("test", 6475355394048000L)));
    }

    @Test
    public void testCommitsParents()
            throws Exception
    {
        List<GitColumnHandle> columns = List.of(
                new GitColumnHandle("object_id", createUnboundedVarcharType(), 0),
                new GitColumnHandle("parents", new ArrayType(VARCHAR), 1));
        List<List<Object>> rows = readRows(createPageSource("commits", columns), columns);
        Map<String, Object> data = new LinkedHashMap<>();
        for (List<Object> row : rows) {
            data.put((String) row.get(0), row.get(1));
        }
        assertThat(data).isEqualTo(Map.of(
                "080dfdf0aac7d302dc31d57f62942bb6533944f7", List.of(),
                "c3b14e59f88d0d6597b98ee93cf61e7556d540a4", List.of("080dfdf0aac7d302dc31d57f62942bb6533944f7")));
    }

    @Test
    public void testBranchesTagsTreesObjectsAndDiffStats()
            throws Exception
    {
        List<GitColumnHandle> branchColumns = List.of(
                new GitColumnHandle("object_id", VARCHAR, 0),
                new GitColumnHandle("name", VARCHAR, 1));
        assertThat(readRows(createPageSource("branches", branchColumns), branchColumns))
                .containsExactly(List.of("c3b14e59f88d0d6597b98ee93cf61e7556d540a4", "refs/heads/master"));

        List<GitColumnHandle> tagColumns = List.of(
                new GitColumnHandle("object_id", VARCHAR, 0),
                new GitColumnHandle("name", VARCHAR, 2),
                new GitColumnHandle("tag_time", TimestampWithTimeZoneType.TIMESTAMP_TZ_SECONDS, 3));
        assertThat(readRows(createPageSource("tags", tagColumns), tagColumns))
                .containsExactlyInAnyOrder(
                        asList("7afcc1aaeab61c3fd7f2b1b5df5178a823cbf77e", "refs/tags/tag_for_testing", 6475355394048000L),
                        asList("c3b14e59f88d0d6597b98ee93cf61e7556d540a4", "refs/tags/unannotated_tag_for_testing", null));

        List<GitColumnHandle> treeColumns = List.of(
                new GitColumnHandle("commit_id", VARCHAR, 0),
                new GitColumnHandle("object_id", VARCHAR, 1));
        assertThat(readRows(createPageSource("trees", treeColumns), treeColumns))
                .containsExactlyInAnyOrder(
                        List.of("080dfdf0aac7d302dc31d57f62942bb6533944f7", "e69de29bb2d1d6434b8b29ae775ad8c2e48c5391"),
                        List.of("c3b14e59f88d0d6597b98ee93cf61e7556d540a4", "5dd01c177f5d7d1be5346a5bc18a569a7410c2ef"));

        List<GitColumnHandle> objectColumns = List.of(
                new GitColumnHandle("object_id", VARCHAR, 0),
                new GitColumnHandle("contents", VarbinaryType.VARBINARY, 1));
        assertThat(readRows(createPageSource("objects", objectColumns), objectColumns))
                .containsExactlyInAnyOrder(
                        List.of("5dd01c177f5d7d1be5346a5bc18a569a7410c2ef", "Hello, world!"),
                        List.of("e69de29bb2d1d6434b8b29ae775ad8c2e48c5391", ""));

        List<GitColumnHandle> diffColumns = List.of(
                new GitColumnHandle("commit_id", VARCHAR, 0),
                new GitColumnHandle("old_commit_id", VARCHAR, 1),
                new GitColumnHandle("added_lines", IntegerType.INTEGER, 2),
                new GitColumnHandle("deleted_lines", IntegerType.INTEGER, 3));
        assertThat(readRows(createPageSource("diff_stats", diffColumns), diffColumns))
                .containsExactlyInAnyOrder(
                        Arrays.asList("080dfdf0aac7d302dc31d57f62942bb6533944f7", null, 0L, 0L),
                        List.of("c3b14e59f88d0d6597b98ee93cf61e7556d540a4", "080dfdf0aac7d302dc31d57f62942bb6533944f7", 1L, 0L));
    }

    @Test
    public void testEvaluatesEachColumnWriterOncePerRow()
            throws Exception
    {
        AtomicInteger evaluations = new AtomicInteger();
        RowIterator<String> rows = RowIterator.of(List.of("a", "b", "c").iterator(), value -> value, () -> {});
        try (GitPageSource<String> pageSource = new GitPageSource<>(
                rows,
                List.of(VARCHAR),
                List.of((value, out) -> {
                    evaluations.incrementAndGet();
                    VARCHAR.writeString(out, value);
                }),
                emptyDynamicFilter(),
                MemoryContext.NO_LIMIT)) {
            assertThat(readRows(pageSource, List.of(new GitColumnHandle("c", VARCHAR, 0))))
                    .containsExactly(List.of("a"), List.of("b"), List.of("c"));
        }
        assertThat(evaluations.get()).isEqualTo(3);
    }

    @Test
    public void testClosesRowIteratorExactlyOnce()
            throws Exception
    {
        AtomicInteger closes = new AtomicInteger();
        RowIterator<String> rows = RowIterator.of(List.of("a", "b", "c").iterator(), value -> value, closes::incrementAndGet);
        try (GitPageSource<String> pageSource = new GitPageSource<>(
                rows,
                List.of(VARCHAR),
                List.of((value, out) -> VARCHAR.writeString(out, value)),
                emptyDynamicFilter(),
                MemoryContext.NO_LIMIT,
                OptionalLong.of(1))) {
            assertThat(readRows(pageSource, List.of(new GitColumnHandle("c", VARCHAR, 0))))
                    .containsExactly(List.of("a"));
        }
        assertThat(closes.get()).isEqualTo(1);

        // limit 0 produces no rows and closes the row iterator cleanly
        AtomicInteger zeroLimitCloses = new AtomicInteger();
        RowIterator<String> zeroLimitRows = RowIterator.of(List.of("a", "b").iterator(), value -> value, zeroLimitCloses::incrementAndGet);
        try (GitPageSource<String> pageSource = new GitPageSource<>(
                zeroLimitRows,
                List.of(VARCHAR),
                List.of((value, out) -> VARCHAR.writeString(out, value)),
                emptyDynamicFilter(),
                MemoryContext.NO_LIMIT,
                OptionalLong.of(0))) {
            assertThat(readRows(pageSource, List.of(new GitColumnHandle("c", VARCHAR, 0)))).isEmpty();
        }
        assertThat(zeroLimitCloses.get()).isEqualTo(1);

        // constructor failure from MemoryContext.setBytes must close the row iterator
        AtomicInteger failedCloses = new AtomicInteger();
        RowIterator<String> failingRows = RowIterator.of(List.of("a").iterator(), value -> value, failedCloses::incrementAndGet);
        MemoryContext failingMemoryContext = _ -> {
            throw new IllegalStateException("memory limit exceeded");
        };
        assertThatThrownBy(() -> new GitPageSource<>(
                failingRows,
                List.of(VARCHAR),
                List.of((value, out) -> VARCHAR.writeString(out, value)),
                emptyDynamicFilter(),
                failingMemoryContext))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("memory limit exceeded");
        assertThat(failedCloses.get()).isEqualTo(1);
    }

    @Test
    public void testDynamicFilterNoneStopsScanImmediately()
            throws Exception
    {
        DynamicFilter noneFilter = new DynamicFilter()
        {
            @Override
            public Set<ColumnHandle> getColumnsCovered()
            {
                return Set.of();
            }

            @Override
            public CompletableFuture<?> isBlocked()
            {
                return NOT_BLOCKED;
            }

            @Override
            public boolean isComplete()
            {
                return true;
            }

            @Override
            public boolean isAwaitable()
            {
                return false;
            }

            @Override
            public TupleDomain<ColumnHandle> getCurrentPredicate()
            {
                return TupleDomain.none();
            }
        };
        List<GitColumnHandle> columns = List.of(new GitColumnHandle("object_id", VARCHAR, 0));
        ConnectorPageSource pageSource = pageSourceProvider.createPageSource(
                new GitTransactionHandle(randomUUID()),
                SESSION,
                new GitSplit(new SchemaTableName("default", "commits"), Optional.empty(), Snapshot.latest(0)),
                new GitTableHandle("default", "commits", TupleDomain.all()),
                Optional.empty(),
                List.copyOf(columns),
                noneFilter,
                MemoryContext.NO_LIMIT);
        assertThat(pageSource).isInstanceOf(EmptyPageSource.class);
        assertThat(readRows(pageSource, columns)).isEmpty();
    }

    private ConnectorPageSource createPageSource(String tableName, List<GitColumnHandle> columns)
    {
        return pageSourceProvider.createPageSource(
                new GitTransactionHandle(randomUUID()),
                SESSION,
                new GitSplit(new SchemaTableName("default", tableName), Optional.empty(), Snapshot.latest(0)),
                new GitTableHandle("default", tableName, TupleDomain.all()),
                Optional.empty(),
                List.copyOf(columns),
                emptyDynamicFilter(),
                MemoryContext.NO_LIMIT);
    }
}
