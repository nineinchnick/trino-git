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

import com.google.common.collect.ImmutableMap;
import io.airlift.slice.Slices;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.spi.connector.ConnectorTableHandle;
import io.trino.spi.connector.ConnectorTableMetadata;
import io.trino.spi.connector.Constraint;
import io.trino.spi.connector.ConstraintApplicationResult;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.connector.TableNotFoundException;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.Range;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.predicate.ValueSet;
import io.trino.spi.type.ArrayType;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.net.URI;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Stream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.spi.predicate.Domain.multipleValues;
import static io.trino.spi.predicate.Domain.singleValue;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.TimestampWithTimeZoneType.createTimestampWithTimeZoneType;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.spi.type.VarcharType.createUnboundedVarcharType;
import static io.trino.testing.TestingConnectorSession.SESSION;
import static io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER;
import static java.util.Locale.ENGLISH;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.tuple;

public class TestGitMetadata
{
    private static final String COMMIT_A = "080dfdf0aac7d302dc31d57f62942bb6533944f7";
    private static final String COMMIT_B = "c3b14e59f88d0d6597b98ee93cf61e7556d540a4";
    private static final String COMMIT_C = "8f9ec8eb5f9a4a5c42fbd8d0a1a31c0e7b8c4f12";
    private static final GitColumnHandle TREES_COMMIT_ID = new GitColumnHandle("commit_id", VARCHAR, 0);
    private static final GitColumnHandle TREES_OBJECT_ID = new GitColumnHandle("object_id", VARCHAR, 1);

    private GitTableHandle commitsTableHandle;
    private GitMetadata metadata;

    @BeforeEach
    public void setUp()
    {
        commitsTableHandle = new GitTableHandle("default", "commits", TupleDomain.all());
        metadata = new GitMetadata(new GitClient(new GitConfig().setUrl(URI.create("https://example.com/repo.git")), TESTING_TYPE_MANAGER));
    }

    @Test
    public void testListSchemaNames()
    {
        assertThat(metadata.listSchemaNames(SESSION)).containsOnly("default");
    }

    @Test
    public void testGetTableHandle()
    {
        assertThat(metadata.getTableHandle(SESSION, new SchemaTableName("example", "unknown"), Optional.empty(), Optional.empty())).isNull();
        assertThat(metadata.getTableHandle(SESSION, new SchemaTableName("unknown", "numbers"), Optional.empty(), Optional.empty())).isNull();
        assertThat(metadata.getTableHandle(SESSION, new SchemaTableName("unknown", "unknown"), Optional.empty(), Optional.empty())).isNull();
    }

    @Test
    public void testGetColumnHandles()
    {
        // known table
        assertThat(metadata.getColumnHandles(SESSION, commitsTableHandle)).isEqualTo(ImmutableMap.<String, GitColumnHandle>builder()
                .put("object_id", new GitColumnHandle("object_id", createUnboundedVarcharType(), 0))
                .put("author_name", new GitColumnHandle("author_name", createUnboundedVarcharType(), 1))
                .put("author_email", new GitColumnHandle("author_email", createUnboundedVarcharType(), 2))
                .put("committer_name", new GitColumnHandle("committer_name", createUnboundedVarcharType(), 3))
                .put("committer_email", new GitColumnHandle("committer_email", createUnboundedVarcharType(), 4))
                .put("message", new GitColumnHandle("message", createUnboundedVarcharType(), 5))
                .put("parents", new GitColumnHandle("parents", new ArrayType(createUnboundedVarcharType()), 6))
                .put("tree_id", new GitColumnHandle("tree_id", createUnboundedVarcharType(), 7))
                .put("commit_time", new GitColumnHandle("commit_time", createTimestampWithTimeZoneType(0), 8))
                .put("author_time", new GitColumnHandle("author_time", createTimestampWithTimeZoneType(0), 9))
                .put("subject", new GitColumnHandle("subject", createUnboundedVarcharType(), 10))
                .put("parent_count", new GitColumnHandle("parent_count", INTEGER, 11))
                .put("is_merge", new GitColumnHandle("is_merge", BOOLEAN, 12))
                .put("encoding", new GitColumnHandle("encoding", createUnboundedVarcharType(), 13))
                .put("trailers", new GitColumnHandle("trailers", CommitsTable.TRAILERS_TYPE, 14))
                .put("is_signed", new GitColumnHandle("is_signed", BOOLEAN, 15))
                .put("signature_type", new GitColumnHandle("signature_type", createUnboundedVarcharType(), 16))
                .put("signature", new GitColumnHandle("signature", createUnboundedVarcharType(), 17))
                .put("author_tz_offset_minutes", new GitColumnHandle("author_tz_offset_minutes", INTEGER, 18))
                .put("committer_tz_offset_minutes", new GitColumnHandle("committer_tz_offset_minutes", INTEGER, 19))
                .buildOrThrow());

        // unknown table or unknown schema
        assertThatThrownBy(() -> metadata.getColumnHandles(SESSION, new GitTableHandle("unknown", "unknown", TupleDomain.all())))
                .isInstanceOf(TableNotFoundException.class);
        assertThatThrownBy(() -> metadata.getColumnHandles(SESSION, new GitTableHandle("unknown", "commits", TupleDomain.all())))
                .isInstanceOf(TableNotFoundException.class);
    }

    @Test
    public void getTableMetadata()
    {
        // known table
        ConnectorTableMetadata tableMetadata = metadata.getTableMetadata(SESSION, commitsTableHandle);
        assertThat(tableMetadata.getTable().getSchemaName()).isEqualTo("default");
        assertThat(tableMetadata.getColumns())
                .extracting(ColumnMetadata::getName, ColumnMetadata::getType)
                .containsExactly(
                        tuple("object_id", createUnboundedVarcharType()),
                        tuple("author_name", createUnboundedVarcharType()),
                        tuple("author_email", createUnboundedVarcharType()),
                        tuple("committer_name", createUnboundedVarcharType()),
                        tuple("committer_email", createUnboundedVarcharType()),
                        tuple("message", createUnboundedVarcharType()),
                        tuple("parents", new ArrayType(createUnboundedVarcharType())),
                        tuple("tree_id", createUnboundedVarcharType()),
                        tuple("commit_time", createTimestampWithTimeZoneType(0)),
                        tuple("author_time", createTimestampWithTimeZoneType(0)),
                        tuple("subject", createUnboundedVarcharType()),
                        tuple("parent_count", INTEGER),
                        tuple("is_merge", BOOLEAN),
                        tuple("encoding", createUnboundedVarcharType()),
                        tuple("trailers", CommitsTable.TRAILERS_TYPE),
                        tuple("is_signed", BOOLEAN),
                        tuple("signature_type", createUnboundedVarcharType()),
                        tuple("signature", createUnboundedVarcharType()),
                        tuple("author_tz_offset_minutes", INTEGER),
                        tuple("committer_tz_offset_minutes", INTEGER));
        assertThat(tableMetadata.getColumns())
                .allSatisfy(column -> assertThat(column.getComment()).isNotEmpty());

        // unknown tables should produce null
        assertThat(metadata.getTableMetadata(SESSION, new GitTableHandle("unknown", "unknown", TupleDomain.all()))).isNull();
        assertThat(metadata.getTableMetadata(SESSION, new GitTableHandle("example", "unknown", TupleDomain.all()))).isNull();
        assertThat(metadata.getTableMetadata(SESSION, new GitTableHandle("unknown", "numbers", TupleDomain.all()))).isNull();
    }

    @Test
    public void testListTables()
    {
        // all schemas
        assertThat(Set.copyOf(metadata.listTables(SESSION, Optional.empty()))).isEqualTo(Set.of(
                new SchemaTableName("default", "commits"),
                new SchemaTableName("default", "branches"),
                new SchemaTableName("default", "commit_stats"),
                new SchemaTableName("default", "config"),
                new SchemaTableName("default", "diff_stats"),
                new SchemaTableName("default", "diffs"),
                new SchemaTableName("default", "files"),
                new SchemaTableName("default", "idents"),
                new SchemaTableName("default", "notes"),
                new SchemaTableName("default", "objects"),
                new SchemaTableName("default", "reflog"),
                new SchemaTableName("default", "refs"),
                new SchemaTableName("default", "submodules"),
                new SchemaTableName("default", "tags"),
                new SchemaTableName("default", "trees")));

        // unknown schema returns empty list per Trino SPI
        assertThat(metadata.listTables(SESSION, Optional.of("unknown"))).isEmpty();
    }

    @Test
    public void testListAndGetViews()
    {
        assertThat(metadata.listViews(SESSION, Optional.empty())).isEmpty();
        assertThat(metadata.listViews(SESSION, Optional.of("default"))).isEmpty();
        assertThat(metadata.listViews(SESSION, Optional.of("unknown"))).isEmpty();
        assertThat(metadata.getView(SESSION, new SchemaTableName("default", "commit_stats"))).isEmpty();
        assertThat(metadata.getView(SESSION, new SchemaTableName("unknown", "commit_stats"))).isEmpty();
    }

    @Test
    public void testApplyLimit()
    {
        GitTableHandle commits = new GitTableHandle("default", "commits", TupleDomain.all());
        var first = metadata.applyLimit(SESSION, commits, 10).orElseThrow();
        assertThat(((GitTableHandle) first.getHandle()).limit()).hasValue(10L);
        assertThat(metadata.applyLimit(SESSION, first.getHandle(), 20)).isEmpty();
        var tighter = metadata.applyLimit(SESSION, first.getHandle(), 5).orElseThrow();
        assertThat(((GitTableHandle) tighter.getHandle()).limit()).hasValue(5L);
    }

    @Test
    public void getColumnMetadata()
    {
        ColumnMetadata actualColumn = metadata.getColumnMetadata(
                SESSION,
                commitsTableHandle,
                new GitColumnHandle("message", createUnboundedVarcharType(), 5));
        assertThat(actualColumn).isEqualTo(ColumnMetadata.builder()
                .setName("message")
                .setType(createUnboundedVarcharType())
                .setComment(Optional.of("Full commit message"))
                .build());
        assertThatThrownBy(() -> metadata.getColumnMetadata(
                SESSION,
                new GitTableHandle("unknown", "commits", TupleDomain.all()),
                new GitColumnHandle("message", createUnboundedVarcharType(), 5)))
                .isInstanceOf(TableNotFoundException.class);
    }

    @Test
    public void testDropTableTable()
    {
        assertThatThrownBy(() -> metadata.dropTable(SESSION, commitsTableHandle)).isInstanceOf(TrinoException.class);
    }

    @Test
    public void testApplyFilterIgnoresObjectIdOfTrees()
    {
        GitTableHandle trees = new GitTableHandle("default", "trees", TupleDomain.all());
        Constraint constraint = new Constraint(TupleDomain.withColumnDomains(Map.of(TREES_OBJECT_ID, singleValue(VARCHAR, utf8Slice(COMMIT_A)))));
        assertThat(metadata.applyFilter(SESSION, trees, constraint)).isEmpty();
    }

    @Test
    public void testApplyFilterIntersectsCommitIds()
    {
        GitTableHandle trees = new GitTableHandle("default", "trees", TupleDomain.all());
        ConstraintApplicationResult<ConnectorTableHandle> first = metadata.applyFilter(SESSION, trees, commitIdsConstraint(TREES_COMMIT_ID, COMMIT_A, COMMIT_B)).orElseThrow();
        assertThat(first.getRemainingFilter()).isEqualTo(TupleDomain.all());
        ConstraintApplicationResult<ConnectorTableHandle> second = metadata.applyFilter(SESSION, first.getHandle(), commitIdsConstraint(TREES_COMMIT_ID, COMMIT_B, COMMIT_C)).orElseThrow();

        TupleDomain<GitColumnHandle> constraint = ((GitTableHandle) second.getHandle()).constraint();
        assertThat(GitMetadata.getIds(constraint, "commit_id")).contains(List.of(COMMIT_B));
    }

    @Test
    public void testApplyFilterKeepsOtherColumnsUnenforced()
    {
        GitTableHandle trees = new GitTableHandle("default", "trees", TupleDomain.all());
        Domain objectId = singleValue(VARCHAR, utf8Slice(COMMIT_C));
        Constraint constraint = new Constraint(TupleDomain.withColumnDomains(Map.of(
                TREES_COMMIT_ID, singleValue(VARCHAR, utf8Slice(COMMIT_A)),
                TREES_OBJECT_ID, objectId)));

        ConstraintApplicationResult<ConnectorTableHandle> result = metadata.applyFilter(SESSION, trees, constraint).orElseThrow();
        assertThat(result.getRemainingFilter()).isEqualTo(TupleDomain.withColumnDomains(Map.of(TREES_OBJECT_ID, objectId)));
        assertThat(GitMetadata.getIds(((GitTableHandle) result.getHandle()).constraint(), "commit_id")).contains(List.of(COMMIT_A));
    }

    @Test
    public void testGetCommitIdsSkipsInvalidIds()
    {
        String hex64 = "0".repeat(64);
        TupleDomain<GitColumnHandle> constraint = TupleDomain.withColumnDomains(Map.of(
                TREES_COMMIT_ID, multipleValues(VARCHAR, List.of(
                        utf8Slice(COMMIT_A),
                        utf8Slice(COMMIT_B.toUpperCase(ENGLISH)),
                        utf8Slice(COMMIT_C.substring(0, 7)),
                        utf8Slice(hex64)))));
        assertThat(GitMetadata.getIds(constraint, "commit_id")).contains(List.of(COMMIT_A));
        assertThat(GitMetadata.getIds(TupleDomain.none(), "commit_id")).contains(List.of());
        assertThat(GitMetadata.getIds(TupleDomain.all(), "commit_id")).isEmpty();
    }

    @Test
    public void testApplyFilterDoesNotPushDownNullablePathDomain()
    {
        GitTableHandle diffStats = new GitTableHandle("default", "diff_stats", TupleDomain.all());
        GitColumnHandle pathName = new GitColumnHandle("path_name", VARCHAR, 4);
        Constraint onlyNull = new Constraint(TupleDomain.withColumnDomains(Map.of(pathName, Domain.onlyNull(VARCHAR))));
        assertThat(metadata.applyFilter(SESSION, diffStats, onlyNull)).isEmpty();
        assertThat(GitMetadata.getPaths(onlyNull.getSummary().transformKeys(GitColumnHandle.class::cast), "path_name")).isEmpty();

        Domain nullOrValue = Domain.create(singleValue(VARCHAR, utf8Slice("README.md")).getValues(), true);
        Constraint nullableDiscrete = new Constraint(TupleDomain.withColumnDomains(Map.of(pathName, nullOrValue)));
        assertThat(metadata.applyFilter(SESSION, diffStats, nullableDiscrete)).isEmpty();
        assertThat(GitMetadata.getPaths(nullableDiscrete.getSummary().transformKeys(GitColumnHandle.class::cast), "path_name")).isEmpty();
    }

    @Test
    public void testDirectoryPrefixExtractionSoundness()
    {
        GitColumnHandle pathName = new GitColumnHandle("path_name", VARCHAR, 5);
        // LIKE 'dir/%' -> ['dir/', 'dir0') extracts "dir"
        TupleDomain<GitColumnHandle> likeDir = TupleDomain.withColumnDomains(Map.of(
                pathName, Domain.create(ValueSet.ofRanges(Range.range(VARCHAR, utf8Slice("dir/"), true, utf8Slice("dir0"), false)), false)));
        assertThat(GitMetadata.getPathPrefix(likeDir, "path_name")).contains("dir");

        // inclusive ['dir/', 'dir0'] allows 'dir0' so must not narrow to "dir"
        TupleDomain<GitColumnHandle> inclusiveUpper = TupleDomain.withColumnDomains(Map.of(
                pathName, Domain.create(ValueSet.ofRanges(Range.range(VARCHAR, utf8Slice("dir/"), true, utf8Slice("dir0"), true)), false)));
        assertThat(GitMetadata.getPathPrefix(inclusiveUpper, "path_name")).isEmpty();

        // extended ['dir/', 'dir0z') allows 'dir0a' so must not narrow to "dir"
        TupleDomain<GitColumnHandle> extendedUpper = TupleDomain.withColumnDomains(Map.of(
                pathName, Domain.create(ValueSet.ofRanges(Range.range(VARCHAR, utf8Slice("dir/"), true, utf8Slice("dir0z"), false)), false)));
        assertThat(GitMetadata.getPathPrefix(extendedUpper, "path_name")).isEmpty();

        // shared directory prefix ['a/b/foo', 'a/b/fop') extracts "a/b"
        TupleDomain<GitColumnHandle> nestedPrefix = TupleDomain.withColumnDomains(Map.of(
                pathName, Domain.create(ValueSet.ofRanges(Range.range(VARCHAR, utf8Slice("a/b/foo"), true, utf8Slice("a/b/fop"), false)), false)));
        assertThat(GitMetadata.getPathPrefix(nestedPrefix, "path_name")).contains("a/b");
    }

    @Test
    public void testTableFunctionFilterPushdownAndMetadata()
    {
        // tree PTF pushes bounded integer depth ranges without ClassCastException and pushes path prefixes
        GitTableHandle treeHandle = new GitTableHandle("default", GitTableFunctionSpec.Kind.TREE.syntheticTableName(), TupleDomain.all())
                .withTableFunction(Optional.of(GitTableFunctionSpec.builder(GitTableFunctionSpec.Kind.TREE)
                        .setToRef(Optional.of("HEAD"))
                        .setRecursive(true)
                        .build()));
        GitColumnHandle treePath = new GitColumnHandle("path", VARCHAR, 0);
        GitColumnHandle treeDepth = new GitColumnHandle("depth", INTEGER, 8);
        Constraint treeConstraint = new Constraint(TupleDomain.withColumnDomains(Map.of(
                treePath, Domain.create(ValueSet.ofRanges(Range.range(VARCHAR, utf8Slice("docs/"), true, utf8Slice("docs0"), false)), false),
                treeDepth, Domain.create(ValueSet.ofRanges(Range.range(INTEGER, 1L, true, 3L, true)), false))));
        ConstraintApplicationResult<ConnectorTableHandle> treeResult = metadata.applyFilter(SESSION, treeHandle, treeConstraint).orElseThrow();
        TupleDomain<GitColumnHandle> pushedTree = ((GitTableHandle) treeResult.getHandle()).constraint();
        assertThat(GitMetadata.getPathPrefix(pushedTree, "path")).contains("docs");
        assertThat(GitMetadata.getMaxDepth(pushedTree)).hasValue(3);

        // diff PTF pushes path_name, old_path_name, change_type; ignores numeric range on similarity_score
        GitTableHandle diffHandle = new GitTableHandle("default", GitTableFunctionSpec.Kind.DIFF.syntheticTableName(), TupleDomain.all())
                .withTableFunction(Optional.of(GitTableFunctionSpec.builder(GitTableFunctionSpec.Kind.DIFF)
                        .setFromRef(Optional.of("HEAD~1"))
                        .setToRef(Optional.of("HEAD"))
                        .build()));
        assertThat(metadata.getTableMetadata(SESSION, diffHandle).getColumns())
                .filteredOn(column -> column.getName().equals("old_commit_id"))
                .extracting(ColumnMetadata::getComment)
                .containsExactly(Optional.of("Id of the compared base commit or merge base"));
        GitColumnHandle diffPath = new GitColumnHandle("path_name", VARCHAR, 4);
        GitColumnHandle diffOldPath = new GitColumnHandle("old_path_name", VARCHAR, 5);
        GitColumnHandle diffChangeType = new GitColumnHandle("change_type", VARCHAR, 6);
        GitColumnHandle diffSimilarity = new GitColumnHandle("similarity_score", INTEGER, 7);
        Constraint diffConstraint = new Constraint(TupleDomain.withColumnDomains(Map.of(
                diffPath, singleValue(VARCHAR, utf8Slice("README.md")),
                diffOldPath, singleValue(VARCHAR, utf8Slice("OLD.md")),
                diffChangeType, singleValue(VARCHAR, utf8Slice("modified")),
                diffSimilarity, Domain.create(ValueSet.ofRanges(Range.range(INTEGER, 50L, true, 100L, true)), false))));
        ConstraintApplicationResult<ConnectorTableHandle> diffResult = metadata.applyFilter(SESSION, diffHandle, diffConstraint).orElseThrow();
        TupleDomain<GitColumnHandle> pushedDiff = ((GitTableHandle) diffResult.getHandle()).constraint();
        assertThat(GitMetadata.getPaths(pushedDiff, "path_name")).contains(List.of("README.md"));
        assertThat(GitMetadata.getPaths(pushedDiff, "old_path_name")).contains(List.of("OLD.md"));
        assertThat(GitMetadata.getChangeTypes(pushedDiff)).contains(Set.of("modified"));
        assertThat(pushedDiff.getDomains().orElseThrow()).doesNotContainKey(diffSimilarity);

        // grep PTF pushes path and ignores numeric range on line_number
        GitTableHandle grepHandle = new GitTableHandle("default", GitTableFunctionSpec.Kind.GREP.syntheticTableName(), TupleDomain.all())
                .withTableFunction(Optional.of(GitTableFunctionSpec.builder(GitTableFunctionSpec.Kind.GREP)
                        .setPattern(Optional.of("TODO"))
                        .setToRef(Optional.of("HEAD"))
                        .build()));
        GitColumnHandle grepPath = new GitColumnHandle("path", VARCHAR, 0);
        GitColumnHandle grepLineNumber = new GitColumnHandle("line_number", INTEGER, 2);
        Constraint grepConstraint = new Constraint(TupleDomain.withColumnDomains(Map.of(
                grepPath, singleValue(VARCHAR, utf8Slice("README.md")),
                grepLineNumber, Domain.create(ValueSet.ofRanges(Range.range(INTEGER, 1L, true, 5L, true)), false))));
        ConstraintApplicationResult<ConnectorTableHandle> grepResult = metadata.applyFilter(SESSION, grepHandle, grepConstraint).orElseThrow();
        TupleDomain<GitColumnHandle> pushedGrep = ((GitTableHandle) grepResult.getHandle()).constraint();
        assertThat(GitMetadata.getPaths(pushedGrep, "path")).contains(List.of("README.md"));
        assertThat(pushedGrep.getDomains().orElseThrow()).doesNotContainKey(grepLineNumber);

        // log and blame PTFs push no WHERE filters and handle numeric ranges cleanly
        GitTableHandle logHandle = new GitTableHandle("default", GitTableFunctionSpec.Kind.LOG.syntheticTableName(), TupleDomain.all())
                .withTableFunction(Optional.of(GitTableFunctionSpec.builder(GitTableFunctionSpec.Kind.LOG)
                        .setToRef(Optional.of("HEAD"))
                        .build()));
        Constraint logConstraint = new Constraint(TupleDomain.withColumnDomains(Map.of(
                new GitColumnHandle("commit_order", INTEGER, 20), Domain.create(ValueSet.ofRanges(Range.range(INTEGER, 1L, true, 5L, true)), false))));
        assertThat(metadata.applyFilter(SESSION, logHandle, logConstraint)).isEmpty();

        GitTableHandle blameHandle = new GitTableHandle("default", GitTableFunctionSpec.Kind.BLAME.syntheticTableName(), TupleDomain.all())
                .withTableFunction(Optional.of(GitTableFunctionSpec.builder(GitTableFunctionSpec.Kind.BLAME)
                        .setPath(Optional.of("README.md"))
                        .setToRef(Optional.of("HEAD"))
                        .build()));
        Constraint blameConstraint = new Constraint(TupleDomain.withColumnDomains(Map.of(
                new GitColumnHandle("line_number", INTEGER, 0), Domain.create(ValueSet.ofRanges(Range.range(INTEGER, 1L, true, 5L, true)), false))));
        assertThat(metadata.applyFilter(SESSION, blameHandle, blameConstraint)).isEmpty();
    }

    private static Constraint commitIdsConstraint(GitColumnHandle column, String... commitIds)
    {
        List<Object> values = Stream.of(commitIds).map(Slices::utf8Slice).collect(toImmutableList());
        return new Constraint(TupleDomain.withColumnDomains(Map.of(column, multipleValues(VARCHAR, values))));
    }
}
