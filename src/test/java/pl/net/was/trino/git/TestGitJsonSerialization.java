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

import com.google.inject.Injector;
import io.airlift.bootstrap.Bootstrap;
import io.airlift.bootstrap.LifeCycleManager;
import io.airlift.json.JsonCodec;
import io.airlift.json.JsonCodecFactory;
import io.airlift.json.JsonModule;
import io.trino.block.BlockJsonSerde;
import io.trino.plugin.base.TypeDeserializerModule;
import io.trino.spi.HostAddress;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockEncodingSerde;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.Range;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.predicate.ValueSet;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.MapType;
import io.trino.spi.type.TypeManager;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.UUID;

import static io.airlift.json.JsonBinder.jsonBinder;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.metadata.InternalBlockEncodingSerde.TESTING_BLOCK_ENCODING_SERDE;
import static io.trino.spi.predicate.Domain.multipleValues;
import static io.trino.spi.type.DateTimeEncoding.packDateTimeWithZone;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.TimeZoneKey.UTC_KEY;
import static io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_SECONDS;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;

@TestInstance(PER_CLASS)
public class TestGitJsonSerialization
{
    private LifeCycleManager lifeCycleManager;
    private JsonCodecFactory codecFactory;

    @BeforeAll
    public void setUp()
    {
        Injector injector = new Bootstrap(
                new JsonModule(),
                new TypeDeserializerModule(),
                binder -> {
                    binder.bind(TypeManager.class).toInstance(TESTING_TYPE_MANAGER);
                    binder.bind(BlockEncodingSerde.class).toInstance(TESTING_BLOCK_ENCODING_SERDE);
                    jsonBinder(binder).addSerializerBinding(Block.class).to(BlockJsonSerde.Serializer.class);
                    jsonBinder(binder).addDeserializerBinding(Block.class).to(BlockJsonSerde.Deserializer.class);
                })
                .doNotInitializeLogging()
                .quiet()
                .initialize();
        lifeCycleManager = injector.getInstance(LifeCycleManager.class);
        codecFactory = injector.getInstance(JsonCodecFactory.class);
    }

    @AfterAll
    public void tearDown()
    {
        if (lifeCycleManager != null) {
            lifeCycleManager.stop();
        }
    }

    @Test
    public void testGitColumnHandleRoundTrip()
    {
        JsonCodec<GitColumnHandle> codec = codecFactory.jsonCodec(GitColumnHandle.class);
        List<GitColumnHandle> handles = List.of(
                new GitColumnHandle("object_id", VARCHAR, 0),
                new GitColumnHandle("parents", new ArrayType(VARCHAR), 6),
                new GitColumnHandle("commit_time", TIMESTAMP_TZ_SECONDS, 8),
                new GitColumnHandle("attributes", new MapType(VARCHAR, VARCHAR, TESTING_TYPE_MANAGER.getTypeOperators()), 6),
                new GitColumnHandle("depth", INTEGER, 7));

        for (GitColumnHandle handle : handles) {
            assertThat(codec.fromJson(codec.toJson(handle))).isEqualTo(handle);
        }
    }

    @Test
    public void testGitTransactionHandleRoundTrip()
    {
        JsonCodec<GitTransactionHandle> codec = codecFactory.jsonCodec(GitTransactionHandle.class);
        GitTransactionHandle handle = new GitTransactionHandle(UUID.fromString("123e4567-e89b-12d3-a456-426614174000"));
        assertThat(codec.fromJson(codec.toJson(handle))).isEqualTo(handle);
    }

    @Test
    public void testSnapshotRoundTrip()
    {
        JsonCodec<Snapshot> codec = codecFactory.jsonCodec(Snapshot.class);

        Snapshot latest = Snapshot.latest(7);
        String latestJson = codec.toJson(latest);
        assertThat(latestJson).doesNotContain("retainedSizeInBytes");
        assertThat(codec.fromJson(latestJson)).isEqualTo(latest);

        Snapshot pinned = Snapshot.pinned(
                11,
                Map.of(
                        "refs/heads/main", "0123456789abcdef0123456789abcdef01234567",
                        "refs/tags/v1.0", "fedcba9876543210fedcba9876543210fedcba98"),
                Map.of(
                        "HEAD", "refs/heads/main",
                        "refs/remotes/origin/HEAD", "refs/heads/main"));
        String pinnedJson = codec.toJson(pinned);
        assertThat(pinnedJson).doesNotContain("retainedSizeInBytes");
        assertThat(codec.fromJson(pinnedJson)).isEqualTo(pinned);
        assertThat(pinned.symbolicTargets()).containsEntry("refs/remotes/origin/HEAD", "refs/heads/main");
    }

    @Test
    public void testConstrainedGitTableHandleRoundTrip()
    {
        JsonCodec<GitTableHandle> codec = codecFactory.jsonCodec(GitTableHandle.class);

        GitColumnHandle treeCommitId = new GitColumnHandle("commit_id", VARCHAR, 0);
        GitColumnHandle depth = new GitColumnHandle("depth", INTEGER, 7);
        TupleDomain<GitColumnHandle> treeConstraint = TupleDomain.withColumnDomains(Map.of(
                treeCommitId, multipleValues(VARCHAR, List.of(
                        utf8Slice("0123456789abcdef0123456789abcdef01234567"),
                        utf8Slice("fedcba9876543210fedcba9876543210fedcba98"))),
                depth, Domain.create(ValueSet.ofRanges(Range.lessThanOrEqual(INTEGER, 2L)), false)));
        GitTableHandle treesHandle = new GitTableHandle("default", "trees", treeConstraint, OptionalLong.of(42));
        assertThat(codec.fromJson(codec.toJson(treesHandle))).isEqualTo(treesHandle);

        GitColumnHandle commitTime = new GitColumnHandle("commit_time", TIMESTAMP_TZ_SECONDS, 8);
        TupleDomain<GitColumnHandle> commitConstraint = TupleDomain.withColumnDomains(Map.of(
                commitTime, Domain.create(ValueSet.ofRanges(Range.greaterThanOrEqual(
                        TIMESTAMP_TZ_SECONDS,
                        packDateTimeWithZone(1_700_000_000_000L, UTC_KEY))), false)));
        GitTableHandle commitsHandle = new GitTableHandle("default", "commits", commitConstraint, OptionalLong.of(10));
        assertThat(codec.fromJson(codec.toJson(commitsHandle))).isEqualTo(commitsHandle);

        GitTableHandle versionedRefHandle = new GitTableHandle("default", "files", TupleDomain.all())
                .withVersion(Optional.of(GitTableHandle.TableVersion.forRef("v1.0")));
        assertThat(codec.fromJson(codec.toJson(versionedRefHandle))).isEqualTo(versionedRefHandle);

        GitTableHandle versionedTimeHandle = new GitTableHandle("default", "files", TupleDomain.all())
                .withVersion(Optional.of(GitTableHandle.TableVersion.forTimestamp(1_700_000_000L)));
        assertThat(codec.fromJson(codec.toJson(versionedTimeHandle))).isEqualTo(versionedTimeHandle);

        GitTableHandle pinnedFilesHandle = new GitTableHandle("default", "files", TupleDomain.all())
                .withPinnedCommitId(Optional.of("0123456789abcdef0123456789abcdef01234567"))
                .withRegistrationId(Optional.of("dyn:reg-123"));
        assertThat(codec.fromJson(codec.toJson(pinnedFilesHandle))).isEqualTo(pinnedFilesHandle);

        JsonCodec<GitInsertTableHandle> insertCodec = codecFactory.jsonCodec(GitInsertTableHandle.class);
        GitInsertTableHandle insertHandle = GitInsertTableHandle.builder("default", "files")
                .setInputColumns(List.of(
                        new GitColumnHandle("path", VARCHAR, 0),
                        new GitColumnHandle("text", VARCHAR, 9)))
                .setTargetBranchRef(Optional.of("refs/heads/feature"))
                .setExpectedOldOid(Optional.of("0123456789abcdef0123456789abcdef01234567"))
                .setMaxWritePayloadBytes(1024 * 1024)
                .setRegistrationId(Optional.of("dyn:reg-123"))
                .build();
        assertThat(insertCodec.fromJson(insertCodec.toJson(insertHandle))).isEqualTo(insertHandle);

        JsonCodec<GitMergeTableHandle> mergeCodec = codecFactory.jsonCodec(GitMergeTableHandle.class);
        GitMergeTableHandle mergeHandle = GitMergeTableHandle.builder(
                        pinnedFilesHandle,
                        new GitColumnHandle(GitTableReader.MERGE_ROW_ID_COLUMN_NAME, FilesTable.MERGE_ROW_ID_TYPE, -1))
                .setDataColumns(List.of(
                        new GitColumnHandle("path", VARCHAR, 0),
                        new GitColumnHandle("text", VARCHAR, 9)))
                .setUpdateCaseColumnNames(Map.of(0, List.of("text"), 1, List.of("mode", "path")))
                .setTargetBranchRef(Optional.of("refs/heads/feature"))
                .setExpectedOldOid(Optional.of("0123456789abcdef0123456789abcdef01234567"))
                .setMaxWritePayloadBytes(1024 * 1024)
                .build();
        assertThat(mergeCodec.fromJson(mergeCodec.toJson(mergeHandle))).isEqualTo(mergeHandle);

        GitTableFunctionSpec grepSpec = GitTableFunctionSpec.builder(GitTableFunctionSpec.Kind.GREP)
                .setPattern(Optional.of("TODO"))
                .setToRef(Optional.of("main"))
                .setPathGlob(Optional.of("src/**/*.java"))
                .setIgnoreCase(true)
                .setMaxMatchesPerFile(OptionalInt.of(50))
                .build();
        GitTableHandle ptfTableHandle = new GitTableHandle("default", GitTableFunctionSpec.Kind.GREP.syntheticTableName(), TupleDomain.all())
                .withTableFunction(Optional.of(grepSpec))
                .withLimit(OptionalLong.of(25));
        assertThat(codec.fromJson(codec.toJson(ptfTableHandle))).isEqualTo(ptfTableHandle);

        JsonCodec<GitTableFunctionHandle> ptfCodec = codecFactory.jsonCodec(GitTableFunctionHandle.class);
        GitTableFunctionHandle ptfHandle = new GitTableFunctionHandle(ptfTableHandle);
        assertThat(ptfCodec.fromJson(ptfCodec.toJson(ptfHandle))).isEqualTo(ptfHandle);

        JsonCodec<GitSplit> splitCodec = codecFactory.jsonCodec(GitSplit.class);
        DynamicRepositorySpec dynamicSpec = DynamicRepositorySpec.builder("dynamic_repo", "https://example.com/dynamic.git", RepositoryMode.PARTIAL_CLONE)
                .setRegistrationId("dyn:test-1")
                .setCredentialProfileName(Optional.of("gh"))
                .setFetchRefspecs(List.of("+refs/heads/*:refs/heads/*"))
                .setFetchIntervalMillis(30_000L)
                .setCloneDepth(OptionalInt.of(10))
                .setFilter(Optional.of("blob:none"))
                .setManaged(false)
                .build();
        GitSplit grepSplit = GitSplit.builder(new SchemaTableName("dynamic_repo", GitTableFunctionSpec.Kind.GREP.syntheticTableName()), Snapshot.latest(3))
                .setCommitIds(Optional.of(List.of("0123456789abcdef0123456789abcdef01234567")))
                .setPaths(Optional.of(List.of("README.md", "docs/guide.md")))
                .setObjectIds(Optional.of(List.of(
                        "1111111111111111111111111111111111111111",
                        "2222222222222222222222222222222222222222")))
                .setSplitAffinity(false)
                .setRepositorySpec(Optional.of(dynamicSpec))
                .build();
        String splitJson = splitCodec.toJson(grepSplit);
        assertThat(splitJson).doesNotContain("retainedSizeInBytes");
        assertThat(splitCodec.fromJson(splitJson)).isEqualTo(grepSplit);

        // coordinator-pinned managed split reports isRemotelyAccessible() == false and omits affinity key
        GitSplit localSplit = GitSplit.builder(new SchemaTableName("managed_repo", "files"), Snapshot.latest(1))
                .setSplitAffinity(true)
                .setAddresses(List.of(HostAddress.fromParts("127.0.0.1", 8080)))
                .build();
        assertThat(localSplit.isRemotelyAccessible()).isFalse();
        assertThat(localSplit.getAffinityKey()).isEmpty();
        assertThat(splitCodec.fromJson(splitCodec.toJson(localSplit))).isEqualTo(localSplit);
    }
}
