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

import io.trino.spi.connector.ConnectorPageSource;
import io.trino.spi.connector.MemoryContext;
import org.eclipse.jgit.api.Git;
import org.eclipse.jgit.lib.CommitBuilder;
import org.eclipse.jgit.lib.FileMode;
import org.eclipse.jgit.lib.ObjectId;
import org.eclipse.jgit.lib.ObjectInserter;
import org.eclipse.jgit.lib.ObjectReader;
import org.eclipse.jgit.lib.PersonIdent;
import org.eclipse.jgit.lib.RefUpdate;
import org.eclipse.jgit.lib.TreeFormatter;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.eclipse.jgit.lib.Constants.OBJ_BLOB;
import static pl.net.was.trino.git.GitErrorCode.GIT_READ_ERROR;
import static pl.net.was.trino.git.TestingPageSources.emptyDynamicFilter;
import static pl.net.was.trino.git.TestingPageSources.readRows;

public class TestGitObjects
{
    @Test
    public void testReadsLooseAndPackedObjects(@TempDir Path tempDir)
            throws Exception
    {
        try (Git git = Git.init().setDirectory(tempDir.toFile()).setInitialBranch("main").call();
                ObjectInserter inserter = git.getRepository().newObjectInserter()) {
            Files.writeString(tempDir.resolve("packed.txt"), "packed");
            git.add().addFilepattern("packed.txt").call();
            git.commit().setMessage("packed").setSign(false).call();
            git.gc().call();

            Files.createDirectory(tempDir.resolve("dir"));
            Files.writeString(tempDir.resolve("dir/loose.txt"), "loose");
            git.add().addFilepattern("dir/loose.txt").call();
            git.commit().setMessage("loose").setSign(false).call();

            ObjectId tagged = inserter.insert(OBJ_BLOB, "tagged".getBytes(UTF_8));
            inserter.insert(OBJ_BLOB, "unreachable".getBytes(UTF_8));
            inserter.flush();
            RefUpdate update = git.getRepository().updateRef("refs/tags/blob");
            update.setNewObjectId(tagged);
            assertThat(update.update()).isEqualTo(RefUpdate.Result.NEW);

            assertThat(readObjects(git)).containsOnlyKeys(
                            blobId("packed"),
                            blobId("loose"),
                            tagged.getName())
                    .containsValues("packed", "loose", "tagged");

            // direct ObjectReader lookup skips missing and non-blob ids
            String commitId = git.getRepository().resolve("HEAD").getName();
            List<GitColumnHandle> columns = List.of(
                    new GitColumnHandle("object_id", VARCHAR, 0),
                    new GitColumnHandle("contents", VARBINARY, 1));
            ConnectorPageSource selected = new ObjectsTable().createPageSource(
                    columns,
                    git,
                    git.getRepository().getRefDatabase().getRefs(),
                    ScanFilter.builder()
                            .setIds(Optional.of(List.of(
                                    blobId("loose"),
                                    commitId,
                                    "0000000000000000000000000000000000000000")))
                            .build(),
                    emptyDynamicFilter(),
                    MemoryContext.NO_LIMIT);
            assertThat(readRows(selected, columns)).containsExactly(List.of(blobId("loose"), "loose"));
        }
    }

    @Test
    public void testLargeBlobReturnsNullContents(@TempDir Path tempDir)
            throws Exception
    {
        // exceed JGit's default 50 MiB core.streamFileThreshold without mutating global WindowCacheConfig
        long largeSize = 51L * 1024 * 1024;
        String smallContent = "small";
        ObjectId smallBlobId;
        ObjectId largeBlobId;
        try (Git git = Git.init().setDirectory(tempDir.toFile()).setInitialBranch("main").call();
                ObjectInserter inserter = git.getRepository().newObjectInserter()) {
            smallBlobId = inserter.insert(OBJ_BLOB, smallContent.getBytes(UTF_8));
            largeBlobId = inserter.insert(OBJ_BLOB, largeSize, zeroInputStream(largeSize));

            TreeFormatter tree = new TreeFormatter();
            tree.append("large.bin", FileMode.REGULAR_FILE, largeBlobId);
            tree.append("small.txt", FileMode.REGULAR_FILE, smallBlobId);
            ObjectId treeId = inserter.insert(tree);

            PersonIdent ident = new PersonIdent("Test", "test@example.com", Instant.ofEpochSecond(1_700_000_000L), ZoneOffset.UTC);
            CommitBuilder commit = new CommitBuilder();
            commit.setTreeId(treeId);
            commit.setAuthor(ident);
            commit.setCommitter(ident);
            commit.setMessage("large blob");
            ObjectId commitId = inserter.insert(commit);
            inserter.flush();

            RefUpdate refUpdate = git.getRepository().updateRef("refs/heads/main");
            refUpdate.setNewObjectId(commitId);
            assertThat(refUpdate.update()).isEqualTo(RefUpdate.Result.NEW);

            List<GitColumnHandle> columns = List.of(
                    new GitColumnHandle("object_id", VARCHAR, 0),
                    new GitColumnHandle("contents", VARBINARY, 1));
            ConnectorPageSource allObjects = new ObjectsTable().createPageSource(
                    columns,
                    git,
                    git.getRepository().getRefDatabase().getRefs(),
                    Optional.empty(),
                    Optional.empty(),
                    emptyDynamicFilter(),
                    MemoryContext.NO_LIMIT);
            assertThat(readRows(allObjects, columns)).containsExactlyInAnyOrder(
                    Arrays.asList(smallBlobId.getName(), smallContent),
                    Arrays.asList(largeBlobId.getName(), null));

            ConnectorPageSource selected = new ObjectsTable().createPageSource(
                    columns,
                    git,
                    git.getRepository().getRefDatabase().getRefs(),
                    ScanFilter.builder().setIds(Optional.of(List.of(largeBlobId.getName()))).build(),
                    emptyDynamicFilter(),
                    MemoryContext.NO_LIMIT);
            assertThat(readRows(selected, columns)).containsExactly(
                    Arrays.asList(largeBlobId.getName(), null));

            // size and is_binary inspect headers/8KB prefix without inflating the 51 MiB blob
            List<GitColumnHandle> metadataColumns = List.of(
                    new GitColumnHandle("object_id", VARCHAR, 0),
                    new GitColumnHandle("size", BIGINT, 2),
                    new GitColumnHandle("is_binary", BOOLEAN, 3),
                    new GitColumnHandle("line_count", INTEGER, 4),
                    new GitColumnHandle("text", VARCHAR, 5));
            ConnectorPageSource largeMetadata = new ObjectsTable().createPageSource(
                    metadataColumns,
                    git,
                    git.getRepository().getRefDatabase().getRefs(),
                    ScanFilter.builder().setIds(Optional.of(List.of(largeBlobId.getName()))).build(),
                    emptyDynamicFilter(),
                    MemoryContext.NO_LIMIT);
            assertThat(readRows(largeMetadata, metadataColumns)).containsExactly(
                    Arrays.asList(largeBlobId.getName(), largeSize, true, null, null));
        }
    }

    @Test
    public void testStreamingMetadataForLooseWholePackedAndDeltaBlobs(@TempDir Path tempDir)
            throws Exception
    {
        // verify ordinary blobs well below JGit's 50 MiB threshold still open lazily via BlobInspector.newStreamingReader
        String baseText = "alpha-line-".repeat(10_000) + "\n";
        String deltaText = baseText + "delta-suffix\n";
        String looseText = "loose-line\n".repeat(5_000);
        ObjectId baseBlobId;
        ObjectId deltaBlobId;
        ObjectId looseBlobId;
        try (Git git = Git.init().setDirectory(tempDir.toFile()).setInitialBranch("main").call()) {
            Files.writeString(tempDir.resolve("doc.txt"), baseText);
            git.add().addFilepattern("doc.txt").call();
            git.commit().setMessage("base").setSign(false).call();
            baseBlobId = git.getRepository().resolve("HEAD:doc.txt");

            Files.writeString(tempDir.resolve("doc.txt"), deltaText);
            git.add().addFilepattern("doc.txt").call();
            git.commit().setMessage("delta").setSign(false).call();
            deltaBlobId = git.getRepository().resolve("HEAD:doc.txt");

            // pack base and delta so one is stored as a packed delta against the other
            git.gc().call();

            Files.writeString(tempDir.resolve("loose.txt"), looseText);
            git.add().addFilepattern("loose.txt").call();
            git.commit().setMessage("loose").setSign(false).call();
            looseBlobId = git.getRepository().resolve("HEAD:loose.txt");

            try (ObjectReader streamingReader = BlobInspector.newStreamingReader(git.getRepository())) {
                // loose and whole packed blobs open lazily without inflating into memory; JGit always
                // materializes packed deltas on open(), while getKnownBlobSize() reads the delta header directly
                assertThat(BlobInspector.openBlob(streamingReader, looseBlobId).isLarge()).isTrue();
                boolean baseIsLarge = BlobInspector.openBlob(streamingReader, baseBlobId).isLarge();
                boolean deltaIsLarge = BlobInspector.openBlob(streamingReader, deltaBlobId).isLarge();
                // exactly one of the two packed blobs is stored whole (large) and the other as a packed delta
                assertThat(baseIsLarge ^ deltaIsLarge).isTrue();
                assertThat(BlobInspector.getKnownBlobSize(streamingReader, baseBlobId)).isEqualTo(baseText.getBytes(UTF_8).length);
                assertThat(BlobInspector.getKnownBlobSize(streamingReader, deltaBlobId)).isEqualTo(deltaText.getBytes(UTF_8).length);
                assertThat(BlobInspector.getKnownBlobSize(streamingReader, looseBlobId)).isEqualTo(looseText.getBytes(UTF_8).length);
            }

            List<GitColumnHandle> metadataColumns = List.of(
                    new GitColumnHandle("object_id", VARCHAR, 0),
                    new GitColumnHandle("size", BIGINT, 2),
                    new GitColumnHandle("is_binary", BOOLEAN, 3),
                    new GitColumnHandle("line_count", INTEGER, 4),
                    new GitColumnHandle("text", VARCHAR, 5));
            // configure maxBlobBytes = 1024 so text returns NULL while size, is_binary, and line_count still work
            ConnectorPageSource pageSource = new ObjectsTable(1024L).createPageSource(
                    metadataColumns,
                    git,
                    git.getRepository().getRefDatabase().getRefs(),
                    ScanFilter.builder().setIds(Optional.of(List.of(baseBlobId.getName(), deltaBlobId.getName(), looseBlobId.getName()))).build(),
                    emptyDynamicFilter(),
                    MemoryContext.NO_LIMIT);
            assertThat(readRows(pageSource, metadataColumns)).containsExactlyInAnyOrder(
                    Arrays.asList(baseBlobId.getName(), (long) baseText.getBytes(UTF_8).length, false, 1L, null),
                    Arrays.asList(deltaBlobId.getName(), (long) deltaText.getBytes(UTF_8).length, false, 2L, null),
                    Arrays.asList(looseBlobId.getName(), (long) looseText.getBytes(UTF_8).length, false, 5_000L, null));
        }
    }

    private static InputStream zeroInputStream(long length)
    {
        return new InputStream()
        {
            private long remaining = length;

            @Override
            public int read()
            {
                if (remaining <= 0) {
                    return -1;
                }
                remaining--;
                return 0;
            }

            @Override
            public int read(byte[] b, int off, int len)
            {
                if (remaining <= 0) {
                    return -1;
                }
                int count = (int) Math.min(len, remaining);
                Arrays.fill(b, off, off + count, (byte) 0);
                remaining -= count;
                return count;
            }
        };
    }

    @Test
    public void testCorruptObjectThrowsGitReadError(@TempDir Path tempDir)
            throws Exception
    {
        try (Git git = Git.init().setDirectory(tempDir.toFile()).setInitialBranch("main").call()) {
            Files.writeString(tempDir.resolve("corrupt.txt"), "payload");
            git.add().addFilepattern(".").call();
            git.commit().setMessage("corrupt").setSign(false).call();

            String id = blobId("payload");
            Path looseObject = tempDir.resolve(".git/objects").resolve(id.substring(0, 2)).resolve(id.substring(2));
            Files.delete(looseObject);
            Files.write(looseObject, new byte[] {0, 1, 2, 3, 4});

            List<GitColumnHandle> columns = List.of(
                    new GitColumnHandle("object_id", VARCHAR, 0),
                    new GitColumnHandle("contents", VARBINARY, 1));
            ConnectorPageSource pageSource = new ObjectsTable().createPageSource(
                    columns,
                    git,
                    git.getRepository().getRefDatabase().getRefs(),
                    ScanFilter.builder().setIds(Optional.of(List.of(id))).build(),
                    emptyDynamicFilter(),
                    MemoryContext.NO_LIMIT);
            assertTrinoExceptionThrownBy(() -> readRows(pageSource, columns))
                    .hasErrorCode(GIT_READ_ERROR);
        }
    }

    private static Map<String, String> readObjects(Git git)
            throws IOException
    {
        List<GitColumnHandle> columns = List.of(
                new GitColumnHandle("object_id", VARCHAR, 0),
                new GitColumnHandle("contents", VARBINARY, 1));
        ConnectorPageSource pageSource = new ObjectsTable().createPageSource(
                columns,
                git,
                git.getRepository().getRefDatabase().getRefs(),
                Optional.empty(),
                Optional.empty(),
                emptyDynamicFilter(),
                MemoryContext.NO_LIMIT);
        Map<String, String> objects = new HashMap<>();
        for (List<Object> row : readRows(pageSource, columns)) {
            assertThat(row.get(1)).isNotNull();
            objects.put((String) row.get(0), (String) row.get(1));
        }
        return objects;
    }

    private static String blobId(String contents)
    {
        try (ObjectInserter.Formatter formatter = new ObjectInserter.Formatter()) {
            return formatter.idFor(OBJ_BLOB, contents.getBytes(UTF_8)).getName();
        }
    }
}
