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
import io.trino.spi.type.MapType;
import org.eclipse.jgit.api.Git;
import org.eclipse.jgit.lib.CommitBuilder;
import org.eclipse.jgit.lib.FileMode;
import org.eclipse.jgit.lib.ObjectId;
import org.eclipse.jgit.lib.ObjectInserter;
import org.eclipse.jgit.lib.PersonIdent;
import org.eclipse.jgit.lib.RefUpdate;
import org.eclipse.jgit.lib.TreeFormatter;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER;
import static org.assertj.core.api.Assertions.assertThat;
import static org.eclipse.jgit.lib.Constants.OBJ_BLOB;
import static pl.net.was.trino.git.TestingPageSources.emptyDynamicFilter;
import static pl.net.was.trino.git.TestingPageSources.readRows;

public class TestGitTrees
{
    @Test
    public void testFileModes(@TempDir Path tempDir)
            throws Exception
    {
        try (Git git = Git.init().setDirectory(tempDir.toFile()).setInitialBranch("main").call()) {
            Files.writeString(tempDir.resolve("file.txt"), "file");
            Path script = Files.writeString(tempDir.resolve("run.sh"), "#!/bin/sh");
            Files.setPosixFilePermissions(script, PosixFilePermissions.fromString("rwxr-xr-x"));
            Files.createDirectories(tempDir.resolve("dir/nested"));
            Files.writeString(tempDir.resolve("dir/nested/deep.txt"), "deep");
            Files.createSymbolicLink(tempDir.resolve("link"), Path.of("file.txt"));
            git.add().addFilepattern(".").call();
            git.commit().setMessage("modes").setSign(false).call();

            List<GitColumnHandle> columns = List.of(
                    new GitColumnHandle("path_name", VARCHAR, 0),
                    new GitColumnHandle("file_mode", VARCHAR, 1),
                    new GitColumnHandle("mode", VARCHAR, 2),
                    new GitColumnHandle("depth", INTEGER, 3));
            ConnectorPageSource pageSource = new TreesTable(TESTING_TYPE_MANAGER).createPageSource(
                    columns,
                    git,
                    git.getRepository().getRefDatabase().getRefs(),
                    Optional.empty(),
                    Optional.empty(),
                    emptyDynamicFilter(),
                    MemoryContext.NO_LIMIT);
            List<List<Object>> rows = readRows(pageSource, columns);
            // directories come before their contents
            assertThat(rows).containsExactly(
                    List.of("dir", "directory", "040000", 0L),
                    List.of("dir/nested", "directory", "040000", 1L),
                    List.of("dir/nested/deep.txt", "file", "100644", 2L),
                    List.of("file.txt", "file", "100644", 0L),
                    List.of("link", "symlink", "120000", 0L),
                    List.of("run.sh", "executable", "100755", 0L));
        }
    }

    @Test
    public void testAttributes(@TempDir Path tempDir)
            throws Exception
    {
        Path source = tempDir.resolve("source");
        try (Git git = Git.init().setDirectory(source.toFile()).setInitialBranch("main").call()) {
            Files.writeString(source.resolve(".gitattributes"), "*.sh text eol=lf\n*.bin -diff\n");
            Files.writeString(source.resolve("run.sh"), "#!/bin/sh");
            Files.writeString(source.resolve("data.bin"), "data");
            git.add().addFilepattern(".").call();
            git.commit().setMessage("attributes").setSign(false).call();
        }
        // read from a bare clone, like the connector does
        GitRepositoryManager repositoryManager = new GitRepositoryManager(new GitConfig()
                .setUrl(source.toUri())
                .setCacheDirectory(tempDir.resolve("cache").toFile()));
        MapType mapType = new MapType(VARCHAR, VARCHAR, TESTING_TYPE_MANAGER.getTypeOperators());
        List<GitColumnHandle> columns = List.of(
                new GitColumnHandle("path_name", VARCHAR, 0),
                new GitColumnHandle("attributes", mapType, 1));
        Map<String, Object> attributes = new HashMap<>();
        try (Git repo = repositoryManager.getRepository("default", Snapshot.latest(0))) {
            ConnectorPageSource pageSource = new TreesTable(TESTING_TYPE_MANAGER).createPageSource(
                    columns,
                    repo,
                    repo.getRepository().getRefDatabase().getRefs(),
                    Optional.empty(),
                    Optional.empty(),
                    emptyDynamicFilter(),
                    MemoryContext.NO_LIMIT);
            for (List<Object> row : readRows(pageSource, columns)) {
                attributes.put((String) row.get(0), row.get(1));
            }
        }
        finally {
            repositoryManager.close();
        }
        assertThat(attributes).isEqualTo(Map.of(
                ".gitattributes", Map.of(),
                "run.sh", Map.of("text", "true", "eol", "lf"),
                "data.bin", Map.of("diff", "false")));
    }

    @Test
    public void testNestedAttributesAndCachedSubtreesAcrossCommits(@TempDir Path tempDir)
            throws Exception
    {
        try (Git git = Git.init().setDirectory(tempDir.toFile()).setInitialBranch("main").call()) {
            Files.writeString(tempDir.resolve(".gitattributes"), "*.txt text eol=lf\n*.bin binary\n");
            Files.createDirectories(tempDir.resolve("sub"));
            Files.writeString(tempDir.resolve("sub/.gitattributes"), "*.txt eol=crlf\n");
            Files.writeString(tempDir.resolve("sub/a.txt"), "a");
            Files.writeString(tempDir.resolve("sub/b.bin"), "b");
            Files.writeString(tempDir.resolve("root.txt"), "v1");
            git.add().addFilepattern(".").call();
            git.commit().setMessage("first").setSign(false).call();

            // second commit leaves sub/ untouched so the subtree entry cache hits
            Files.writeString(tempDir.resolve("root.txt"), "v2");
            git.add().addFilepattern("root.txt").call();
            git.commit().setMessage("second").setSign(false).call();

            MapType mapType = new MapType(VARCHAR, VARCHAR, TESTING_TYPE_MANAGER.getTypeOperators());
            List<GitColumnHandle> columns = List.of(
                    new GitColumnHandle("path_name", VARCHAR, 0),
                    new GitColumnHandle("attributes", mapType, 1));
            ConnectorPageSource pageSource = new TreesTable(TESTING_TYPE_MANAGER).createPageSource(
                    columns,
                    git,
                    git.getRepository().getRefDatabase().getRefs(),
                    ScanFilter.builder().setPaths(Optional.of(List.of("sub/a.txt", "sub/b.bin"))).build(),
                    emptyDynamicFilter(),
                    MemoryContext.NO_LIMIT);
            List<List<Object>> rows = readRows(pageSource, columns);
            // each of the 2 commits yields sub, sub/a.txt, and sub/b.bin
            assertThat(rows).hasSize(6);
            assertThat(rows.stream().filter(row -> row.get(0).equals("sub/a.txt")).toList())
                    .hasSize(2)
                    .allSatisfy(row -> assertThat(row.get(1)).isEqualTo(Map.of("text", "true", "eol", "crlf")));
            assertThat(rows.stream().filter(row -> row.get(0).equals("sub/b.bin")).toList())
                    .hasSize(2)
                    .allSatisfy(row -> assertThat(row.get(1)).isEqualTo(Map.of("binary", "true", "diff", "false", "merge", "false", "text", "false")));
        }
    }

    @Test
    public void testUnspecifiedAttributeResetAndRetainedMemoryAccounting(@TempDir Path tempDir)
            throws Exception
    {
        try (Git git = Git.init().setDirectory(tempDir.toFile()).setInitialBranch("main").call()) {
            Files.writeString(tempDir.resolve(".gitattributes"), "* text diff\nreset.txt !text !diff\n");
            Files.writeString(tempDir.resolve("keep.txt"), "keep");
            Files.writeString(tempDir.resolve("reset.txt"), "reset");
            git.add().addFilepattern(".").call();
            git.commit().setMessage("attrs").setSign(false).call();

            MapType mapType = new MapType(VARCHAR, VARCHAR, TESTING_TYPE_MANAGER.getTypeOperators());
            List<GitColumnHandle> columns = List.of(
                    new GitColumnHandle("path_name", VARCHAR, 0),
                    new GitColumnHandle("attributes", mapType, 1));
            long[] maxRetainedBytes = {0};
            long[] lastRetainedBytes = {0};
            MemoryContext recordingContext = bytes -> {
                lastRetainedBytes[0] = bytes;
                maxRetainedBytes[0] = Math.max(maxRetainedBytes[0], bytes);
            };
            ConnectorPageSource pageSource = new TreesTable(TESTING_TYPE_MANAGER).createPageSource(
                    columns,
                    git,
                    git.getRepository().getRefDatabase().getRefs(),
                    Optional.empty(),
                    Optional.empty(),
                    emptyDynamicFilter(),
                    recordingContext);
            Map<String, Object> attributes = new HashMap<>();
            for (List<Object> row : readRows(pageSource, columns)) {
                attributes.put((String) row.get(0), row.get(1));
            }
            assertThat(attributes).isEqualTo(Map.of(
                    ".gitattributes", Map.of("text", "true", "diff", "true"),
                    "keep.txt", Map.of("text", "true", "diff", "true"),
                    "reset.txt", Map.of()));
            assertThat(maxRetainedBytes[0]).isGreaterThan(0);
            assertThat(lastRetainedBytes[0]).isEqualTo(0);

            // zero-column scan still reports tree-cache retained bytes (> 0) and releases on close
            long[] zeroColMax = {0};
            long[] zeroColLast = {0};
            MemoryContext zeroColContext = bytes -> {
                zeroColLast[0] = bytes;
                zeroColMax[0] = Math.max(zeroColMax[0], bytes);
            };
            ConnectorPageSource zeroColSource = new TreesTable(TESTING_TYPE_MANAGER).createPageSource(
                    List.of(),
                    git,
                    git.getRepository().getRefDatabase().getRefs(),
                    Optional.empty(),
                    Optional.empty(),
                    emptyDynamicFilter(),
                    zeroColContext);
            assertThat(readRows(zeroColSource, List.of())).hasSize(3);
            assertThat(zeroColMax[0]).isGreaterThan(0);
            assertThat(zeroColLast[0]).isEqualTo(0);
        }
    }

    @Test
    public void testMixedEncodingPrefixFilterAndLargeAttributesMemory(@TempDir Path tempDir)
            throws Exception
    {
        try (Git git = Git.init().setDirectory(tempDir.toFile()).setInitialBranch("main").call();
                ObjectInserter inserter = git.getRepository().newObjectInserter()) {
            ObjectId fileBlob = inserter.insert(OBJ_BLOB, "hello".getBytes(StandardCharsets.UTF_8));
            // 1.2 MB .gitattributes blob exceeds MAX_HANDLER_CACHE_BYTES and tests active-layer memory accounting
            byte[] largeAttrs = ("* text\n" + "#".repeat(1_200_000) + "\n").getBytes(StandardCharsets.UTF_8);
            ObjectId attrsBlob = inserter.insert(OBJ_BLOB, largeAttrs);

            // child filename has invalid UTF-8 byte 0xff under UTF-8 directory "é" -> JGit decodes full path as "Ã©/ÿ"
            TreeFormatter childTree = new TreeFormatter();
            childTree.append(".gitattributes".getBytes(StandardCharsets.UTF_8), FileMode.REGULAR_FILE, attrsBlob);
            childTree.append(new byte[] {(byte) 0xFF}, FileMode.REGULAR_FILE, fileBlob);
            ObjectId childTreeId = inserter.insert(childTree);

            TreeFormatter rootTree = new TreeFormatter();
            rootTree.append(".gitattributes".getBytes(StandardCharsets.UTF_8), FileMode.REGULAR_FILE, attrsBlob);
            rootTree.append("é".getBytes(StandardCharsets.UTF_8), FileMode.TREE, childTreeId);
            ObjectId rootTreeId = inserter.insert(rootTree);

            PersonIdent ident = new PersonIdent("Test", "test@example.com", Instant.ofEpochSecond(1_700_000_000L), ZoneOffset.UTC);
            CommitBuilder commit = new CommitBuilder();
            commit.setTreeId(rootTreeId);
            commit.setAuthor(ident);
            commit.setCommitter(ident);
            commit.setMessage("mixed encoding");
            ObjectId commitId = inserter.insert(commit);
            inserter.flush();

            RefUpdate refUpdate = git.getRepository().updateRef("refs/heads/main");
            refUpdate.setNewObjectId(commitId);
            assertThat(refUpdate.update()).isEqualTo(RefUpdate.Result.NEW);

            MapType mapType = new MapType(VARCHAR, VARCHAR, TESTING_TYPE_MANAGER.getTypeOperators());
            List<GitColumnHandle> columns = List.of(
                    new GitColumnHandle("path_name", VARCHAR, 0),
                    new GitColumnHandle("attributes", mapType, 1));
            long[] maxRetained = {0};
            MemoryContext recordingContext = bytes -> maxRetained[0] = Math.max(maxRetained[0], bytes);
            ConnectorPageSource filtered = new TreesTable(TESTING_TYPE_MANAGER).createPageSource(
                    columns,
                    git,
                    git.getRepository().getRefDatabase().getRefs(),
                    ScanFilter.builder().setPathPrefix(Optional.of("\u00c3\u00a9")).build(),
                    emptyDynamicFilter(),
                    recordingContext);
            List<List<Object>> rows = readRows(filtered, columns);
            assertThat(rows).anySatisfy(row -> {
                assertThat(row.get(0)).isEqualTo("\u00c3\u00a9/\u00ff");
                assertThat(row.get(1)).isEqualTo(Map.of("text", "true"));
            });
            // oversized root handler (2.4 MB) + root AttributesNode (2.4 MB) + child AttributesNode (2.4 MB) > 7 MB
            assertThat(maxRetained[0]).isGreaterThan(7_000_000L);
        }
    }
}
