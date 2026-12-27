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
import io.trino.spi.type.TypeOperators;
import org.eclipse.jgit.api.Git;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static org.assertj.core.api.Assertions.assertThat;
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
            ConnectorPageSource pageSource = new TreesTable().createPageSource(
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
        MapType mapType = new MapType(VARCHAR, VARCHAR, new TypeOperators());
        List<GitColumnHandle> columns = List.of(
                new GitColumnHandle("path_name", VARCHAR, 0),
                new GitColumnHandle("attributes", mapType, 1));
        Map<String, Object> attributes = new HashMap<>();
        try (Git repo = repositoryManager.getRepository("default", Snapshot.latest(0))) {
            ConnectorPageSource pageSource = new TreesTable().createPageSource(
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

            MapType mapType = new MapType(VARCHAR, VARCHAR, new TypeOperators());
            List<GitColumnHandle> columns = List.of(
                    new GitColumnHandle("path_name", VARCHAR, 0),
                    new GitColumnHandle("attributes", mapType, 1));
            ConnectorPageSource pageSource = new TreesTable().createPageSource(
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
                    .allSatisfy(row -> assertThat(row.get(1)).isEqualTo(Map.of("text", "true", "eol", "crlf")));
            assertThat(rows.stream().filter(row -> row.get(0).equals("sub/b.bin")).toList())
                    .allSatisfy(row -> assertThat(row.get(1)).isEqualTo(Map.of("binary", "true", "diff", "false", "merge", "false", "text", "false")));
        }
    }
}
