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
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.predicate.TupleDomain;
import org.eclipse.jgit.api.Git;
import org.eclipse.jgit.api.MergeResult;
import org.eclipse.jgit.diff.RawText;
import org.eclipse.jgit.lib.PersonIdent;
import org.eclipse.jgit.revwalk.RevCommit;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.Set;

import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.testing.TestingConnectorSession.SESSION;
import static io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER;
import static java.time.ZoneOffset.UTC;
import static java.util.UUID.randomUUID;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static pl.net.was.trino.git.TestingPageSources.emptyDynamicFilter;
import static pl.net.was.trino.git.TestingPageSources.readRows;

@TestInstance(PER_CLASS)
public class TestGitDiffStats
{
    private static final List<GitColumnHandle> COLUMNS = List.of(
            new GitColumnHandle("commit_id", VARCHAR, 0),
            new GitColumnHandle("old_commit_id", VARCHAR, 1),
            new GitColumnHandle("path_name", VARCHAR, 2),
            new GitColumnHandle("change_type", VARCHAR, 3),
            new GitColumnHandle("added_lines", INTEGER, 4));

    private GitConfig config;
    private GitRepositoryManager repositoryManager;
    private RevCommit root;
    private RevCommit feature;
    private RevCommit main;
    private RevCommit merge;

    @BeforeAll
    public void setUp(@TempDir Path tempDir)
            throws Exception
    {
        Path source = tempDir.resolve("source");
        try (Git git = Git.init().setDirectory(source.toFile()).setInitialBranch("main").call()) {
            root = commit(git, source, "root.txt", 1);
            git.checkout().setCreateBranch(true).setName("feature").call();
            feature = commit(git, source, "feature.txt", 2);
            git.checkout().setName("main").call();
            main = commit(git, source, "main.txt", 3);
            MergeResult result = git.merge()
                    .include(git.getRepository().exactRef("refs/heads/feature"))
                    .setCommit(false)
                    .call();
            assertThat(result.getMergeStatus().isSuccessful()).isTrue();
            merge = git.commit().setMessage("merge").setAuthor(ident(4)).setCommitter(ident(4)).setSign(false).call();
        }
        config = new GitConfig()
                .setUrl(source.toUri())
                .setCacheDirectory(tempDir.resolve("cache").toFile());
        repositoryManager = new GitRepositoryManager(config);
    }

    @AfterAll
    public void tearDown()
    {
        repositoryManager.close();
    }

    @Test
    public void testComparesCommitsWithFirstParent()
            throws IOException
    {
        assertThat(read(Optional.empty())).containsExactlyInAnyOrder(
                row(root, null, "root.txt", "added", 1),
                row(feature, root, "feature.txt", "added", 1),
                row(main, root, "main.txt", "added", 1),
                row(merge, main, "feature.txt", "added", 1));
    }

    @Test
    public void testReadsSelectedCommits()
            throws IOException
    {
        assertThat(read(Optional.of(List.of(main.getName())))).containsExactly(
                row(main, root, "main.txt", "added", 1));
        assertThat(read(Optional.of(List.of(root.getName(), merge.getName())))).containsExactlyInAnyOrder(
                row(root, null, "root.txt", "added", 1),
                row(merge, main, "feature.txt", "added", 1));
    }

    @Test
    public void testCopies(@TempDir Path tempDir)
            throws Exception
    {
        Path source = tempDir.resolve("source");
        String contents = "a file long enough to be compared for similarity\n".repeat(10);
        RevCommit copied;
        RevCommit moved;
        try (Git git = Git.init().setDirectory(source.toFile()).setInitialBranch("main").call()) {
            Files.writeString(source.resolve("original.txt"), contents);
            git.add().addFilepattern(".").call();
            git.commit().setMessage("original").setAuthor(ident(1)).setCommitter(ident(1)).setSign(false).call();
            // copying a file that is kept is an added file
            Files.writeString(source.resolve("copy.txt"), contents);
            git.add().addFilepattern(".").call();
            copied = git.commit().setMessage("copy").setAuthor(ident(2)).setCommitter(ident(2)).setSign(false).call();
            // moving a file to more than one path is a rename and copies
            Files.delete(source.resolve("original.txt"));
            Files.writeString(source.resolve("first.txt"), contents);
            Files.writeString(source.resolve("second.txt"), contents);
            git.add().addFilepattern(".").call();
            git.rm().addFilepattern("original.txt").call();
            moved = git.commit().setMessage("move").setAuthor(ident(3)).setCommitter(ident(3)).setSign(false).call();
        }
        GitRepositoryManager manager = new GitRepositoryManager(new GitConfig()
                .setUrl(source.toUri())
                .setCacheDirectory(tempDir.resolve("cache").toFile()));
        try {
            List<GitColumnHandle> columns = List.of(
                    new GitColumnHandle("commit_id", VARCHAR, 0),
                    new GitColumnHandle("path_name", VARCHAR, 1),
                    new GitColumnHandle("change_type", VARCHAR, 2));
            Git repo = manager.getRepository("default", Snapshot.latest(0));
            ConnectorPageSource pageSource = new DiffStatsTable().createPageSource(
                    columns,
                    repo,
                    repo.getRepository().getRefDatabase().getRefs(),
                    Optional.of(List.of(copied.getName(), moved.getName())),
                    Optional.empty(),
                    emptyDynamicFilter(),
                    MemoryContext.NO_LIMIT);
            assertThat(readRows(pageSource, columns)).containsExactlyInAnyOrder(
                    List.of(copied.getName(), "copy.txt", "added"),
                    List.of(moved.getName(), "first.txt", "renamed"),
                    List.of(moved.getName(), "second.txt", "copied"));
        }
        finally {
            manager.close();
        }
    }

    @Test
    public void testFastPathLineCounts(@TempDir Path tempDir)
            throws Exception
    {
        try (Git git = Git.init().setDirectory(tempDir.toFile()).setInitialBranch("main").call()) {
            // empty file, no-trailing-newline file, >8 KB streaming text file, and binary file
            Files.writeString(tempDir.resolve("empty.txt"), "");
            Files.writeString(tempDir.resolve("no_newline.txt"), "line1\nline2");
            Files.writeString(tempDir.resolve("large.txt"), "0123456789abcdef\n".repeat(1000));
            Files.write(tempDir.resolve("image.bin"), new byte[] {0, 1, 2, 3, 4});
            git.add().addFilepattern(".").call();
            RevCommit addCommit = git.commit().setMessage("add").setAuthor(ident(1)).setCommitter(ident(1)).setSign(false).call();

            // 100% rename of text and binary files, plus modify and delete
            Files.move(tempDir.resolve("no_newline.txt"), tempDir.resolve("renamed.txt"));
            Files.move(tempDir.resolve("image.bin"), tempDir.resolve("renamed.bin"));
            Files.writeString(tempDir.resolve("large.txt"), "0123456789abcdef\n".repeat(1000) + "extra\n");
            Files.delete(tempDir.resolve("empty.txt"));
            git.add().addFilepattern(".").call();
            git.rm().addFilepattern("no_newline.txt").addFilepattern("image.bin").addFilepattern("empty.txt").call();
            RevCommit changeCommit = git.commit().setMessage("change").setAuthor(ident(2)).setCommitter(ident(2)).setSign(false).call();

            List<GitColumnHandle> columns = List.of(
                    new GitColumnHandle("commit_id", VARCHAR, 0),
                    new GitColumnHandle("path_name", VARCHAR, 1),
                    new GitColumnHandle("change_type", VARCHAR, 2),
                    new GitColumnHandle("added_lines", INTEGER, 3),
                    new GitColumnHandle("deleted_lines", INTEGER, 4));
            ConnectorPageSource pageSource = new DiffStatsTable().createPageSource(
                    columns,
                    git,
                    git.getRepository().getRefDatabase().getRefs(),
                    ScanFilter.builder().setIds(Optional.of(List.of(addCommit.getName(), changeCommit.getName()))).build(),
                    emptyDynamicFilter(),
                    MemoryContext.NO_LIMIT);
            List<List<Object>> rows = readRows(pageSource, columns);
            assertThat(rows).containsExactlyInAnyOrder(
                    List.of(addCommit.getName(), "empty.txt", "added", 0L, 0L),
                    List.of(addCommit.getName(), "no_newline.txt", "added", 2L, 0L),
                    List.of(addCommit.getName(), "large.txt", "added", 1000L, 0L),
                    rowWithNullLines(addCommit.getName(), "image.bin", "added"),
                    List.of(changeCommit.getName(), "renamed.txt", "renamed", 0L, 0L),
                    rowWithNullLines(changeCommit.getName(), "renamed.bin", "renamed"),
                    List.of(changeCommit.getName(), "large.txt", "modified", 1L, 0L),
                    deletedRow(changeCommit.getName(), 0L, 0L));

            // MODIFY-only filter skips rename detection and still returns exact modified entries
            ConnectorPageSource modifyOnly = new DiffStatsTable().createPageSource(
                    columns,
                    git,
                    git.getRepository().getRefDatabase().getRefs(),
                    ScanFilter.builder()
                            .setIds(Optional.of(List.of(changeCommit.getName())))
                            .setChangeTypes(Optional.of(Set.of("modified")))
                            .build(),
                    emptyDynamicFilter(),
                    MemoryContext.NO_LIMIT);
            assertThat(readRows(modifyOnly, columns)).containsExactly(
                    List.of(changeCommit.getName(), "large.txt", "modified", 1L, 0L));
        }
    }

    @Test
    public void testLateBinaryMarkersLoneCrAndFileTypeTransition(@TempDir Path tempDir)
            throws Exception
    {
        try (Git git = Git.init().setDirectory(tempDir.toFile()).setInitialBranch("main").call()) {
            // NUL byte after the first 8 KB buffer
            byte[] lateNul = new byte[9000];
            Arrays.fill(lateNul, (byte) 'a');
            lateNul[8999] = 0;
            Files.write(tempDir.resolve("late_nul.bin"), lateNul);

            // lone CR at EOF
            Files.write(tempDir.resolve("eof_cr.bin"), new byte[] {'a', 'b', '\r'});

            // CR at buffer boundary followed by LF (valid CRLF text) vs followed by 'x' (binary)
            int bufSize = RawText.getBufferSize();
            byte[] boundaryCrlf = new byte[bufSize + 1];
            Arrays.fill(boundaryCrlf, (byte) 'a');
            boundaryCrlf[bufSize - 1] = '\r';
            boundaryCrlf[bufSize] = '\n';
            Files.write(tempDir.resolve("boundary_crlf.txt"), boundaryCrlf);

            byte[] boundaryLoneCr = new byte[bufSize + 1];
            Arrays.fill(boundaryLoneCr, (byte) 'a');
            boundaryLoneCr[bufSize - 1] = '\r';
            boundaryLoneCr[bufSize] = 'x';
            Files.write(tempDir.resolve("boundary_cr.bin"), boundaryLoneCr);

            // file that will turn into a symlink with the same blob content
            Files.writeString(tempDir.resolve("morph"), "target.txt");
            git.add().addFilepattern(".").call();
            RevCommit addCommit = git.commit().setMessage("add").setAuthor(ident(1)).setCommitter(ident(1)).setSign(false).call();

            Files.delete(tempDir.resolve("morph"));
            Files.createSymbolicLink(tempDir.resolve("morph"), Path.of("target.txt"));
            git.add().addFilepattern("morph").call();
            RevCommit morphCommit = git.commit().setMessage("morph").setAuthor(ident(2)).setCommitter(ident(2)).setSign(false).call();

            List<GitColumnHandle> columns = List.of(
                    new GitColumnHandle("commit_id", VARCHAR, 0),
                    new GitColumnHandle("path_name", VARCHAR, 1),
                    new GitColumnHandle("change_type", VARCHAR, 2),
                    new GitColumnHandle("added_lines", INTEGER, 3),
                    new GitColumnHandle("deleted_lines", INTEGER, 4));
            ConnectorPageSource addSource = new DiffStatsTable().createPageSource(
                    columns,
                    git,
                    git.getRepository().getRefDatabase().getRefs(),
                    ScanFilter.builder().setIds(Optional.of(List.of(addCommit.getName()))).build(),
                    emptyDynamicFilter(),
                    MemoryContext.NO_LIMIT);
            assertThat(readRows(addSource, columns)).containsExactlyInAnyOrder(
                    rowWithNullLines(addCommit.getName(), "late_nul.bin", "added"),
                    rowWithNullLines(addCommit.getName(), "eof_cr.bin", "added"),
                    rowWithNullLines(addCommit.getName(), "boundary_cr.bin", "added"),
                    List.of(addCommit.getName(), "boundary_crlf.txt", "added", 1L, 0L),
                    List.of(addCommit.getName(), "morph", "added", 1L, 0L));

            // regular file -> symlink is split into DELETE + ADD by RenameDetector, so change_type = 'modified' must return empty
            ConnectorPageSource morphModified = new DiffStatsTable().createPageSource(
                    columns,
                    git,
                    git.getRepository().getRefDatabase().getRefs(),
                    ScanFilter.builder()
                            .setIds(Optional.of(List.of(morphCommit.getName())))
                            .setChangeTypes(Optional.of(Set.of("modified")))
                            .build(),
                    emptyDynamicFilter(),
                    MemoryContext.NO_LIMIT);
            assertThat(readRows(morphModified, columns)).isEmpty();
        }
    }

    private static List<Object> rowWithNullLines(String commitId, String path, String changeType)
    {
        List<Object> row = new ArrayList<>();
        row.add(commitId);
        row.add(path);
        row.add(changeType);
        row.add(null);
        row.add(null);
        return row;
    }

    private static List<Object> deletedRow(String commitId, long added, long deleted)
    {
        List<Object> row = new ArrayList<>();
        row.add(commitId);
        row.add(null);
        row.add("deleted");
        row.add(added);
        row.add(deleted);
        return row;
    }

    private List<List<Object>> read(Optional<List<String>> commitIds)
            throws IOException
    {
        ConnectorPageSource pageSource = new GitPageSourceProvider(repositoryManager, new GitClient(config, TESTING_TYPE_MANAGER)).createPageSource(
                new GitTransactionHandle(randomUUID()),
                SESSION,
                new GitSplit(new SchemaTableName("default", "diff_stats"), commitIds, Snapshot.latest(0)),
                new GitTableHandle("default", "diff_stats", TupleDomain.all()),
                Optional.empty(),
                List.copyOf(COLUMNS),
                emptyDynamicFilter(),
                MemoryContext.NO_LIMIT);
        return readRows(pageSource, COLUMNS);
    }

    private static List<Object> row(RevCommit commit, RevCommit parent, String path, String changeType, long addedLines)
    {
        List<Object> row = new ArrayList<>();
        row.add(commit.getName());
        row.add(parent == null ? null : parent.getName());
        row.add(path);
        row.add(changeType);
        row.add(addedLines);
        return row;
    }

    private static RevCommit commit(Git git, Path workTree, String file, int time)
            throws Exception
    {
        Files.writeString(workTree.resolve(file), file + "\n");
        git.add().addFilepattern(file).call();
        return git.commit().setMessage(file).setAuthor(ident(time)).setCommitter(ident(time)).setSign(false).call();
    }

    private static PersonIdent ident(int time)
    {
        return new PersonIdent("test", "test@example.com", Instant.ofEpochSecond(1_600_000_000L + time), UTC);
    }
}
