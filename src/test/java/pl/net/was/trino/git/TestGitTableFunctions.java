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

import io.trino.Session;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.ColumnSchema;
import io.trino.spi.connector.ConnectorAccessControl;
import io.trino.spi.connector.ConnectorPageSource;
import io.trino.spi.connector.ConnectorSecurityContext;
import io.trino.spi.connector.DynamicFilter;
import io.trino.spi.connector.MemoryContext;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.function.table.Argument;
import io.trino.spi.function.table.ConnectorTableFunction;
import io.trino.spi.function.table.ScalarArgument;
import io.trino.spi.security.AccessDeniedException;
import io.trino.spi.security.ViewExpression;
import io.trino.testing.AbstractTestQueryFramework;
import io.trino.testing.DistributedQueryRunner;
import io.trino.testing.QueryRunner;
import org.eclipse.jgit.api.Git;
import org.eclipse.jgit.lib.CommitBuilder;
import org.eclipse.jgit.lib.FileMode;
import org.eclipse.jgit.lib.ObjectId;
import org.eclipse.jgit.lib.ObjectInserter;
import org.eclipse.jgit.lib.PersonIdent;
import org.eclipse.jgit.lib.RefUpdate;
import org.eclipse.jgit.lib.StoredConfig;
import org.eclipse.jgit.lib.TreeFormatter;
import org.eclipse.jgit.revwalk.RevCommit;
import org.junit.jupiter.api.Test;

import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

import static com.google.common.io.MoreFiles.deleteRecursively;
import static com.google.common.io.RecursiveDeleteOption.ALLOW_INSECURE;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.testing.TestingConnectorSession.SESSION;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.eclipse.jgit.lib.Constants.OBJ_BLOB;

public class TestGitTableFunctions
        extends AbstractTestQueryFramework
{
    private ObjectId initialCommitId;
    private ObjectId mainCommitId;
    private ObjectId featureCommitId;
    private ObjectId mergeCommitId;
    private ObjectId renameCommitId;
    private ObjectId whitespaceCommitId;
    private ObjectId orphanCommitId;
    private ObjectId trackMidCommitId;
    private ObjectId trackEndCommitId;
    private ObjectId sideMergeCommitId;

    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        GitRepositoryManager.isolateFromHostGitConfig();
        Path tempRoot = Files.createTempDirectory("trino-git-table-functions-");
        closeAfterClass(() -> deleteRecursively(tempRoot, ALLOW_INSECURE));

        Path repoDir = tempRoot.resolve("repo");
        Path emptyDir = tempRoot.resolve("empty");
        Path partialDir = tempRoot.resolve("partial");
        Path shallowDir = tempRoot.resolve("shallow");

        try (Git _ = Git.init().setDirectory(emptyDir.toFile()).setInitialBranch("main").call()) {
            // empty repo with unborn HEAD
        }

        try (Git git = Git.init().setDirectory(repoDir.toFile()).setInitialBranch("main").call()) {
            PersonIdent alice1 = new PersonIdent("Alice", "alice@example.com", Instant.parse("2024-01-01T10:00:00Z"), ZoneOffset.UTC);
            PersonIdent alice2 = new PersonIdent("Alice", "alice@example.com", Instant.parse("2024-01-02T10:00:00Z"), ZoneOffset.UTC);
            PersonIdent bob = new PersonIdent("Bob", "bob@example.com", Instant.parse("2024-01-03T10:00:00Z"), ZoneOffset.UTC);
            PersonIdent carol = new PersonIdent("Carol", "carol@example.com", Instant.parse("2024-01-04T10:00:00Z"), ZoneOffset.UTC);
            PersonIdent alice3 = new PersonIdent("Alice", "alice@example.com", Instant.parse("2024-01-05T10:00:00Z"), ZoneOffset.UTC);
            PersonIdent dave = new PersonIdent("Dave", "dave@example.com", Instant.parse("2024-01-06T10:00:00Z"), ZoneOffset.UTC);

            // Commit 1: initial files, nested docs, binary file, oversized file, gitattributes, CRLF file
            Files.writeString(repoDir.resolve(".gitattributes"), "*.md linguist-documentation=true\n");
            Files.writeString(repoDir.resolve("README.md"), "alpha line\nbeta TODO item\ngamma line\n");
            Files.createDirectories(repoDir.resolve("docs/sub"));
            Files.writeString(repoDir.resolve("docs/guide.md"), "Guide TODO one\nGuide todo two\nGuide TODO three\n");
            Files.writeString(repoDir.resolve("docs/sub/deep.txt"), "deep todo note\n");
            Files.writeString(repoDir.resolve("old.txt"), "line one\nline two\nline three\nline four\nline five\n");
            Files.write(repoDir.resolve("crlf.txt"), "first\r\nsecond\r\n".getBytes(UTF_8));
            Files.write(repoDir.resolve("bin.dat"), new byte[] {'T', 'O', 'D', 'O', 0x00, 0x01});
            Files.writeString(repoDir.resolve("oversized.txt"), "TODO " + "x".repeat(3_000) + "\n");
            Files.writeString(repoDir.resolve("redos.txt"), "a".repeat(35) + "!\n");
            git.add().addFilepattern(".").call();
            RevCommit c1 = git.commit().setAuthor(alice1).setCommitter(alice1).setMessage("Initial commit").setSign(false).call();
            initialCommitId = c1.getId();
            updateRef(git, "refs/tags/v1.0", initialCommitId);

            // Feature branch from c1
            git.checkout().setCreateBranch(true).setName("feature").call();
            Files.writeString(repoDir.resolve("feature.txt"), "feature TODO content\n");
            git.add().addFilepattern("feature.txt").call();
            featureCommitId = git.commit().setAuthor(bob).setCommitter(bob).setMessage("Add feature").setSign(false).call().getId();

            // Main branch advances from c1
            git.checkout().setName("main").call();
            Files.writeString(repoDir.resolve("main.txt"), "main content\n");
            git.add().addFilepattern("main.txt").call();
            mainCommitId = git.commit().setAuthor(alice2).setCommitter(alice2).setMessage("Add main file").setSign(false).call().getId();

            // Merge feature into main
            CommitBuilder mergeBuilder = new CommitBuilder();
            mergeBuilder.setTreeId(git.getRepository().parseCommit(mainCommitId).getTree().getId());
            mergeBuilder.setParentIds(mainCommitId, featureCommitId);
            mergeBuilder.setAuthor(alice3);
            mergeBuilder.setCommitter(alice3);
            mergeBuilder.setMessage("Merge feature into main\n");
            try (ObjectInserter inserter = git.getRepository().newObjectInserter()) {
                mergeCommitId = inserter.insert(mergeBuilder);
                inserter.flush();
            }
            updateRef(git, "refs/heads/main", mergeCommitId);
            git.checkout().setName("main").setForced(true).call();

            // Rename old.txt -> renamed.txt and modify line two (for blame rename-following + diff rename detection)
            Files.delete(repoDir.resolve("old.txt"));
            Files.writeString(repoDir.resolve("renamed.txt"), "line one\nline two edited\nline three\nline four\nline five\n");
            git.rm().addFilepattern("old.txt").call();
            git.add().addFilepattern("renamed.txt").call();
            renameCommitId = git.commit().setAuthor(carol).setCommitter(carol).setMessage("Rename and edit").setSign(false).call().getId();

            // Whitespace-only edit on line 1 of renamed.txt (for blame ignore_whitespace)
            Files.writeString(repoDir.resolve("renamed.txt"), "  line one  \nline two edited\nline three\nline four\nline five\n");
            git.add().addFilepattern("renamed.txt").call();
            whitespaceCommitId = git.commit().setAuthor(dave).setCommitter(dave).setMessage("Whitespace formatting").setSign(false).call().getId();

            // Orphan branch with unrelated history
            CommitBuilder orphanBuilder = new CommitBuilder();
            orphanBuilder.setTreeId(git.getRepository().parseCommit(initialCommitId).getTree().getId());
            orphanBuilder.setAuthor(bob);
            orphanBuilder.setCommitter(bob);
            orphanBuilder.setMessage("Orphan commit\n");
            try (ObjectInserter inserter = git.getRepository().newObjectInserter()) {
                orphanCommitId = inserter.insert(orphanBuilder);

                // Linear 3-commit branch (track_a -> track_b unrelated -> track_c) to verify path log keeps real parents
                ObjectId trackBlob1 = inserter.insert(OBJ_BLOB, "v1\n".getBytes(UTF_8));
                ObjectId otherBlob = inserter.insert(OBJ_BLOB, "other\n".getBytes(UTF_8));
                ObjectId trackBlob2 = inserter.insert(OBJ_BLOB, "v2\n".getBytes(UTF_8));
                TreeFormatter t1 = new TreeFormatter();
                t1.append("track.txt", FileMode.REGULAR_FILE, trackBlob1);
                ObjectId t1Id = inserter.insert(t1);
                CommitBuilder tc1 = new CommitBuilder();
                tc1.setTreeId(t1Id);
                tc1.setAuthor(alice1);
                tc1.setCommitter(alice1);
                tc1.setMessage("track v1\n");
                ObjectId tc1Id = inserter.insert(tc1);

                TreeFormatter t2 = new TreeFormatter();
                t2.append("other.txt", FileMode.REGULAR_FILE, otherBlob);
                t2.append("track.txt", FileMode.REGULAR_FILE, trackBlob1);
                ObjectId t2Id = inserter.insert(t2);
                CommitBuilder tc2 = new CommitBuilder();
                tc2.setTreeId(t2Id);
                tc2.setParentId(tc1Id);
                tc2.setAuthor(alice2);
                tc2.setCommitter(alice2);
                tc2.setMessage("unrelated change\n");
                trackMidCommitId = inserter.insert(tc2);

                TreeFormatter t3 = new TreeFormatter();
                t3.append("other.txt", FileMode.REGULAR_FILE, otherBlob);
                t3.append("track.txt", FileMode.REGULAR_FILE, trackBlob2);
                ObjectId t3Id = inserter.insert(t3);
                CommitBuilder tc3 = new CommitBuilder();
                tc3.setTreeId(t3Id);
                tc3.setParentId(trackMidCommitId);
                tc3.setAuthor(alice3);
                tc3.setCommitter(alice3);
                tc3.setMessage("track v2\n");
                trackEndCommitId = inserter.insert(tc3);

                // Merge whose side_file.txt matches parent 2 and differs from parent 1 (first_parent + path test)
                ObjectId sideV1 = inserter.insert(OBJ_BLOB, "p1 version\n".getBytes(UTF_8));
                ObjectId sideV2 = inserter.insert(OBJ_BLOB, "p2 version\n".getBytes(UTF_8));
                TreeFormatter baseTree = new TreeFormatter();
                baseTree.append("side_file.txt", FileMode.REGULAR_FILE, sideV1);
                ObjectId baseTreeId = inserter.insert(baseTree);
                CommitBuilder p1 = new CommitBuilder();
                p1.setTreeId(baseTreeId);
                p1.setAuthor(alice1);
                p1.setCommitter(alice1);
                p1.setMessage("p1\n");
                ObjectId p1Id = inserter.insert(p1);

                TreeFormatter p2Tree = new TreeFormatter();
                p2Tree.append("side_file.txt", FileMode.REGULAR_FILE, sideV2);
                ObjectId p2TreeId = inserter.insert(p2Tree);
                CommitBuilder p2 = new CommitBuilder();
                p2.setTreeId(p2TreeId);
                p2.setParentId(p1Id);
                p2.setAuthor(bob);
                p2.setCommitter(bob);
                p2.setMessage("p2 changes side_file\n");
                ObjectId p2Id = inserter.insert(p2);

                CommitBuilder sideMerge = new CommitBuilder();
                sideMerge.setTreeId(p2TreeId);
                sideMerge.setParentIds(p1Id, p2Id);
                sideMerge.setAuthor(alice2);
                sideMerge.setCommitter(alice2);
                sideMerge.setMessage("merge side_file from p2\n");
                sideMergeCommitId = inserter.insert(sideMerge);

                // Historical oversized blob shrunk to tiny file in latest revision (blame historical bound test)
                ObjectId bigBlob = inserter.insert(OBJ_BLOB, "line\n".repeat(700).getBytes(UTF_8));
                ObjectId tinyBlob = inserter.insert(OBJ_BLOB, "tiny\n".getBytes(UTF_8));
                TreeFormatter bigTree = new TreeFormatter();
                bigTree.append("shrunk.txt", FileMode.REGULAR_FILE, bigBlob);
                CommitBuilder bigCommit = new CommitBuilder();
                bigCommit.setTreeId(inserter.insert(bigTree));
                bigCommit.setAuthor(alice1);
                bigCommit.setCommitter(alice1);
                bigCommit.setMessage("large historical revision\n");
                ObjectId bigCommitId = inserter.insert(bigCommit);

                TreeFormatter tinyTree = new TreeFormatter();
                tinyTree.append("shrunk.txt", FileMode.REGULAR_FILE, tinyBlob);
                CommitBuilder tinyCommit = new CommitBuilder();
                tinyCommit.setTreeId(inserter.insert(tinyTree));
                tinyCommit.setParentId(bigCommitId);
                tinyCommit.setAuthor(bob);
                tinyCommit.setCommitter(bob);
                tinyCommit.setMessage("shrink file\n");
                ObjectId tinyCommitId = inserter.insert(tinyCommit);

                // Branch with >256 text files (multi-split grep) + raw non-UTF-8 path entry
                ObjectId needleBlob = inserter.insert(OBJ_BLOB, "NEEDLE match\n".getBytes(UTF_8));
                ObjectId nonUtf8Blob = inserter.insert(OBJ_BLOB, "NONUTF8_MATCH line\n".getBytes(UTF_8));
                TreeFormatter manySubTree = new TreeFormatter();
                for (int i = 0; i < 280; i++) {
                    manySubTree.append("file_%03d.txt".formatted(i), FileMode.REGULAR_FILE, needleBlob);
                }
                ObjectId manySubTreeId = inserter.insert(manySubTree);
                TreeFormatter manyRootTree = new TreeFormatter();
                manyRootTree.append(new byte[] {'b', 'a', 'd', '_', (byte) 0xFF, '.', 't', 'x', 't'}, FileMode.REGULAR_FILE, nonUtf8Blob);
                manyRootTree.append("many", FileMode.TREE, manySubTreeId);
                manyRootTree.append("\uD83D\uDE80.txt", FileMode.REGULAR_FILE, needleBlob);
                CommitBuilder manyCommit = new CommitBuilder();
                manyCommit.setTreeId(inserter.insert(manyRootTree));
                manyCommit.setAuthor(alice1);
                manyCommit.setCommitter(alice1);
                manyCommit.setMessage("many files and non-utf8 entry\n");
                ObjectId manyCommitId = inserter.insert(manyCommit);
                inserter.flush();

                updateRef(git, "refs/heads/orphan", orphanCommitId);
                updateRef(git, "refs/heads/track_branch", trackEndCommitId);
                updateRef(git, "refs/heads/side_merge", sideMergeCommitId);
                updateRef(git, "refs/heads/shrunk_branch", tinyCommitId);
                updateRef(git, "refs/heads/many_files", manyCommitId);
            }
        }

        // Shallow repository for blame shallow-clone guard
        try (Git git = Git.init().setDirectory(shallowDir.toFile()).setInitialBranch("main").call()) {
            PersonIdent ident = new PersonIdent("Alice", "alice@example.com", Instant.parse("2024-06-01T10:00:00Z"), ZoneOffset.UTC);
            Files.writeString(shallowDir.resolve("a.txt"), "shallow line\n");
            git.add().addFilepattern("a.txt").call();
            RevCommit boundary = git.commit().setAuthor(ident).setCommitter(ident).setMessage("shallow boundary").setSign(false).call();
            Files.writeString(shallowDir.resolve(".git/shallow"), boundary.getName() + "\n");
        }

        // Partial clone (blob:none) for partial-clone guard verification
        try (Git git = Git.init().setDirectory(partialDir.toFile()).setInitialBranch("main").call()) {
            PersonIdent ident = new PersonIdent("Alice", "alice@example.com", Instant.parse("2024-06-01T10:00:00Z"), ZoneOffset.UTC);
            Files.writeString(partialDir.resolve("p.txt"), "partial\n");
            git.add().addFilepattern("p.txt").call();
            git.commit().setAuthor(ident).setCommitter(ident).setMessage("partial").setSign(false).call();
            StoredConfig config = git.getRepository().getConfig();
            config.setInt("core", null, "repositoryformatversion", 1);
            config.setString("extensions", null, "partialclone", "origin");
            config.setBoolean("remote", "origin", "promisor", true);
            config.setString("remote", "origin", "partialclonefilter", "blob:none");
            config.save();
        }

        Path reposFile = tempRoot.resolve("repos.json");
        Files.writeString(reposFile,
                """
                {
                  "repositories": {
                    "local": {
                      "url": "%s",
                      "mode": "local_direct"
                    },
                    "empty_repo": {
                      "url": "%s",
                      "mode": "local_direct"
                    },
                    "partial_repo": {
                      "url": "%s",
                      "mode": "local_direct"
                    },
                    "shallow_repo": {
                      "url": "%s",
                      "mode": "local_direct"
                    }
                  }
                }
                """.formatted(repoDir.toUri(), emptyDir.toUri(), partialDir.toUri(), shallowDir.toUri()));

        Session session = testSessionBuilder()
                .setCatalog("git")
                .setSchema("local")
                .build();
        DistributedQueryRunner queryRunner = DistributedQueryRunner.builder(session)
                .setWorkerCount(0)
                .build();
        try {
            queryRunner.installPlugin(new GitPlugin());
            queryRunner.createCatalog("git", "git", Map.of(
                    "git.repositories-file", reposFile.toString(),
                    "git.allowed-schemes", "file",
                    "git.max-blob-size", "2kB",
                    "git.max-patch-bytes", "1kB",
                    "git.cache-directory", tempRoot.resolve("cache").toString()));
            return queryRunner;
        }
        catch (Throwable t) {
            queryRunner.close();
            throw t;
        }
    }

    @Test
    public void testLogTableFunction()
    {
        // range v1.0..main excludes initialCommitId and orders newest first
        assertThat(query(
                """
                SELECT commit_order, object_id
                FROM TABLE(git.system.log(schema => 'local', from_ref => 'v1.0', to_ref => 'main'))
                ORDER BY commit_order
                """))
                .matches(
                        """
                        VALUES
                            (1, VARCHAR '%s'),
                            (2, VARCHAR '%s'),
                            (3, VARCHAR '%s'),
                            (4, VARCHAR '%s'),
                            (5, VARCHAR '%s')
                        """.formatted(
                                whitespaceCommitId.getName(),
                                renameCommitId.getName(),
                                mergeCommitId.getName(),
                                featureCommitId.getName(),
                                mainCommitId.getName()));

        // first_parent skips merged side branch (featureCommitId)
        assertThat(query(
                """
                SELECT count(*)
                FROM TABLE(git.system.log(schema => 'local', from_ref => 'v1.0', to_ref => 'main', first_parent => true))
                WHERE object_id = '%s'
                """.formatted(featureCommitId.getName())))
                .matches("VALUES BIGINT '0'");

        // path filter returns only commits touching main.txt and preserves original parent metadata
        assertThat(query(
                """
                SELECT object_id
                FROM TABLE(git.system.log(schema => 'local', to_ref => 'main', path => 'main.txt'))
                """))
                .matches("VALUES VARCHAR '%s'".formatted(mainCommitId.getName()));

        // linear path-filtered log preserves original parent (does not rewrite parent across unrelated middle commit)
        assertThat(query(
                """
                SELECT object_id, parents[1], parent_count, is_merge
                FROM TABLE(git.system.log(schema => 'local', to_ref => 'track_branch', path => 'track.txt'))
                WHERE object_id = '%s'
                """.formatted(trackEndCommitId.getName())))
                .matches("VALUES (VARCHAR '%s', VARCHAR '%s', 1, false)"
                        .formatted(trackEndCommitId.getName(), trackMidCommitId.getName()));

        // first_parent + path on a merge whose file matches parent 2 emits the merge commit and omits parent 2
        assertThat(query(
                """
                SELECT object_id, parent_count, is_merge
                FROM TABLE(git.system.log(schema => 'local', to_ref => 'side_merge', first_parent => true, path => 'side_file.txt'))
                WHERE object_id = '%s'
                """.formatted(sideMergeCommitId.getName())))
                .matches("VALUES (VARCHAR '%s', 2, true)".formatted(sideMergeCommitId.getName()));
        assertThat(query(
                """
                SELECT count(*)
                FROM TABLE(git.system.log(schema => 'local', to_ref => 'side_merge', first_parent => true, path => 'side_file.txt'))
                WHERE subject = 'p2 changes side_file'
                """))
                .matches("VALUES BIGINT '0'");

        // bounded numeric range predicate on commit_order works without ClassCastException
        assertThat(query(
                """
                SELECT count(*)
                FROM TABLE(git.system.log(schema => 'local'))
                WHERE commit_order BETWEEN 1 AND 2
                """))
                .matches("VALUES BIGINT '2'");

        // max_count and downstream SQL LIMIT
        assertThat(query(
                """
                SELECT commit_order, object_id
                FROM TABLE(git.system.log(schema => 'local', max_count => 2))
                ORDER BY commit_order
                """))
                .matches(
                        """
                        VALUES
                            (1, VARCHAR '%s'),
                            (2, VARCHAR '%s')
                        """.formatted(whitespaceCommitId.getName(), renameCommitId.getName()));

        assertThat(query("SELECT count(*) FROM (SELECT * FROM TABLE(git.system.log(schema => 'local')) LIMIT 3)"))
                .matches("VALUES BIGINT '3'");

        // empty repository returns 0 rows
        assertThat(query("SELECT count(*) FROM TABLE(git.system.log(schema => 'empty_repo'))"))
                .matches("VALUES BIGINT '0'");

        // invalid arguments fail cleanly
        assertQueryFails("SELECT * FROM TABLE(git.system.log(schema => 'unknown'))", ".*Unknown repository schema.*");
        assertQueryFails("SELECT * FROM TABLE(git.system.log(schema => 'local', max_count => -1))", ".*non-negative.*");
    }

    @Test
    public void testDiffTableFunction()
    {
        // two-dot diff with rename detection enabled vs disabled
        assertThat(query(
                """
                SELECT change_type, old_path_name, path_name, patch <> ''
                FROM TABLE(git.system.diff(schema => 'local', from_ref => '%s', to_ref => '%s'))
                """.formatted(mergeCommitId.getName(), renameCommitId.getName())))
                .matches("VALUES (VARCHAR 'renamed', VARCHAR 'old.txt', VARCHAR 'renamed.txt', true)");

        assertThat(query(
                """
                SELECT change_type, old_path_name, path_name
                FROM TABLE(git.system.diff(schema => 'local', from_ref => '%s', to_ref => '%s', detect_renames => false))
                """.formatted(mergeCommitId.getName(), renameCommitId.getName())))
                .matches(
                        """
                        VALUES
                            (VARCHAR 'deleted', VARCHAR 'old.txt', CAST(NULL AS varchar)),
                            (VARCHAR 'added', CAST(NULL AS varchar), VARCHAR 'renamed.txt')
                        """);

        // include_patch => false omits patch text and hunks
        assertThat(query(
                """
                SELECT change_type, patch, is_truncated, cardinality(hunks)
                FROM TABLE(git.system.diff(schema => 'local', from_ref => '%s', to_ref => '%s', include_patch => false))
                """.formatted(mergeCommitId.getName(), renameCommitId.getName())))
                .matches("VALUES (VARCHAR 'renamed', VARCHAR '', false, BIGINT '0')");

        // three-dot diff (main...feature == merge_base(main, feature)..feature == c1..feature)
        assertThat(query(
                """
                SELECT old_commit_id, commit_id, path_name, change_type
                FROM TABLE(git.system.diff(schema => 'local', from_ref => '%s', to_ref => 'feature', three_dot => true))
                """.formatted(mainCommitId.getName())))
                .matches("VALUES (VARCHAR '%s', VARCHAR '%s', VARCHAR 'feature.txt', VARCHAR 'added')"
                        .formatted(initialCommitId.getName(), featureCommitId.getName()));

        // downstream WHERE pushdown on change_type and path_name
        assertThat(query(
                """
                SELECT path_name
                FROM TABLE(git.system.diff(schema => 'local', from_ref => 'v1.0', to_ref => 'main'))
                WHERE change_type = 'added' AND path_name = 'main.txt'
                """))
                .matches("VALUES VARCHAR 'main.txt'");

        // three-dot diff on unrelated histories fails cleanly
        assertQueryFails(
                "SELECT * FROM TABLE(git.system.diff(schema => 'local', from_ref => 'main', to_ref => 'orphan', three_dot => true))",
                ".*No merge base found.*");
        // partial clone rejects diff
        assertQueryFails(
                "SELECT * FROM TABLE(git.system.diff(schema => 'partial_repo', from_ref => 'HEAD', to_ref => 'HEAD'))",
                ".*partial clone.*");
    }

    @Test
    public void testBlameTableFunction()
    {
        // follow_renames => true attributes unmodified lines 3..5 back to initialCommitId and old.txt,
        // line 2 to renameCommitId (Carol), line 1 to whitespaceCommitId (Dave)
        assertThat(query(
                """
                SELECT line_number, commit_id, original_path, original_line_number, author_name, line_content
                FROM TABLE(git.system.blame(schema => 'local', path => 'renamed.txt', ref => 'main'))
                WHERE line_number <= 3
                ORDER BY line_number
                """))
                .matches(
                        """
                        VALUES
                            (1, VARCHAR '%s', VARCHAR 'renamed.txt', 1, VARCHAR 'Dave', VARCHAR '  line one  '),
                            (2, VARCHAR '%s', VARCHAR 'renamed.txt', 2, VARCHAR 'Carol', VARCHAR 'line two edited'),
                            (3, VARCHAR '%s', VARCHAR 'old.txt', 3, VARCHAR 'Alice', VARCHAR 'line three')
                        """.formatted(
                                whitespaceCommitId.getName(),
                                renameCommitId.getName(),
                                initialCommitId.getName()));

        // ignore_whitespace => true attributes line 1 back to Alice / old.txt
        assertThat(query(
                """
                SELECT line_number, commit_id, original_path, author_name
                FROM TABLE(git.system.blame(schema => 'local', path => 'renamed.txt', ref => 'main', ignore_whitespace => true))
                WHERE line_number = 1
                """))
                .matches("VALUES (1, VARCHAR '%s', VARCHAR 'old.txt', VARCHAR 'Alice')".formatted(initialCommitId.getName()));

        // follow_renames => false stops at renameCommitId for line 3
        assertThat(query(
                """
                SELECT commit_id, original_path
                FROM TABLE(git.system.blame(schema => 'local', path => 'renamed.txt', ref => 'main', follow_renames => false))
                WHERE line_number = 3
                """))
                .matches("VALUES (VARCHAR '%s', VARCHAR 'renamed.txt')".formatted(renameCommitId.getName()));

        // missing path returns 0 rows; binary, oversized (current & historical), partial, and shallow files rejected cleanly
        assertThat(query("SELECT count(*) FROM TABLE(git.system.blame(schema => 'local', path => 'missing.txt'))"))
                .matches("VALUES BIGINT '0'");
        assertThat(query(
                """
                SELECT line_number, line_content, length(line_content), strpos(line_content, chr(13))
                FROM TABLE(git.system.blame(schema => 'local', path => 'crlf.txt', ref => 'v1.0'))
                WHERE line_number BETWEEN 1 AND 2
                ORDER BY line_number
                """))
                .matches(
                        """
                        VALUES
                            (1, VARCHAR 'first', BIGINT '5', BIGINT '0'),
                            (2, VARCHAR 'second', BIGINT '6', BIGINT '0')
                        """);
        assertQueryFails("SELECT * FROM TABLE(git.system.blame(schema => 'local', path => 'bin.dat'))", ".*binary file.*");
        assertQueryFails("SELECT * FROM TABLE(git.system.blame(schema => 'local', path => 'oversized.txt'))", ".*exceeds git.max-blob-size.*");
        assertQueryFails("SELECT * FROM TABLE(git.system.blame(schema => 'local', path => 'shrunk.txt', ref => 'shrunk_branch'))", ".*exceeds git.max-blob-size.*");
        assertQueryFails("SELECT * FROM TABLE(git.system.blame(schema => 'partial_repo', path => 'p.txt'))", ".*partial clone.*");
        assertQueryFails("SELECT * FROM TABLE(git.system.blame(schema => 'shallow_repo', path => 'a.txt'))", ".*shallow clone.*");
    }

    @Test
    public void testTreeTableFunction()
    {
        // "RECURSIVE" => false at root returns only depth-0 entries (includes 'docs' directory, excludes 'docs/guide.md')
        assertThat(query(
                """
                SELECT path, file_mode, size IS NULL, is_binary IS NULL, depth
                FROM TABLE(git.system.tree(schema => 'local', ref => 'v1.0', "RECURSIVE" => false))
                WHERE path IN ('README.md', 'docs', 'docs/guide.md', 'bin.dat')
                """))
                .matches(
                        """
                        VALUES
                            (VARCHAR 'README.md', VARCHAR 'file', false, false, 0),
                            (VARCHAR 'bin.dat', VARCHAR 'file', false, false, 0),
                            (VARCHAR 'docs', VARCHAR 'directory', true, true, 0)
                        """);

        // path_prefix => 'docs', recursive => false (positional) lists direct children of docs/ only (guide.md and sub, NOT sub/deep.txt)
        assertThat(query(
                """
                SELECT path, file_mode, element_at(attributes, 'linguist-documentation'), depth
                FROM TABLE(git.system.tree('local', 'v1.0', 'docs/', false))
                """))
                .matches(
                        """
                        VALUES
                            (VARCHAR 'docs/guide.md', VARCHAR 'file', VARCHAR 'true', 1),
                            (VARCHAR 'docs/sub', VARCHAR 'directory', CAST(NULL AS varchar), 1)
                        """);

        // "RECURSIVE" => true under docs includes docs/sub/deep.txt
        assertThat(query(
                """
                SELECT path, depth
                FROM TABLE(git.system.tree(schema => 'local', ref => 'v1.0', path_prefix => 'docs', "RECURSIVE" => true))
                WHERE path = 'docs/sub/deep.txt'
                """))
                .matches("VALUES (VARCHAR 'docs/sub/deep.txt', 2)");

        // bounded numeric range predicate on depth (exercises integer range pushdown without ClassCastException)
        assertThat(query(
                """
                SELECT path, depth
                FROM TABLE(git.system.tree(schema => 'local', ref => 'v1.0'))
                WHERE depth BETWEEN 1 AND 2
                ORDER BY path
                """))
                .matches(
                        """
                        VALUES
                            (VARCHAR 'docs/guide.md', 1),
                            (VARCHAR 'docs/sub', 1),
                            (VARCHAR 'docs/sub/deep.txt', 2)
                        """);

        // blob:none partial clone allows path-only tree queries, rejects blob/attribute projections
        assertThat(query("SELECT path, file_mode FROM TABLE(git.system.tree(schema => 'partial_repo'))"))
                .matches("VALUES (VARCHAR 'p.txt', VARCHAR 'file')");
        assertQueryFails("SELECT path, size FROM TABLE(git.system.tree(schema => 'partial_repo'))", ".*partial clone.*");

        // empty repo returns 0 rows
        assertThat(query("SELECT count(*) FROM TABLE(git.system.tree(schema => 'empty_repo'))"))
                .matches("VALUES BIGINT '0'");
    }

    @Test
    public void testGrepTableFunction()
    {
        // case-sensitive regex skips bin.dat (binary) and oversized.txt (>2kB)
        assertThat(query(
                """
                SELECT path, line_number, matched_text
                FROM TABLE(git.system.grep(schema => 'local', pattern => 'TODO', ref => 'v1.0'))
                """))
                .matches(
                        """
                        VALUES
                            (VARCHAR 'README.md', 2, VARCHAR 'TODO'),
                            (VARCHAR 'docs/guide.md', 1, VARCHAR 'TODO'),
                            (VARCHAR 'docs/guide.md', 3, VARCHAR 'TODO')
                        """);

        // ignore_case => true and path_glob => 'docs/**/*'
        assertThat(query(
                """
                SELECT path, line_number, matched_text
                FROM TABLE(git.system.grep(schema => 'local', pattern => 'todo', ref => 'v1.0', path_glob => 'docs/**/*', ignore_case => true))
                """))
                .matches(
                        """
                        VALUES
                            (VARCHAR 'docs/guide.md', 1, VARCHAR 'TODO'),
                            (VARCHAR 'docs/guide.md', 2, VARCHAR 'todo'),
                            (VARCHAR 'docs/guide.md', 3, VARCHAR 'TODO'),
                            (VARCHAR 'docs/sub/deep.txt', 1, VARCHAR 'todo')
                        """);

        // max_matches_per_file => 1 caps docs/guide.md to first match
        assertThat(query(
                """
                SELECT path, line_number
                FROM TABLE(git.system.grep(schema => 'local', pattern => 'TODO', ref => 'v1.0', path_glob => 'docs/*.md', max_matches_per_file => 1))
                """))
                .matches("VALUES (VARCHAR 'docs/guide.md', 1)");

        // downstream WHERE path pushdown and LIMIT
        assertThat(query(
                """
                SELECT path, line_number
                FROM TABLE(git.system.grep(schema => 'local', pattern => 'TODO', ref => 'v1.0'))
                WHERE path = 'README.md'
                """))
                .matches("VALUES (VARCHAR 'README.md', 2)");
        assertThat(query("SELECT count(*) FROM (SELECT * FROM TABLE(git.system.grep(schema => 'local', pattern => 'TODO', ref => 'v1.0')) LIMIT 2)"))
                .matches("VALUES BIGINT '2'");

        // multi-split grep (>256 files): exact coverage, no duplicates, and global LIMIT
        assertThat(query(
                """
                SELECT count(*), count(DISTINCT path)
                FROM TABLE(git.system.grep(schema => 'local', pattern => 'NEEDLE', ref => 'many_files', path_glob => 'many/*.txt'))
                """))
                .matches("VALUES (BIGINT '280', BIGINT '280')");
        assertThat(query(
                """
                SELECT count(*)
                FROM (SELECT * FROM TABLE(git.system.grep(schema => 'local', pattern => 'NEEDLE', ref => 'many_files', path_glob => 'many/*.txt')) LIMIT 5)
                """))
                .matches("VALUES BIGINT '5'");

        // supplementary Unicode code-point glob matching ('?' and '[...]' match single supplementary code point)
        assertThat(query(
                """
                SELECT path, matched_text
                FROM TABLE(git.system.grep(schema => 'local', pattern => 'NEEDLE', ref => 'many_files', path_glob => '?.txt'))
                """))
                .matches("VALUES (VARCHAR '\uD83D\uDE80.txt', VARCHAR 'NEEDLE')");
        assertThat(query(
                """
                SELECT path
                FROM TABLE(git.system.grep(schema => 'local', pattern => 'NEEDLE', ref => 'many_files', path_glob => '[\uD83D\uDE80].txt'))
                """))
                .matches("VALUES VARCHAR '\uD83D\uDE80.txt'");

        // non-UTF-8 raw Git path entry is matched via split object ID without TreeWalk.forPath loss
        assertThat(query(
                """
                SELECT line_number, matched_text
                FROM TABLE(git.system.grep(schema => 'local', pattern => 'NONUTF8_MATCH', ref => 'many_files'))
                """))
                .matches("VALUES (1, VARCHAR 'NONUTF8_MATCH')");

        // pathological glob executes in linear time without backtracking
        assertThat(query(
                """
                SELECT path, line_number
                FROM TABLE(git.system.grep(schema => 'local', pattern => 'TODO', ref => 'v1.0', path_glob => '**/**/**/**/**/**/README.md'))
                """))
                .matches("VALUES (VARCHAR 'README.md', 2)");

        // catastrophic backtracking (ReDoS) pattern fails cleanly within bounded character probes
        assertQueryFails(
                "SELECT * FROM TABLE(git.system.grep(schema => 'local', pattern => '^(a+)+\\1$', ref => 'v1.0', path_glob => 'redos.txt'))",
                ".*character-probe limit.*");

        // invalid regex and partial clone fail cleanly
        assertQueryFails("SELECT * FROM TABLE(git.system.grep(schema => 'local', pattern => '[unclosed'))", ".*Invalid regular expression.*");
        assertQueryFails("SELECT * FROM TABLE(git.system.grep(schema => 'partial_repo', pattern => 'partial'))", ".*partial clone.*");
    }

    @Test
    public void testBlamePreComputationMemoryReservation()
            throws Exception
    {
        Path tempDir = Files.createTempDirectory("trino-git-blame-mem-");
        try (Git git = Git.init().setDirectory(tempDir.toFile()).setInitialBranch("main").call()) {
            PersonIdent ident = new PersonIdent("Alice", "alice@example.com", Instant.parse("2024-01-01T00:00:00Z"), ZoneOffset.UTC);
            Files.writeString(tempDir.resolve("lines.txt"), "\n".repeat(1_000));
            Files.writeString(tempDir.resolve("too_many_lines.txt"), "\n".repeat(300_000));
            git.add().addFilepattern(".").call();
            RevCommit commit = git.commit().setAuthor(ident).setCommitter(ident).setMessage("newline-dense files").setSign(false).call();

            GitTableFunctionSpec spec = GitTableFunctionSpec.builder(GitTableFunctionSpec.Kind.BLAME)
                    .setPath(Optional.of("lines.txt"))
                    .setToRef(Optional.of("HEAD"))
                    .build();
            BlameTableFunctionReader reader = new BlameTableFunctionReader(spec, 1024 * 1024);
            List<Long> reservations = new ArrayList<>();
            MemoryContext trackingContext = reservations::add;
            try (ConnectorPageSource pageSource = reader.createPageSource(
                    List.of(new GitColumnHandle("line_number", INTEGER, 0)),
                    git,
                    List.of(),
                    ScanFilter.builder().setIds(Optional.of(List.of(commit.getName()))).build(),
                    DynamicFilter.EMPTY,
                    trackingContext)) {
                assertThat(pageSource.isFinished()).isFalse();
            }
            // The very first positive reservation must occur upfront (line metadata + blob size) before historical blob loads
            // and before GitPageSource reserves the final iterator size.
            List<Long> positiveReservations = reservations.stream().filter(bytes -> bytes > 0).toList();
            long expectedInitialReservation = 1_000L * 128L + 1_000L;
            assertThat(positiveReservations).hasSizeGreaterThanOrEqualTo(3);
            assertThat(positiveReservations.getFirst()).isEqualTo(expectedInitialReservation);
            assertThat(positiveReservations.get(1)).isGreaterThan(expectedInitialReservation);

            // A 300 KiB newline-dense file (under maxBlobBytes = 1 MiB) whose 300,000-line metadata (~38.4 MiB)
            // exceeds the 32 MiB cumulative budget must be rejected before BlameGenerator allocates BlameResult.
            GitTableFunctionSpec hugeLinesSpec = GitTableFunctionSpec.builder(GitTableFunctionSpec.Kind.BLAME)
                    .setPath(Optional.of("too_many_lines.txt"))
                    .setToRef(Optional.of("HEAD"))
                    .build();
            BlameTableFunctionReader hugeLinesReader = new BlameTableFunctionReader(hugeLinesSpec, 1024 * 1024);
            assertThatThrownBy(() -> hugeLinesReader.createPageSource(
                    List.of(new GitColumnHandle("line_number", INTEGER, 0)),
                    git,
                    List.of(),
                    ScanFilter.builder().setIds(Optional.of(List.of(commit.getName()))).build(),
                    DynamicFilter.EMPTY,
                    MemoryContext.NO_LIMIT))
                    .isInstanceOf(TrinoException.class)
                    .hasMessageContaining("exceeds blame memory budget");
        }
        finally {
            deleteRecursively(tempDir, ALLOW_INSECURE);
        }
    }

    @Test
    public void testTableFunctionAccessControl()
    {
        RepositorySpec localSpec = RepositorySpec.builder("local", URI.create("file:///tmp/local")).build();
        Set<ConnectorTableFunction> functions = GitTableFunctions.createTableFunctions(
                schema -> "local".equals(schema) ? Optional.of(localSpec) : Optional.empty(),
                TESTING_TYPE_MANAGER);
        GitTransactionHandle tx = new GitTransactionHandle(UUID.randomUUID());
        Map<String, Map<String, Argument>> sampleArgs = Map.of(
                "log", Map.of("SCHEMA", new ScalarArgument(VARCHAR, utf8Slice("local")), "TO_REF", new ScalarArgument(VARCHAR, utf8Slice("HEAD"))),
                "diff", Map.of(
                        "SCHEMA", new ScalarArgument(VARCHAR, utf8Slice("local")),
                        "FROM_REF", new ScalarArgument(VARCHAR, utf8Slice("HEAD~1")),
                        "TO_REF", new ScalarArgument(VARCHAR, utf8Slice("HEAD"))),
                "blame", Map.of(
                        "SCHEMA", new ScalarArgument(VARCHAR, utf8Slice("local")),
                        "PATH", new ScalarArgument(VARCHAR, utf8Slice("README.md")),
                        "REF", new ScalarArgument(VARCHAR, utf8Slice("HEAD"))),
                "tree", Map.of("SCHEMA", new ScalarArgument(VARCHAR, utf8Slice("local")), "REF", new ScalarArgument(VARCHAR, utf8Slice("HEAD"))),
                "grep", Map.of(
                        "SCHEMA", new ScalarArgument(VARCHAR, utf8Slice("local")),
                        "PATTERN", new ScalarArgument(VARCHAR, utf8Slice("TODO")),
                        "REF", new ScalarArgument(VARCHAR, utf8Slice("HEAD"))));

        ViewExpression policy = ViewExpression.builder().expression("true").build();
        for (ConnectorTableFunction function : functions) {
            List<SchemaTableName> checkedTables = new ArrayList<>();
            ConnectorAccessControl denyingSelect = new ConnectorAccessControl()
            {
                @Override
                public void checkCanSelectFromColumns(ConnectorSecurityContext context, SchemaTableName tableName, Optional<String> branch, Set<String> columnNames)
                {
                    checkedTables.add(tableName);
                    throw new AccessDeniedException("Denied " + tableName);
                }
            };
            assertThatThrownBy(() -> function.analyze(SESSION, tx, sampleArgs.get(function.getName()), denyingSelect))
                    .isInstanceOf(AccessDeniedException.class);
            assertThat(checkedTables).isNotEmpty();
            assertThat(checkedTables).allSatisfy(table -> assertThat(table.getSchemaName()).isEqualTo("local"));

            ConnectorAccessControl rowFiltered = new ConnectorAccessControl()
            {
                @Override
                public void checkCanSelectFromColumns(ConnectorSecurityContext context, SchemaTableName tableName, Optional<String> branch, Set<String> columnNames) {}

                @Override
                public List<ViewExpression> getRowFilters(ConnectorSecurityContext context, SchemaTableName tableName)
                {
                    return List.of(policy);
                }
            };
            assertThatThrownBy(() -> function.analyze(SESSION, tx, sampleArgs.get(function.getName()), rowFiltered))
                    .isInstanceOf(TrinoException.class)
                    .hasMessageContaining("Row filtering is not supported");

            ConnectorAccessControl columnMasked = new ConnectorAccessControl()
            {
                @Override
                public void checkCanSelectFromColumns(ConnectorSecurityContext context, SchemaTableName tableName, Optional<String> branch, Set<String> columnNames) {}

                @Override
                public Map<ColumnSchema, ViewExpression> getColumnMasks(ConnectorSecurityContext context, SchemaTableName tableName, List<ColumnSchema> columns)
                {
                    return Map.of(columns.getFirst(), policy);
                }
            };
            assertThatThrownBy(() -> function.analyze(SESSION, tx, sampleArgs.get(function.getName()), columnMasked))
                    .isInstanceOf(TrinoException.class)
                    .hasMessageContaining("Column masking is not supported");
        }
    }

    private static void updateRef(Git git, String name, ObjectId target)
            throws Exception
    {
        RefUpdate update = git.getRepository().updateRef(name);
        update.setNewObjectId(target);
        update.setForceUpdate(true);
        assertThat(update.update()).isIn(RefUpdate.Result.NEW, RefUpdate.Result.FORCED, RefUpdate.Result.FAST_FORWARD);
    }
}
