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
import io.trino.spi.Plugin;
import io.trino.spi.connector.Connector;
import io.trino.spi.connector.ConnectorContext;
import io.trino.spi.connector.ConnectorFactory;
import io.trino.testing.AbstractTestQueryFramework;
import io.trino.testing.DistributedQueryRunner;
import io.trino.testing.QueryRunner;
import org.eclipse.jgit.lib.CommitBuilder;
import org.eclipse.jgit.lib.FileMode;
import org.eclipse.jgit.lib.ObjectId;
import org.eclipse.jgit.lib.ObjectInserter;
import org.eclipse.jgit.lib.PersonIdent;
import org.eclipse.jgit.lib.Ref;
import org.eclipse.jgit.lib.RefUpdate;
import org.eclipse.jgit.lib.Repository;
import org.eclipse.jgit.lib.TreeFormatter;
import org.eclipse.jgit.revwalk.RevCommit;
import org.eclipse.jgit.revwalk.RevWalk;
import org.eclipse.jgit.storage.file.FileRepositoryBuilder;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static com.google.common.io.MoreFiles.deleteRecursively;
import static com.google.common.io.RecursiveDeleteOption.ALLOW_INSECURE;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.eclipse.jgit.lib.Constants.OBJ_BLOB;
import static org.eclipse.jgit.lib.Constants.OBJ_COMMIT;

public class TestGitDml
        extends AbstractTestQueryFramework
{
    private static final String ISOLATED_CONNECTOR = "git_dml_isolated";

    private Path tempRoot;
    private Path bareOrigin;
    private Path localDirectRepo;
    private ObjectId initialCommitId;
    private ObjectId initialTreeId;

    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        tempRoot = Files.createTempDirectory("trino-git-dml-");
        closeAfterClass(() -> deleteRecursively(tempRoot, ALLOW_INSECURE));

        bareOrigin = createBareRepo(tempRoot.resolve("origin.git"));
        localDirectRepo = createBareRepo(tempRoot.resolve("local-direct.git"));
        initialCommitId = readRefOid(bareOrigin, "refs/heads/main");
        initialTreeId = readTreeOid(bareOrigin, initialCommitId);

        Session session = testSessionBuilder()
                .setCatalog("git")
                .setSchema("default")
                .build();
        DistributedQueryRunner queryRunner = DistributedQueryRunner.builder(session)
                .setWorkerCount(2)
                .addCoordinatorProperty("node-scheduler.include-coordinator", "false")
                .addCoordinatorProperty("node-scheduler.cache-preferred-hosts-count", "1")
                .build();
        try {
            queryRunner.installPlugin(new PerNodeCacheGitPlugin(tempRoot.resolve("node-caches")));
            queryRunner.createCatalog("git", ISOLATED_CONNECTOR, Map.of(
                    "git.url", bareOrigin.toUri().toString(),
                    "git.allowed-schemes", "file",
                    "git.allow-writes", "true",
                    "git.writable", "true",
                    "git.allow-force-push", "true",
                    "git.fetch-refspecs", "+refs/heads/*:refs/heads/*,+refs/tags/*:refs/tags/*,+refs/notes/*:refs/notes/*"));
            queryRunner.createCatalog("git_ro", ISOLATED_CONNECTOR, Map.of(
                    "git.url", bareOrigin.toUri().toString(),
                    "git.allowed-schemes", "file"));
            queryRunner.createCatalog("git_local", ISOLATED_CONNECTOR, Map.of(
                    "git.url", localDirectRepo.toUri().toString(),
                    "git.allowed-schemes", "file",
                    "git.clone-mode", "local_direct",
                    "git.allow-writes", "true",
                    "git.writable", "true"));
            return queryRunner;
        }
        catch (Throwable t) {
            queryRunner.close();
            throw t;
        }
    }

    @Test
    public void testWriteDisabledAndReadOnlyTableGuards()
    {
        assertQueryFails(
                "INSERT INTO git_ro.default.branches (name, object_id) VALUES ('ro-test', '" + initialCommitId.getName() + "')",
                ".*Write operations are disabled.*");
        assertQueryFails(
                "DELETE FROM git_ro.default.branches WHERE name = 'refs/heads/main'",
                ".*Write operations are disabled.*");
        assertQueryFails(
                "INSERT INTO git.default.trees (commit_id, path_name) VALUES ('" + initialCommitId.getName() + "', 'x')",
                ".*does not support INSERT.*");
        assertQueryFails(
                "DELETE FROM git.default.objects WHERE object_id = '" + initialCommitId.getName() + "'",
                ".*only supports INSERT.*");
        assertQueryFails(
                "UPDATE git.default.commits SET message = 'x' WHERE object_id = '" + initialCommitId.getName() + "'",
                ".*only supports INSERT.*");
        assertQueryFails(
                "UPDATE git.default.branches SET is_merged = true WHERE short_name = 'main'",
                ".*cannot be updated.*");
        assertQueryFails(
                "UPDATE git.default.files SET object_id = '" + initialCommitId.getName() + "' WHERE path = 'README.md'",
                ".*cannot be updated.*");
    }

    @Test
    public void testBranchesDmlAndProtectedGuards()
            throws Exception
    {
        String c0 = initialCommitId.getName();

        assertUpdate("INSERT INTO git.default.branches (name, object_id) VALUES ('dml-b1', '" + c0 + "'), ('refs/heads/dml-b2', '" + c0 + "')", 2);
        assertThat(readRefOid(bareOrigin, "refs/heads/dml-b1")).isEqualTo(initialCommitId);
        assertThat(readRefOid(bareOrigin, "refs/heads/dml-b2")).isEqualTo(initialCommitId);
        // independent worker immediately sees pushed branches
        assertThat(query("SELECT short_name, object_id FROM git.default.branches WHERE short_name IN ('dml-b1', 'dml-b2') ORDER BY short_name"))
                .matches("VALUES (VARCHAR 'dml-b1', VARCHAR '" + c0 + "'), (VARCHAR 'dml-b2', VARCHAR '" + c0 + "')");

        // duplicate insert fails
        assertQueryFails("INSERT INTO git.default.branches (name, object_id) VALUES ('dml-b1', '" + c0 + "')", ".*changed concurrently.*");

        // UPDATE branches with zero OID is rejected (cannot delete via UPDATE)
        assertQueryFails(
                "UPDATE git.default.branches SET object_id = '0000000000000000000000000000000000000000' WHERE short_name = 'dml-b2'",
                ".*must not be zero.*");
        assertThat(readRefOid(bareOrigin, "refs/heads/dml-b2")).isEqualTo(initialCommitId);

        // create a commit on dml-b1 so we can test fast-forward and non-fast-forward UPDATE on dml-b2
        Session branchSession = Session.builder(getSession())
                .setCatalogSessionProperty("git", "branch", "dml-b1")
                .setCatalogSessionProperty("git", "commit_message", "Advance dml-b1")
                .build();
        assertUpdate(branchSession, "INSERT INTO git.default.files (path, text) VALUES ('b1.txt', 'v1')", 1);
        String c1 = readRefOid(bareOrigin, "refs/heads/dml-b1").getName();

        // fast-forward update succeeds
        assertUpdate("UPDATE git.default.branches SET object_id = '" + c1 + "' WHERE short_name = 'dml-b2'", 1);
        assertThat(readRefOid(bareOrigin, "refs/heads/dml-b2").getName()).isEqualTo(c1);

        // non-fast-forward rewind rejected without allow_force_update
        assertQueryFails("UPDATE git.default.branches SET object_id = '" + c0 + "' WHERE short_name = 'dml-b2'", ".*allow_force_update.*");

        // non-fast-forward rewind allowed with allow_force_update=true
        Session forceSession = Session.builder(getSession())
                .setCatalogSessionProperty("git", "allow_force_update", "true")
                .build();
        assertUpdate(forceSession, "UPDATE git.default.branches SET object_id = '" + c0 + "' WHERE short_name = 'dml-b2'", 1);
        assertThat(readRefOid(bareOrigin, "refs/heads/dml-b2").getName()).isEqualTo(c0);

        // protected branch delete rejected
        assertQueryFails("DELETE FROM git.default.branches WHERE short_name = 'main'", ".*protected branch.*");

        // MERGE into branches: update dml-b2 and insert dml-b3 atomically
        assertUpdate(
                "MERGE INTO git.default.branches AS t " +
                        "USING (VALUES ('refs/heads/dml-b2', '" + c1 + "'), ('refs/heads/dml-b3', '" + c1 + "')) AS s(name, object_id) " +
                        "ON t.name = s.name " +
                        "WHEN MATCHED THEN UPDATE SET object_id = s.object_id " +
                        "WHEN NOT MATCHED THEN INSERT (name, object_id) VALUES (s.name, s.object_id)",
                2);
        assertThat(readRefOid(bareOrigin, "refs/heads/dml-b2").getName()).isEqualTo(c1);
        assertThat(readRefOid(bareOrigin, "refs/heads/dml-b3").getName()).isEqualTo(c1);

        // atomic delete of multiple branches
        assertUpdate("DELETE FROM git.default.branches WHERE short_name IN ('dml-b1', 'dml-b2', 'dml-b3')", 3);
        assertThat(query("SELECT count(*) FROM git.default.branches WHERE short_name LIKE 'dml-b%'")).matches("VALUES BIGINT '0'");
    }

    @Test
    public void testTagsDml()
            throws Exception
    {
        String c0 = initialCommitId.getName();
        assertUpdate(
                "INSERT INTO git.default.tags (name, object_id, message, tagger_name, tagger_email) VALUES " +
                        "('dml-light', '" + c0 + "', NULL, NULL, NULL), " +
                        "('dml-ann', '" + c0 + "', 'Initial release', 'Release Bot', 'bot@example.com')",
                2);

        assertThat(query("SELECT name, commit_id, is_annotated, message, tagger_name FROM git.default.tags WHERE name LIKE 'refs/tags/dml-%' ORDER BY name"))
                .matches("VALUES " +
                        "(VARCHAR 'refs/tags/dml-ann', VARCHAR '" + c0 + "', true, VARCHAR 'Initial release', VARCHAR 'Release Bot'), " +
                        "(VARCHAR 'refs/tags/dml-light', VARCHAR '" + c0 + "', false, CAST(NULL AS VARCHAR), CAST(NULL AS VARCHAR))");

        // UPDATE rejected unless allow_force_update=true
        assertQueryFails("UPDATE git.default.tags SET message = 'Edited' WHERE name = 'refs/tags/dml-ann'", ".*allow_force_update.*");

        Session forceSession = Session.builder(getSession())
                .setCatalogSessionProperty("git", "allow_force_update", "true")
                .build();
        assertUpdate(forceSession, "UPDATE git.default.tags SET message = 'Edited release' WHERE name = 'refs/tags/dml-ann'", 1);
        assertThat(query("SELECT commit_id, message FROM git.default.tags WHERE name = 'refs/tags/dml-ann'"))
                .matches("VALUES (VARCHAR '" + c0 + "', VARCHAR 'Edited release')");

        // updating an annotated tag with SET object_id = object_id preserves underlying commit instead of nesting tag objects
        assertUpdate(forceSession, "UPDATE git.default.tags SET object_id = object_id, message = 'Edited again' WHERE name = 'refs/tags/dml-ann'", 1);
        assertThat(query("SELECT commit_id, target_type, message FROM git.default.tags WHERE name = 'refs/tags/dml-ann'"))
                .matches("VALUES (VARCHAR '" + c0 + "', VARCHAR 'commit', VARCHAR 'Edited again')");

        assertUpdate("DELETE FROM git.default.tags WHERE name LIKE 'refs/tags/dml-%'", 2);
        assertThat(query("SELECT count(*) FROM git.default.tags WHERE name LIKE 'refs/tags/dml-%'")).matches("VALUES BIGINT '0'");
    }

    @Test
    public void testNotesDml()
    {
        String c0 = initialCommitId.getName();
        // notes respect git.allow-auto-commit-message=false
        assertQueryFails(
                "INSERT INTO git.default.notes (target_object_id, contents) VALUES ('" + c0 + "', 'no msg')",
                ".*Commit message is required.*");

        Session notesSession = Session.builder(getSession())
                .setCatalogSessionProperty("git", "commit_message", "Update notes")
                .build();

        // default note_ref is refs/notes/commits
        assertUpdate(notesSession, "INSERT INTO git.default.notes (target_object_id, contents) VALUES ('" + c0 + "', 'first note')", 1);
        assertUpdate(notesSession, "INSERT INTO git.default.notes (note_ref, target_object_id, contents) VALUES ('review', '" + c0 + "', 'approved')", 1);

        assertThat(query("SELECT note_ref, target_object_id, contents FROM git.default.notes ORDER BY note_ref"))
                .matches("VALUES " +
                        "(VARCHAR 'refs/notes/commits', VARCHAR '" + c0 + "', VARCHAR 'first note'), " +
                        "(VARCHAR 'refs/notes/review', VARCHAR '" + c0 + "', VARCHAR 'approved')");

        assertUpdate(notesSession, "UPDATE git.default.notes SET contents = 'revised note' WHERE note_ref = 'refs/notes/commits' AND target_object_id = '" + c0 + "'", 1);
        assertThat(query("SELECT contents FROM git.default.notes WHERE note_ref = 'refs/notes/commits'"))
                .matches("VALUES VARCHAR 'revised note'");

        assertUpdate(
                notesSession,
                "MERGE INTO git.default.notes AS t " +
                        "USING (VALUES ('refs/notes/review', '" + c0 + "', 'approved+1')) AS s(note_ref, target_object_id, contents) " +
                        "ON t.note_ref = s.note_ref AND t.target_object_id = s.target_object_id " +
                        "WHEN MATCHED THEN UPDATE SET contents = s.contents " +
                        "WHEN NOT MATCHED THEN INSERT (note_ref, target_object_id, contents) VALUES (s.note_ref, s.target_object_id, s.contents)",
                1);
        assertThat(query("SELECT contents FROM git.default.notes WHERE note_ref = 'refs/notes/review'"))
                .matches("VALUES VARCHAR 'approved+1'");

        assertUpdate(notesSession, "DELETE FROM git.default.notes WHERE target_object_id = '" + c0 + "'", 2);
        assertThat(query("SELECT count(*) FROM git.default.notes")).matches("VALUES BIGINT '0'");
    }

    @Test
    public void testFilesAtomicInsertUpdateDeleteMerge()
            throws Exception
    {
        // create new branch on first INSERT with create_branch_if_missing=true
        Session createSession = Session.builder(getSession())
                .setCatalogSessionProperty("git", "branch", "refs/heads/bot/bump-versions")
                .setCatalogSessionProperty("git", "commit_message", "Seed pom files")
                .setCatalogSessionProperty("git", "create_branch_if_missing", "true")
                .build();
        assertUpdate(
                createSession,
                "INSERT INTO git.default.files (path, mode, text) VALUES " +
                        "('svc-a/pom.xml', '100644', '<version>1.0</version>'), " +
                        "('svc-b/pom.xml', '100755', '<version>1.0</version>'), " +
                        "('tmp/junk.txt', '100644', 'remove me')",
                3);
        ObjectId commitAfterInsert = readRefOid(bareOrigin, "refs/heads/bot/bump-versions");
        assertThat(readCommitParentCount(bareOrigin, commitAfterInsert)).isEqualTo(0);

        // duplicate INSERT on existing path fails
        assertQueryFails(
                createSession,
                "INSERT INTO git.default.files (path, text) VALUES ('svc-a/pom.xml', 'dup')",
                ".*Path already exists.*");

        // missing commit_message fails fast
        Session noMsgSession = Session.builder(getSession())
                .setCatalogSessionProperty("git", "branch", "refs/heads/bot/bump-versions")
                .build();
        assertQueryFails(
                noMsgSession,
                "UPDATE git.default.files SET text = 'x' WHERE path = 'svc-a/pom.xml'",
                ".*Commit message is required.*");

        // UPDATE multiple files in one atomic commit, preserving executable mode on svc-b/pom.xml
        Session bumpSession = Session.builder(getSession())
                .setCatalogSessionProperty("git", "branch", "refs/heads/bot/bump-versions")
                .setCatalogSessionProperty("git", "commit_message", "Bump dependency versions")
                .build();
        assertUpdate(
                bumpSession,
                "UPDATE git.default.files SET text = replace(text, '<version>1.0</version>', '<version>2.0</version>') WHERE path LIKE '%/pom.xml'",
                2);
        ObjectId commitAfterUpdate = readRefOid(bareOrigin, "refs/heads/bot/bump-versions");
        assertThat(readFirstParent(bareOrigin, commitAfterUpdate)).isEqualTo(commitAfterInsert);
        assertThat(readCommitMessage(bareOrigin, commitAfterUpdate))
                .contains("Bump dependency versions")
                .contains("Trino-Query-Id:");

        // independent worker immediately sees updated files at the new commit
        assertThat(query("SELECT path, mode, text FROM git.default.files FOR VERSION AS OF 'refs/heads/bot/bump-versions' ORDER BY path"))
                .matches("VALUES " +
                        "(VARCHAR 'svc-a/pom.xml', VARCHAR '100644', VARCHAR '<version>2.0</version>'), " +
                        "(VARCHAR 'svc-b/pom.xml', VARCHAR '100755', VARCHAR '<version>2.0</version>'), " +
                        "(VARCHAR 'tmp/junk.txt', VARCHAR '100644', VARCHAR 'remove me')");

        // chmod + rename via UPDATE without touching contents preserves blob OID
        String oldBlobId = (String) computeScalar("SELECT object_id FROM git.default.files FOR VERSION AS OF 'refs/heads/bot/bump-versions' WHERE path = 'svc-a/pom.xml'");
        Session renameSession = Session.builder(getSession())
                .setCatalogSessionProperty("git", "branch", "refs/heads/bot/bump-versions")
                .setCatalogSessionProperty("git", "commit_message", "Rename and chmod")
                .build();
        assertUpdate(renameSession, "UPDATE git.default.files SET path = 'svc-a/pom-renamed.xml', file_mode = 'executable' WHERE path = 'svc-a/pom.xml'", 1);
        assertThat(query("SELECT object_id, mode FROM git.default.files FOR VERSION AS OF 'refs/heads/bot/bump-versions' WHERE path = 'svc-a/pom-renamed.xml'"))
                .matches("VALUES (VARCHAR '" + oldBlobId + "', VARCHAR '100755')");

        // 0-row DELETE is a clean no-op (no new commit created)
        ObjectId headBeforeNoOp = readRefOid(bareOrigin, "refs/heads/bot/bump-versions");
        assertUpdate(bumpSession, "DELETE FROM git.default.files WHERE path = 'does-not-exist.txt'", 0);
        assertThat(readRefOid(bareOrigin, "refs/heads/bot/bump-versions")).isEqualTo(headBeforeNoOp);

        // MERGE combining UPDATE + DELETE + INSERT in one atomic commit
        Session mergeSession = Session.builder(getSession())
                .setCatalogSessionProperty("git", "branch", "refs/heads/bot/bump-versions")
                .setCatalogSessionProperty("git", "commit_message", "Atomic merge update")
                .build();
        assertUpdate(
                mergeSession,
                "MERGE INTO git.default.files AS t " +
                        "USING (VALUES " +
                        "  ('svc-b/pom.xml', 'update', '<version>3.0</version>'), " +
                        "  ('tmp/junk.txt', 'delete', NULL), " +
                        "  ('added.txt', 'insert', 'brand new')) AS s(path, op, text) " +
                        "ON t.path = s.path " +
                        "WHEN MATCHED AND s.op = 'delete' THEN DELETE " +
                        "WHEN MATCHED AND s.op = 'update' THEN UPDATE SET text = s.text " +
                        "WHEN NOT MATCHED THEN INSERT (path, text) VALUES (s.path, s.text)",
                3);
        ObjectId commitAfterMerge = readRefOid(bareOrigin, "refs/heads/bot/bump-versions");
        assertThat(readFirstParent(bareOrigin, commitAfterMerge)).isEqualTo(headBeforeNoOp);
        assertThat(query("SELECT path, text FROM git.default.files FOR VERSION AS OF 'refs/heads/bot/bump-versions' ORDER BY path"))
                .matches("VALUES " +
                        "(VARCHAR 'added.txt', VARCHAR 'brand new'), " +
                        "(VARCHAR 'svc-a/pom-renamed.xml', VARCHAR '<version>2.0</version>'), " +
                        "(VARCHAR 'svc-b/pom.xml', VARCHAR '<version>3.0</version>')");

        // push=false stages commit without pushing to origin; UPDATE on staged branch is blocked until pushed
        Session stagedSession = Session.builder(getSession())
                .setCatalogSessionProperty("git", "branch", "refs/heads/bot/bump-versions")
                .setCatalogSessionProperty("git", "commit_message", "Staged local commit")
                .setCatalogSessionProperty("git", "push", "false")
                .build();
        assertUpdate(stagedSession, "INSERT INTO git.default.files (path, text) VALUES ('staged.txt', 'pending')", 1);
        assertThat(readRefOid(bareOrigin, "refs/heads/bot/bump-versions")).isEqualTo(commitAfterMerge);
        assertQueryFails(
                bumpSession,
                "UPDATE git.default.files SET text = 'x' WHERE path = 'added.txt'",
                ".*unpushed pending writes.*");
    }

    @Test
    public void testFilesSwapBinarySubmoduleMultiClauseAndNonUtf8Rejection()
            throws Exception
    {
        // create a branch containing two files, a binary file, a submodule gitlink, and a non-UTF-8 raw filename
        try (Repository origin = openBare(bareOrigin);
                ObjectInserter inserter = origin.newObjectInserter()) {
            ObjectId blobA = inserter.insert(OBJ_BLOB, "content-a".getBytes(UTF_8));
            ObjectId blobB = inserter.insert(OBJ_BLOB, "content-b".getBytes(UTF_8));
            ObjectId blobBin = inserter.insert(OBJ_BLOB, new byte[] {0x00, 0x01, 0x02, (byte) 0xFF});
            ObjectId blobNonUtf8 = inserter.insert(OBJ_BLOB, "raw-bytes".getBytes(UTF_8));
            ObjectId blobCollidingUtf8 = inserter.insert(OBJ_BLOB, "utf8-safe".getBytes(UTF_8));

            TreeFormatter tree = new TreeFormatter();
            tree.append("a.txt", FileMode.REGULAR_FILE, blobA);
            tree.append("b.txt", FileMode.REGULAR_FILE, blobB);
            tree.append("bin.dat", FileMode.REGULAR_FILE, blobBin);
            tree.append("submod", FileMode.GITLINK, initialCommitId);
            tree.append("ÿ".getBytes(UTF_8), FileMode.REGULAR_FILE, blobCollidingUtf8);
            tree.append(new byte[] {(byte) 0xFF}, FileMode.REGULAR_FILE, blobNonUtf8);
            ObjectId treeId = inserter.insert(tree);

            PersonIdent ident = new PersonIdent("Test", "test@example.com", Instant.ofEpochSecond(1_700_000_100L), ZoneOffset.UTC);
            CommitBuilder commit = new CommitBuilder();
            commit.setTreeId(treeId);
            commit.setParentId(initialCommitId);
            commit.setAuthor(ident);
            commit.setCommitter(ident);
            commit.setEncoding(UTF_8);
            commit.setMessage("Edge-case fixture\n");
            ObjectId edgeCommit = inserter.insert(commit);
            inserter.flush();

            RefUpdate refUpdate = origin.updateRef("refs/heads/edge-files");
            refUpdate.setNewObjectId(edgeCommit);
            refUpdate.update();
        }

        Session edgeSession = Session.builder(getSession())
                .setCatalogSessionProperty("git", "branch", "refs/heads/edge-files")
                .setCatalogSessionProperty("git", "commit_message", "Edge file mutations")
                .build();

        // non-UTF-8 raw filename update/delete is rejected cleanly and leaves colliding UTF-8 file untouched
        assertQueryFails(
                edgeSession,
                "UPDATE git.default.files SET text = 'overwrite' WHERE path = 'ÿ'",
                ".*non-UTF-8 raw path bytes.*");
        assertThat(query("SELECT count(*) FROM git.default.files FOR VERSION AS OF 'refs/heads/edge-files' WHERE path = 'ÿ'"))
                .matches("VALUES BIGINT '2'");

        // submodule update and delete are both rejected
        assertQueryFails(
                edgeSession,
                "UPDATE git.default.files SET text = 'x' WHERE path = 'submod'",
                ".*submodule.*");
        assertQueryFails(
                edgeSession,
                "DELETE FROM git.default.files WHERE path = 'submod'",
                ".*submodule.*");

        // swap a.txt <-> b.txt in one atomic UPDATE
        assertUpdate(
                edgeSession,
                "UPDATE git.default.files SET path = CASE path WHEN 'a.txt' THEN 'b.txt' ELSE 'a.txt' END WHERE path IN ('a.txt', 'b.txt')",
                2);
        assertThat(query("SELECT path, text FROM git.default.files FOR VERSION AS OF 'refs/heads/edge-files' WHERE path IN ('a.txt', 'b.txt') ORDER BY path"))
                .matches("VALUES (VARCHAR 'a.txt', VARCHAR 'content-b'), (VARCHAR 'b.txt', VARCHAR 'content-a')");

        // binary-only UPDATE via contents
        assertUpdate(edgeSession, "UPDATE git.default.files SET contents = X'00090807' WHERE path = 'bin.dat'", 1);
        assertThat(query("SELECT to_hex(contents), is_binary FROM git.default.files FOR VERSION AS OF 'refs/heads/edge-files' WHERE path = 'bin.dat'"))
                .matches("VALUES (VARCHAR '00090807', true)");

        // MERGE with two distinct WHEN MATCHED UPDATE clauses (one updates text, one updates mode)
        assertUpdate(
                edgeSession,
                "MERGE INTO git.default.files AS t " +
                        "USING (VALUES ('a.txt', 'text', 'updated-a', NULL), ('b.txt', 'mode', NULL, '100755')) AS s(path, kind, text, mode) " +
                        "ON t.path = s.path " +
                        "WHEN MATCHED AND s.kind = 'text' THEN UPDATE SET text = s.text " +
                        "WHEN MATCHED AND s.kind = 'mode' THEN UPDATE SET mode = s.mode",
                2);
        assertThat(query("SELECT path, mode, text FROM git.default.files FOR VERSION AS OF 'refs/heads/edge-files' WHERE path IN ('a.txt', 'b.txt') ORDER BY path"))
                .matches("VALUES (VARCHAR 'a.txt', VARCHAR '100644', VARCHAR 'updated-a'), (VARCHAR 'b.txt', VARCHAR '100755', VARCHAR 'content-a')");
    }

    @Test
    public void testPlumbingObjectsAndCommitsDml()
            throws Exception
    {
        // remote_clone rejects plumbing inserts when push=true (default)
        assertQueryFails("INSERT INTO git.default.objects (contents) VALUES (X'68656c6c6f')", ".*Cannot push unreferenced objects.*");
        assertQueryFails(
                "INSERT INTO git.default.commits (tree_id, parents, message) VALUES ('" + initialTreeId.getName() + "', ARRAY[], 'orphan')",
                ".*Cannot push unreferenced commits.*");

        // local_direct writes blobs and commits directly into the repository ODB
        String localC0 = readRefOid(localDirectRepo, "refs/heads/main").getName();
        String localTree = readTreeOid(localDirectRepo, ObjectId.fromString(localC0)).getName();

        assertUpdate("INSERT INTO git_local.default.objects (contents) VALUES (X'68656c6c6f')", 1);
        ObjectId expectedBlobId;
        try (ObjectInserter.Formatter formatter = new ObjectInserter.Formatter()) {
            expectedBlobId = formatter.idFor(OBJ_BLOB, "hello".getBytes(UTF_8));
        }
        assertThat(query("SELECT object_id, text, size FROM git_local.default.objects WHERE object_id = '" + expectedBlobId.getName() + "'"))
                .matches("VALUES (VARCHAR '" + expectedBlobId.getName() + "', VARCHAR 'hello', BIGINT '5')");

        // create orphan commit and single-parent commit via INSERT INTO commits
        assertUpdate(
                "INSERT INTO git_local.default.commits (tree_id, parents, message, author_name, author_email) VALUES " +
                        "('" + localTree + "', ARRAY[], 'Orphan plumbing commit', 'Plumber', 'plumber@example.com'), " +
                        "('" + localTree + "', ARRAY['" + localC0 + "'], 'Child plumbing commit', 'Plumber', 'plumber@example.com')",
                2);

        // remote_clone with push=false stages a deterministic plumbing commit (invisible until published via a ref)
        getQueryRunner().createCatalog("git_plumbing", ISOLATED_CONNECTOR, Map.of(
                "git.url", bareOrigin.toUri().toString(),
                "git.allowed-schemes", "file",
                "git.allow-writes", "true",
                "git.writable", "true",
                "git.include-query-id-trailer", "false"));
        Instant fixedTime = Instant.ofEpochSecond(1_700_000_900L);
        ObjectId expectedPlumbingCommitId;
        try (ObjectInserter.Formatter formatter = new ObjectInserter.Formatter()) {
            PersonIdent author = new PersonIdent("Plumber", "plumber@example.com", fixedTime, ZoneOffset.UTC);
            CommitBuilder cb = new CommitBuilder();
            cb.setTreeId(initialTreeId);
            cb.setParentId(initialCommitId);
            cb.setAuthor(author);
            cb.setCommitter(author);
            cb.setEncoding(UTF_8);
            cb.setMessage("Deterministic staged commit\n");
            expectedPlumbingCommitId = formatter.idFor(OBJ_COMMIT, cb.build());
        }

        Session stagedPlumbingSession = Session.builder(getSession())
                .setCatalogSessionProperty("git_plumbing", "push", "false")
                .build();
        assertUpdate(stagedPlumbingSession, "INSERT INTO git_plumbing.default.objects (text) VALUES ('staged blob')", 1);
        assertUpdate(
                stagedPlumbingSession,
                "INSERT INTO git_plumbing.default.commits (tree_id, parents, message, author_name, author_email, author_time, committer_name, committer_email, commit_time) VALUES (" +
                        "'" + initialTreeId.getName() + "', " +
                        "ARRAY['" + initialCommitId.getName() + "'], " +
                        "'Deterministic staged commit', " +
                        "'Plumber', 'plumber@example.com', TIMESTAMP '2023-11-14 22:28:20 UTC', " +
                        "'Plumber', 'plumber@example.com', TIMESTAMP '2023-11-14 22:28:20 UTC')",
                1);

        // staged commit is invisible on workers and origin until referenced and pushed
        assertThat(query("SELECT count(*) FROM git_plumbing.default.commits WHERE object_id = '" + expectedPlumbingCommitId.getName() + "'"))
                .matches("VALUES BIGINT '0'");
        try (Repository origin = openBare(bareOrigin)) {
            assertThat(origin.getObjectDatabase().has(expectedPlumbingCommitId)).isFalse();
        }

        // publishing via INSERT INTO branches pushes the staged commit to origin and makes it visible to workers
        assertUpdate(
                "INSERT INTO git_plumbing.default.branches (name, object_id) VALUES ('published-plumbing', '" + expectedPlumbingCommitId.getName() + "')",
                1);
        assertThat(readRefOid(bareOrigin, "refs/heads/published-plumbing")).isEqualTo(expectedPlumbingCommitId);
        assertThat(query("SELECT subject, author_name FROM git_plumbing.default.commits WHERE object_id = '" + expectedPlumbingCommitId.getName() + "'"))
                .matches("VALUES (VARCHAR 'Deterministic staged commit', VARCHAR 'Plumber')");
    }

    @Test
    public void testSecondIndependentNodeSeesPushedCommits(@TempDir Path secondCache)
            throws Exception
    {
        Session writeSession = Session.builder(getSession())
                .setCatalogSessionProperty("git", "branch", "refs/heads/cross-node")
                .setCatalogSessionProperty("git", "commit_message", "Cross-node commit")
                .setCatalogSessionProperty("git", "create_branch_if_missing", "true")
                .build();
        assertUpdate(writeSession, "INSERT INTO git.default.files (path, text) VALUES ('shared.txt', 'visible everywhere')", 1);

        // open a completely separate GitQueryRunner pointing at the same bare origin with its own cache directory
        try (DistributedQueryRunner secondNode = GitQueryRunner.builder(bareOrigin.toUri())
                .addConnectorProperty("git.cache-directory", secondCache.toString())
                .build()) {
            assertThat(secondNode.execute("SELECT path, text FROM git.default.files FOR VERSION AS OF 'refs/heads/cross-node' WHERE path = 'shared.txt'")
                    .getMaterializedRows()
                    .getFirst()
                    .getFields())
                    .containsExactly("shared.txt", "visible everywhere");
        }
    }

    private static Path createBareRepo(Path bareDir)
            throws IOException
    {
        Files.createDirectories(bareDir);
        try (Repository repo = new FileRepositoryBuilder()
                .setGitDir(bareDir.toFile())
                .setBare()
                .build()) {
            repo.create(true);
            try (ObjectInserter inserter = repo.newObjectInserter()) {
                ObjectId blobId = inserter.insert(OBJ_BLOB, "initial\n".getBytes(UTF_8));
                TreeFormatter tree = new TreeFormatter();
                tree.append("README.md", FileMode.REGULAR_FILE, blobId);
                ObjectId treeId = inserter.insert(tree);
                PersonIdent ident = new PersonIdent("Init", "init@example.com", Instant.ofEpochSecond(1_700_000_000L), ZoneOffset.UTC);
                CommitBuilder commit = new CommitBuilder();
                commit.setTreeId(treeId);
                commit.setAuthor(ident);
                commit.setCommitter(ident);
                commit.setEncoding(UTF_8);
                commit.setMessage("Initial commit\n");
                ObjectId commitId = inserter.insert(commit);
                inserter.flush();

                RefUpdate refUpdate = repo.updateRef("refs/heads/main");
                refUpdate.setNewObjectId(commitId);
                refUpdate.update();
                repo.updateRef("HEAD").link("refs/heads/main");
            }
        }
        return bareDir;
    }

    private static Repository openBare(Path bareDir)
            throws IOException
    {
        return new FileRepositoryBuilder()
                .setGitDir(bareDir.toFile())
                .setBare()
                .setMustExist(true)
                .build();
    }

    private static ObjectId readRefOid(Path bareDir, String refName)
            throws IOException
    {
        try (Repository repo = openBare(bareDir)) {
            Ref ref = repo.exactRef(refName);
            return ref == null ? null : ref.getObjectId();
        }
    }

    private static ObjectId readTreeOid(Path bareDir, ObjectId commitId)
            throws IOException
    {
        try (Repository repo = openBare(bareDir);
                RevWalk walk = new RevWalk(repo)) {
            return walk.parseCommit(commitId).getTree().getId();
        }
    }

    private static int readCommitParentCount(Path bareDir, ObjectId commitId)
            throws IOException
    {
        try (Repository repo = openBare(bareDir);
                RevWalk walk = new RevWalk(repo)) {
            return walk.parseCommit(commitId).getParentCount();
        }
    }

    private static ObjectId readFirstParent(Path bareDir, ObjectId commitId)
            throws IOException
    {
        try (Repository repo = openBare(bareDir);
                RevWalk walk = new RevWalk(repo)) {
            RevCommit commit = walk.parseCommit(commitId);
            return commit.getParent(0).getId();
        }
    }

    private static String readCommitMessage(Path bareDir, ObjectId commitId)
            throws IOException
    {
        try (Repository repo = openBare(bareDir);
                RevWalk walk = new RevWalk(repo)) {
            return walk.parseCommit(commitId).getFullMessage();
        }
    }

    private static final class PerNodeCacheGitPlugin
            implements Plugin
    {
        private final Path cacheRoot;

        private PerNodeCacheGitPlugin(Path cacheRoot)
        {
            this.cacheRoot = cacheRoot;
        }

        @Override
        public Iterable<ConnectorFactory> getConnectorFactories()
        {
            GitConnectorFactory delegate = new GitConnectorFactory();
            return List.of(new ConnectorFactory()
            {
                @Override
                public String getName()
                {
                    return ISOLATED_CONNECTOR;
                }

                @Override
                public Connector create(String catalogName, Map<String, String> config, ConnectorContext context)
                {
                    boolean coordinator = context.getCurrentNode().isCoordinator();
                    String nodeDir = coordinator ? "coordinator" : "worker-" + context.getCurrentNode().getNodeIdentifier();
                    Map<String, String> nodeConfig = new HashMap<>(config);
                    if (!"local_direct".equalsIgnoreCase(config.get("git.clone-mode"))) {
                        nodeConfig.put("git.cache-directory", cacheRoot.resolve(catalogName).resolve(nodeDir).toString());
                    }
                    if (!coordinator) {
                        nodeConfig.put("git.fetch-interval", "1h");
                    }
                    return delegate.create(catalogName, nodeConfig, context);
                }
            });
        }
    }
}
