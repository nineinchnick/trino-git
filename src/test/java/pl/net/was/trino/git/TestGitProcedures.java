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
import io.trino.testing.AbstractTestQueryFramework;
import io.trino.testing.DistributedQueryRunner;
import io.trino.testing.QueryRunner;
import org.eclipse.jgit.api.Git;
import org.eclipse.jgit.transport.RefSpec;
import org.junit.jupiter.api.Test;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;

import static com.google.common.io.MoreFiles.deleteRecursively;
import static com.google.common.io.RecursiveDeleteOption.ALLOW_INSECURE;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestGitProcedures
        extends AbstractTestQueryFramework
{
    private Path tempDir;
    private Path remoteRepo;

    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        tempDir = Files.createTempDirectory("trino-git-procedures-");
        closeAfterClass(() -> deleteRecursively(tempDir, ALLOW_INSECURE));
        remoteRepo = createBareRemote(tempDir.resolve("remote.git"));

        Session session = testSessionBuilder()
                .setCatalog("git")
                .setSchema("default")
                .build();

        DistributedQueryRunner runner = DistributedQueryRunner.builder(session)
                .setWorkerCount(1)
                .build();
        try {
            runner.installPlugin(new GitPlugin());
            runner.createCatalog("git", "git", Map.of(
                    "git.url", remoteRepo.toUri().toString(),
                    "git.allowed-schemes", "file",
                    "git.allow-writes", "true",
                    "git.writable", "true",
                    "git.allow-protected-branch-writes", "true",
                    "git.protected-branches", "release/*",
                    "git.cache-directory", tempDir.resolve("cache").toString()));
            return runner;
        }
        catch (Throwable e) {
            runner.close();
            throw e;
        }
    }

    @Test
    public void testEndToEndWorkflowProcedures()
    {
        // 1. commit_file + delete_file
        assertUpdate("CALL git.system.commit_file('default', 'main', 'notes/a.txt', 'hello\n', 'Add a.txt')");
        assertQuery(
                "SELECT path, text FROM git.\"default\".files WHERE path = 'notes/a.txt'",
                "VALUES ('notes/a.txt', 'hello\n')");

        // 2. create_branch + batched push => false + explicit push
        assertUpdate("CALL git.system.create_branch(schema => 'default', branch => 'feature', from_ref => 'main', push => false)");
        assertUpdate("CALL git.system.commit_file(schema => 'default', branch => 'feature', path => 'notes/feat.txt', content => 'from feature\n', message => 'Feature work', mode => '100755', push => false)");
        // Not yet visible on published branches until push
        assertQuery(
                "SELECT count(*) FROM git.\"default\".branches WHERE name = 'refs/heads/feature'",
                "VALUES (0)");
        assertUpdate("CALL git.system.push(schema => 'default', ref => 'feature')");
        assertQuery(
                "SELECT count(*) FROM git.\"default\".branches WHERE name = 'refs/heads/feature'",
                "VALUES (1)");

        // 3. Diverge main, run 3-way merge, create annotated tag, delete merged branch
        assertUpdate("CALL git.system.commit_file('default', 'main', 'notes/main.txt', 'from main\n', 'Main work')");
        assertUpdate("CALL git.system.merge(schema => 'default', source_ref => 'feature', target_branch => 'main', strategy => 'recursive', fast_forward => 'allow', message => 'Merge feature into main')");
        assertQuery(
                "SELECT path, mode FROM git.\"default\".files WHERE path IN ('notes/feat.txt', 'notes/main.txt')",
                "VALUES ('notes/feat.txt', '100755'), ('notes/main.txt', '100644')");
        assertUpdate("CALL git.system.create_tag(schema => 'default', tag => 'v1.0.0', target_ref => 'main', message => 'Release 1.0.0')");
        assertQuery(
                "SELECT name, is_annotated, message FROM git.\"default\".tags WHERE name = 'refs/tags/v1.0.0'",
                "VALUES ('refs/tags/v1.0.0', true, 'Release 1.0.0')");
        assertUpdate("CALL git.system.delete_branch('default', 'feature')");
        assertQuery(
                "SELECT count(*) FROM git.\"default\".branches WHERE name = 'refs/heads/feature'",
                "VALUES (0)");

        // 4. cherry_pick and revert
        assertUpdate("CALL git.system.create_branch(schema => 'default', branch => 'hotfix', from_ref => 'main')");
        assertUpdate("CALL git.system.commit_file('default', 'hotfix', 'notes/fix.txt', 'urgent fix\n', 'Hotfix commit')");
        String hotfixCommit = (String) computeScalar("SELECT object_id FROM git.\"default\".branches WHERE name = 'refs/heads/hotfix'");
        assertThat(hotfixCommit).hasSize(40);

        assertUpdate("CALL git.system.cherry_pick('default', '" + hotfixCommit + "', 'main')");
        assertQuery(
                "SELECT text FROM git.\"default\".files WHERE path = 'notes/fix.txt'",
                "VALUES ('urgent fix\n')");

        String pickedCommit = (String) computeScalar("SELECT object_id FROM git.\"default\".branches WHERE name = 'refs/heads/main'");
        assertUpdate("CALL git.system.revert('default', '" + pickedCommit + "', 'main')");
        assertQuery(
                "SELECT count(*) FROM git.\"default\".files WHERE path = 'notes/fix.txt'",
                "VALUES (0)");

        // 5. Merge conflict reports conflicting path cleanly
        assertUpdate("CALL git.system.commit_file('default', 'main', 'notes/a.txt', 'main edit\n', 'Edit a on main')");
        assertUpdate("CALL git.system.commit_file('default', 'hotfix', 'notes/a.txt', 'hotfix edit\n', 'Edit a on hotfix')");
        assertThatThrownBy(() -> computeActual("CALL git.system.merge('default', 'hotfix', 'main')"))
                .hasMessageContaining("notes/a.txt");

        // 6. delete_file and gc
        assertUpdate("CALL git.system.delete_file('default', 'main', 'notes/a.txt', 'Remove a.txt')");
        assertQuery(
                "SELECT count(*) FROM git.\"default\".files WHERE path = 'notes/a.txt'",
                "VALUES (0)");
        assertUpdate("CALL git.system.gc(schema => 'default', prune_now => true)");
    }

    private static Path createBareRemote(Path barePath)
            throws Exception
    {
        Path workDir = Files.createTempDirectory("trino-git-proc-work-");
        try (Git _ = Git.init().setBare(true).setInitialBranch("main").setDirectory(barePath.toFile()).call();
                Git work = Git.init().setInitialBranch("main").setDirectory(workDir.toFile()).call()) {
            Files.writeString(workDir.resolve("README.md"), "procedures test\n");
            work.add().addFilepattern("README.md").call();
            work.commit().setAuthor("Init", "init@example.com").setCommitter("Init", "init@example.com").setMessage("Init").call();
            work.push()
                    .setRemote(barePath.toUri().toString())
                    .setRefSpecs(new RefSpec("refs/heads/main:refs/heads/main"))
                    .call();
        }
        finally {
            deleteRecursively(workDir, ALLOW_INSECURE);
        }
        return barePath;
    }
}
