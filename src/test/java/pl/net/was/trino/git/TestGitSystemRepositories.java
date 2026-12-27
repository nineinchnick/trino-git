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
import org.junit.jupiter.api.Test;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;

import static com.google.common.io.MoreFiles.deleteRecursively;
import static com.google.common.io.RecursiveDeleteOption.ALLOW_INSECURE;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static org.assertj.core.api.Assertions.assertThat;

public class TestGitSystemRepositories
        extends AbstractTestQueryFramework
{
    private TestingGitRepository clonedRepo;
    private TestingGitRepository localRepo;
    private Path brokenPath;

    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        clonedRepo = closeAfterClass(new TestingGitRepository());
        localRepo = closeAfterClass(new TestingGitRepository());

        Path tempRoot = Files.createTempDirectory("trino-git-sysrepos-");
        closeAfterClass(() -> deleteRecursively(tempRoot, ALLOW_INSECURE));
        brokenPath = tempRoot.resolve("missing-repo");

        Path repositoriesFile = tempRoot.resolve("repos.json");
        Files.writeString(repositoriesFile,
                """
                {
                  "repositories": {
                    "cloned_repo": {
                      "url": "%s",
                      "mode": "remote_clone",
                      "writable": true
                    },
                    "local_repo": {
                      "url": "%s",
                      "mode": "local_direct",
                      "writable": false
                    },
                    "broken_repo": {
                      "url": "%s",
                      "mode": "remote_clone"
                    }
                  }
                }
                """.formatted(clonedRepo.getUri(), localRepo.getUri(), brokenPath.toUri()));

        Session session = testSessionBuilder()
                .setCatalog("git")
                .setSchema("cloned_repo")
                .build();
        DistributedQueryRunner queryRunner = DistributedQueryRunner.builder(session)
                .setWorkerCount(1)
                .build();
        try {
            queryRunner.installPlugin(new GitPlugin());
            queryRunner.createCatalog("git", "git", Map.of(
                    "git.repositories-file", repositoriesFile.toString(),
                    "git.allowed-schemes", "file",
                    "git.cache-directory", tempRoot.resolve("cache").toString()));
            return queryRunner;
        }
        catch (Throwable t) {
            queryRunner.close();
            throw t;
        }
    }

    @Test
    public void testSystemRepositoriesLifecycle()
            throws Exception
    {
        // before scanning any schema, repositories report not_loaded without triggering clones
        assertThat(query("SELECT schema_name, url, mode, writable, status, last_error FROM git.system.repositories"))
                .matches(
                        """
                        VALUES
                            (VARCHAR 'cloned_repo', VARCHAR '%s', VARCHAR 'remote_clone', true, VARCHAR 'not_loaded', CAST(NULL AS varchar)),
                            (VARCHAR 'local_repo', VARCHAR '%s', VARCHAR 'local_direct', false, VARCHAR 'not_loaded', CAST(NULL AS varchar)),
                            (VARCHAR 'broken_repo', VARCHAR '%s', VARCHAR 'remote_clone', false, VARCHAR 'not_loaded', CAST(NULL AS varchar))
                        """.formatted(clonedRepo.getUri(), localRepo.getUri(), brokenPath.toUri()));

        // load cloned_repo and local_repo via normal SQL scans
        assertThat(query("SELECT count(*) FROM git.cloned_repo.commits")).matches("VALUES BIGINT '8'");
        assertThat(query("SELECT count(*) FROM git.local_repo.commits")).matches("VALUES BIGINT '8'");
        assertUpdate("CALL git.system.refresh('cloned_repo')");

        // trigger a failure on broken_repo
        assertQueryFails("SELECT count(*) FROM git.broken_repo.commits", ".*repository not found.*");

        // system.repositories reflects ready, live ref counts, cache size, refresh generation, and error state
        assertThat(query(
                """
                SELECT
                    schema_name,
                    mode,
                    writable,
                    head_ref,
                    head_commit_id,
                    branch_count,
                    tag_count,
                    ref_count,
                    last_fetch_time IS NOT NULL,
                    refresh_generation > 0,
                    cache_size_bytes > 0,
                    status,
                    last_error IS NOT NULL
                FROM git.system.repositories
                """))
                .matches(
                        """
                        VALUES
                            (VARCHAR 'cloned_repo', VARCHAR 'remote_clone', true, VARCHAR 'refs/heads/main', VARCHAR '%s', BIGINT '3', BIGINT '2', BIGINT '6', true, true, true, VARCHAR 'ready', false),
                            (VARCHAR 'local_repo', VARCHAR 'local_direct', false, VARCHAR 'refs/heads/main', VARCHAR '%s', BIGINT '3', BIGINT '2', BIGINT '6', false, false, CAST(NULL AS boolean), VARCHAR 'ready', false),
                            (VARCHAR 'broken_repo', VARCHAR 'remote_clone', false, CAST(NULL AS varchar), CAST(NULL AS varchar), CAST(NULL AS bigint), CAST(NULL AS bigint), CAST(NULL AS bigint), false, false, CAST(NULL AS boolean), VARCHAR 'error', true)
                        """.formatted(clonedRepo.getEmptyCommit().getName(), localRepo.getEmptyCommit().getName()));

        // create the previously missing repository and verify recovery clears error status
        try (Git git = Git.init().setDirectory(brokenPath.toFile()).setInitialBranch("main").call()) {
            git.commit().setMessage("recovered").setAllowEmpty(true).setSign(false).call();
        }
        assertUpdate("CALL git.system.refresh('broken_repo')");
        assertThat(query("SELECT count(*) FROM git.broken_repo.commits")).matches("VALUES BIGINT '1'");
        assertThat(query("SELECT status, last_error FROM git.system.repositories WHERE schema_name = 'broken_repo'"))
                .matches("VALUES (VARCHAR 'ready', CAST(NULL AS varchar))");
    }
}
