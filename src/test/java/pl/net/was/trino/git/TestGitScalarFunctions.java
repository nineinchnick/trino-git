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
import org.eclipse.jgit.lib.CommitBuilder;
import org.eclipse.jgit.lib.ObjectId;
import org.eclipse.jgit.lib.ObjectInserter;
import org.eclipse.jgit.lib.PersonIdent;
import org.eclipse.jgit.lib.RefUpdate;
import org.eclipse.jgit.lib.TagBuilder;
import org.eclipse.jgit.revwalk.RevCommit;
import org.junit.jupiter.api.Test;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Locale;
import java.util.Map;

import static com.google.common.io.MoreFiles.deleteRecursively;
import static com.google.common.io.RecursiveDeleteOption.ALLOW_INSECURE;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static org.assertj.core.api.Assertions.assertThat;
import static org.eclipse.jgit.lib.Constants.OBJ_COMMIT;

public class TestGitScalarFunctions
        extends AbstractTestQueryFramework
{
    private ObjectId initialCommitId;
    private ObjectId secondCommitId;
    private ObjectId featureCommitId;
    private ObjectId mergeCommitId;
    private ObjectId readmeBlobId;
    private ObjectId v1TagId;

    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        GitRepositoryManager.isolateFromHostGitConfig();
        Path tempRoot = Files.createTempDirectory("trino-git-scalar-functions-");
        closeAfterClass(() -> deleteRecursively(tempRoot, ALLOW_INSECURE));

        Path repoDir = tempRoot.resolve("repo");

        try (Git git = Git.init().setDirectory(repoDir.toFile()).setInitialBranch("main").call()) {
            PersonIdent alice1 = new PersonIdent("Alice", "alice@example.com", Instant.parse("2024-01-01T10:00:00Z"), ZoneOffset.UTC);
            PersonIdent alice2 = new PersonIdent("Alice", "alice@example.com", Instant.parse("2024-01-02T10:00:00Z"), ZoneOffset.UTC);
            PersonIdent bob = new PersonIdent("Bob", "bob@example.com", Instant.parse("2024-01-03T10:00:00Z"), ZoneOffset.UTC);
            PersonIdent alice3 = new PersonIdent("Alice", "alice@example.com", Instant.parse("2024-01-04T10:00:00Z"), ZoneOffset.UTC);

            Files.writeString(repoDir.resolve("README.md"), "hello\n");
            git.add().addFilepattern("README.md").call();
            RevCommit c1 = git.commit()
                    .setAuthor(alice1)
                    .setCommitter(alice1)
                    .setMessage("Initial commit\nsecond line\n\nBody paragraph\n\nSigned-off-by: Alice <alice@example.com>\nReviewed-by: Bob <bob@example.com>\n")
                    .setSign(false)
                    .call();
            initialCommitId = c1.getId();
            readmeBlobId = git.getRepository().resolve("HEAD:README.md");

            TagBuilder v1Tag = new TagBuilder();
            v1Tag.setObjectId(initialCommitId, OBJ_COMMIT);
            v1Tag.setTag("v1.0");
            v1Tag.setTagger(alice1);
            v1Tag.setMessage("Release 1.0\n");
            try (ObjectInserter inserter = git.getRepository().newObjectInserter()) {
                v1TagId = inserter.insert(v1Tag);
                inserter.flush();
            }
            updateRef(git, "refs/tags/v1.0", v1TagId);

            git.checkout().setCreateBranch(true).setName("feature").call();
            Files.writeString(repoDir.resolve("feature.txt"), "feature\n");
            git.add().addFilepattern("feature.txt").call();
            featureCommitId = git.commit().setAuthor(bob).setCommitter(bob).setMessage("Feature work").setSign(false).call().getId();

            git.checkout().setName("main").call();
            Files.writeString(repoDir.resolve("main.txt"), "main\n");
            git.add().addFilepattern("main.txt").call();
            secondCommitId = git.commit().setAuthor(alice2).setCommitter(alice2).setMessage("Main work").setSign(false).call().getId();

            CommitBuilder mergeBuilder = new CommitBuilder();
            mergeBuilder.setTreeId(git.getRepository().parseCommit(secondCommitId).getTree().getId());
            mergeBuilder.setParentIds(secondCommitId, featureCommitId);
            mergeBuilder.setAuthor(alice3);
            mergeBuilder.setCommitter(alice3);
            mergeBuilder.setMessage("Merge feature\n");
            CommitBuilder orphanBuilder = new CommitBuilder();
            orphanBuilder.setTreeId(c1.getTree().getId());
            orphanBuilder.setAuthor(bob);
            orphanBuilder.setCommitter(bob);
            orphanBuilder.setMessage("Orphan root\n");
            ObjectId orphanCommitId;
            try (ObjectInserter inserter = git.getRepository().newObjectInserter()) {
                mergeCommitId = inserter.insert(mergeBuilder);
                orphanCommitId = inserter.insert(orphanBuilder);
                inserter.flush();
            }
            updateRef(git, "refs/heads/main", mergeCommitId);
            updateRef(git, "refs/heads/orphan", orphanCommitId);
        }

        Path reposFile = tempRoot.resolve("repos.json");
        Files.writeString(reposFile,
                """
                {
                  "repositories": {
                    "local": {
                      "url": "%s",
                      "mode": "local_direct"
                    }
                  }
                }
                """.formatted(repoDir.toUri()));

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
                    "git.cache-directory", tempRoot.resolve("cache").toString()));
            return queryRunner;
        }
        catch (Throwable t) {
            queryRunner.close();
            throw t;
        }
    }

    @Test
    public void testStatelessScalarFunctions()
    {
        assertThat(query("SELECT git_subject(message) = subject FROM commits WHERE object_id = '%s'".formatted(initialCommitId.getName())))
                .matches("VALUES true");
        assertThat(query("SELECT git_subject('First line\nsecond line\n\nBody')"))
                .matches("VALUES VARCHAR 'First line second line'");
        assertThat(query("SELECT git_subject('')"))
                .matches("VALUES VARCHAR ''");
        assertThat(query("SELECT git_subject(CAST(NULL AS varchar))"))
                .matches("VALUES CAST(NULL AS varchar)");

        assertThat(query("SELECT git_parse_trailers(message) = trailers FROM commits WHERE object_id = '%s'".formatted(initialCommitId.getName())))
                .matches("VALUES true");
        assertThat(query(
                """
                SELECT t.key, t.value
                FROM UNNEST(git_parse_trailers('tree subject\n\nSigned-off-by: Alice <a@b>\nCo-authored-by: Bob <b@b>\n')) AS t(key, value)
                """))
                .matches(
                        """
                        VALUES
                            (VARCHAR 'Signed-off-by', VARCHAR 'Alice <a@b>'),
                            (VARCHAR 'Co-authored-by', VARCHAR 'Bob <b@b>')
                        """);
        assertThat(query("SELECT cardinality(git_parse_trailers('Simple commit without trailers'))"))
                .matches("VALUES BIGINT '0'");

        String fullId = initialCommitId.getName();
        assertThat(query("SELECT git_short_id('%s'), git_short_id('%s', 10), git_short_id('%s', 40)"
                .formatted(fullId, fullId.toUpperCase(Locale.ENGLISH), fullId)))
                .matches("VALUES (VARCHAR '%s', VARCHAR '%s', VARCHAR '%s')"
                        .formatted(fullId.substring(0, 7), fullId.substring(0, 10), fullId));
        assertQueryFails("SELECT git_short_id('%s', 3)".formatted(fullId), ".*length must be between 4 and 40.*");
        assertQueryFails("SELECT git_short_id('%s', 41)".formatted(fullId), ".*length must be between 4 and 40.*");
        assertQueryFails("SELECT git_short_id('not-a-sha', 7)", ".*Invalid Git object ID.*");

        assertThat(query(
                """
                SELECT
                    git_valid_object_id('%s'),
                    git_valid_object_id('%s'),
                    git_valid_object_id('abc123'),
                    git_valid_object_id('zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz'),
                    git_valid_object_id(CAST(NULL AS varchar))
                """.formatted(fullId, fullId.toUpperCase(Locale.ENGLISH))))
                .matches("VALUES (true, true, false, false, CAST(NULL AS boolean))");
    }

    @Test
    public void testCatalogScopedScalarFunctions()
    {
        // SQL wiring for is_ancestor (literal and per-row over commits exercising CommitGraphIndex + BitSet cache)
        assertThat(query(
                """
                SELECT
                    git.system.is_ancestor('local', 'v1.0', 'main'),
                    git.system.is_ancestor('local', 'main', 'feature'),
                    git.system.is_ancestor('local', 'orphan', 'main')
                """))
                .matches("VALUES (true, false, false)");
        assertThat(query("SELECT count(*) FROM commits WHERE git.system.is_ancestor('local', 'v1.0', object_id)"))
                .matches("VALUES BIGINT '4'");

        // merge_base (common ancestor and NULL for disjoint histories)
        assertThat(query(
                """
                SELECT
                    git.system.merge_base('local', '%s', 'feature'),
                    git.system.merge_base('local', 'main', 'orphan')
                """.formatted(secondCommitId.getName())))
                .matches("VALUES (VARCHAR '%s', CAST(NULL AS varchar))".formatted(initialCommitId.getName()));

        // resolve_ref (refs, modifiers, paths, and NULL when unresolved)
        assertThat(query(
                """
                SELECT
                    git.system.resolve_ref('local', 'HEAD'),
                    git.system.resolve_ref('local', 'HEAD^2'),
                    git.system.resolve_ref('local', 'v1.0:README.md'),
                    git.system.resolve_ref('local', 'does-not-exist')
                """))
                .matches("VALUES (VARCHAR '%s', VARCHAR '%s', VARCHAR '%s', CAST(NULL AS varchar))"
                        .formatted(mergeCommitId.getName(), featureCommitId.getName(), readmeBlobId.getName()));

        // describe via quoted "describe" and git_describe alias, plus NULL when no annotated tag is reachable
        assertThat(query("SELECT git.system.\"describe\"('local', 'v1.0')"))
                .matches("VALUES VARCHAR 'v1.0'");
        assertThat(query("SELECT git.system.git_describe('local', 'main')"))
                .matches("VALUES VARCHAR 'v1.0-3-g%s'".formatted(mergeCommitId.getName().substring(0, 7)));
        assertThat(query("SELECT git.system.\"describe\"('local', 'orphan')"))
                .matches("VALUES CAST(NULL AS varchar)");

        // FOR VERSION AS OF with bare reachable annotated tag SHA
        assertThat(query("SELECT path FROM files FOR VERSION AS OF '%s' WHERE path = 'README.md'".formatted(v1TagId.getName())))
                .matches("VALUES VARCHAR 'README.md'");

        // unknown schema fails cleanly
        assertQueryFails("SELECT git.system.resolve_ref('no_such_schema', 'HEAD')", ".*Unknown repository schema.*");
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
