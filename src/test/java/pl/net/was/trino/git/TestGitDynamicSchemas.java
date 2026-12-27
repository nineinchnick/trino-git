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
import org.eclipse.jgit.api.Git;
import org.eclipse.jgit.transport.RefSpec;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static com.google.common.io.MoreFiles.deleteRecursively;
import static com.google.common.io.RecursiveDeleteOption.ALLOW_INSECURE;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestGitDynamicSchemas
        extends AbstractTestQueryFramework
{
    private static final String ISOLATED_CONNECTOR = "git_isolated_ddl";

    private Path tempDir;
    private Path staticRemote;
    private Path externalRemoteA;
    private Path externalRemoteB;

    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        tempDir = Files.createTempDirectory("trino-git-dynamic-schemas-");
        closeAfterClass(() -> deleteRecursively(tempDir, ALLOW_INSECURE));
        staticRemote = createBareRepoWithFile(tempDir.resolve("static-remote.git"), "README.md", "static repo\n");
        externalRemoteA = createBareRepoWithFile(tempDir.resolve("external-remote-a.git"), "hello.txt", "hello dynamic A\n");
        externalRemoteB = createBareRepoWithFile(tempDir.resolve("external-remote-b.git"), "hello.txt", "hello dynamic B\n");
        Path perNodeCacheRoot = tempDir.resolve("node-caches");

        Session session = testSessionBuilder()
                .setCatalog("git")
                .setSchema("default")
                .build();

        // Coordinator and workers use completely independent cache directories (no shared registry or managed dir)
        DistributedQueryRunner runner = DistributedQueryRunner.builder(session)
                .setWorkerCount(1)
                .addCoordinatorProperty("node-scheduler.include-coordinator", "true")
                .build();
        try {
            runner.installPlugin(new IsolatedNodeCacheGitPlugin(perNodeCacheRoot));
            runner.createCatalog("git", ISOLATED_CONNECTOR, Map.of(
                    "git.url", staticRemote.toUri().toString(),
                    "git.allowed-schemes", "https,ssh,file",
                    "git.allow-writes", "true",
                    "git.writable", "true",
                    "git.allow-auto-commit-message", "true",
                    "git.allow-protected-branch-writes", "true"));
            return runner;
        }
        catch (Throwable e) {
            runner.close();
            throw e;
        }
    }

    @Test
    public void testCreateQueryWriteShowCreateAndDropWithIndependentNodeCaches()
    {
        // 1. Create a managed bare repository schema (coordinator-local; splits pin to coordinator)
        assertUpdate("CREATE SCHEMA git.sandbox WITH (default_branch = 'main', protected_branches = ARRAY['release/*'])");
        assertThat(computeActual("SHOW SCHEMAS FROM git").getOnlyColumnAsSet())
                .contains("default", "sandbox");

        // SHOW CREATE SCHEMA reproduces safe schema properties
        String showCreate = (String) computeScalar("SHOW CREATE SCHEMA git.sandbox");
        assertThat(showCreate)
                .contains("writable = true")
                .contains("clone_mode = 'local_direct'")
                .contains("default_branch = 'main'")
                .contains("release/*");

        // Explicit AUTHORIZATION to a different user is rejected
        assertThatThrownBy(() -> computeActual("CREATE SCHEMA git.other_owner AUTHORIZATION bob"))
                .hasMessageContaining("AUTHORIZATION");

        // Write a file into the brand-new managed bare repo using SQL DML
        assertUpdate(
                Session.builder(getSession())
                        .setCatalogSessionProperty("git", "branch", "main")
                        .setCatalogSessionProperty("git", "create_branch_if_missing", "true")
                        .setCatalogSessionProperty("git", "commit_message", "Initial commit in managed repo")
                        .build(),
                "INSERT INTO git.sandbox.files (path, text) VALUES ('docs/init.txt', 'managed content\n')",
                1);

        assertQuery(
                "SELECT path, text FROM git.sandbox.files",
                "VALUES ('docs/init.txt', 'managed content\n')");

        // Table function works on dynamically created schema
        assertQuery(
                "SELECT count(*) FROM TABLE(git.system.log(schema => 'sandbox'))",
                "VALUES (1)");

        // Catalog scalar function works on dynamically created schema
        assertThat((String) computeScalar("SELECT git.system.resolve_ref('sandbox', 'main')"))
                .hasSize(40);

        // System repositories table reflects the dynamic schema
        assertQuery(
                "SELECT schema_name, mode, writable FROM git.system.repositories WHERE schema_name = 'sandbox'",
                "VALUES ('sandbox', 'local_direct', true)");

        // 2. Create a remote_clone dynamic schema and read on independent worker via GitSplit (no shared registry)
        assertUpdate("CREATE SCHEMA git.ext_remote WITH (url = '" + externalRemoteA.toUri() + "', clone_mode = 'remote_clone', writable = true)");
        assertQuery(
                "SELECT path, text FROM git.ext_remote.files",
                "VALUES ('hello.txt', 'hello dynamic A\n')");

        // 3. Drop and recreate ext_remote pointing to a DIFFERENT repository URL; worker must read the new repo
        assertUpdate("DROP SCHEMA git.ext_remote CASCADE");
        assertUpdate("CREATE SCHEMA git.ext_remote WITH (url = '" + externalRemoteB.toUri() + "', clone_mode = 'remote_clone', writable = true)");
        assertQuery(
                "SELECT path, text FROM git.ext_remote.files",
                "VALUES ('hello.txt', 'hello dynamic B\n')");

        // 4. Static schema cannot be dropped
        assertThatThrownBy(() -> computeActual("DROP SCHEMA git.\"default\" CASCADE"))
                .hasMessageContaining("Cannot drop statically configured schema");

        // 5. Embedded credentials and query strings in CREATE SCHEMA url are rejected
        assertThatThrownBy(() -> computeActual("CREATE SCHEMA git.bad_creds WITH (url = 'https://user:secret@example.com/repo.git')"))
                .hasMessageContaining("embedded credentials");
        assertThatThrownBy(() -> computeActual("CREATE SCHEMA git.bad_query WITH (url = 'https://example.com/repo.git?foo=bar')"))
                .hasMessageContaining("query parameters");

        // 6. DROP SCHEMA requires CASCADE and cleans up dynamic schemas
        assertThatThrownBy(() -> computeActual("DROP SCHEMA git.sandbox"))
                .hasMessageContaining("Cannot drop non-empty schema");
        assertUpdate("DROP SCHEMA git.sandbox CASCADE");
        assertUpdate("DROP SCHEMA git.ext_remote CASCADE");
        assertThat(computeActual("SHOW SCHEMAS FROM git").getOnlyColumnAsSet())
                .doesNotContain("sandbox", "ext_remote")
                .contains("default");
    }

    @Test
    public void testManagedSchemaOnRemoteWorkersRequiresIncludeCoordinatorOrSharedStorage(@TempDir Path localTemp)
            throws Exception
    {
        Path remote = createBareRepoWithFile(localTemp.resolve("remote.git"), "f.txt", "remote\n");
        Session session = testSessionBuilder()
                .setCatalog("git_nowork")
                .setSchema("default")
                .build();

        // When include-coordinator=false and shared-managed-storage=false, querying a managed repo fails clearly
        try (DistributedQueryRunner runner = DistributedQueryRunner.builder(session)
                .setWorkerCount(1)
                .addCoordinatorProperty("node-scheduler.include-coordinator", "false")
                .build()) {
            runner.installPlugin(new IsolatedNodeCacheGitPlugin(localTemp.resolve("isolated-caches")));
            runner.createCatalog("git_nowork", ISOLATED_CONNECTOR, Map.of(
                    "git.url", remote.toUri().toString(),
                    "git.allowed-schemes", "file",
                    "git.allow-writes", "true",
                    "git.writable", "true",
                    "git.allow-protected-branch-writes", "true"));

            runner.execute("CREATE SCHEMA git_nowork.managed_local");
            assertThatThrownBy(() -> runner.execute("SELECT count(*) FROM git_nowork.managed_local.commits"))
                    .hasMessageContaining("node-scheduler.include-coordinator=true")
                    .hasMessageContaining("git.shared-managed-storage=true");

            // Remote dynamic schemas still work seamlessly on remote workers without a shared registry
            runner.execute("CREATE SCHEMA git_nowork.remote_dyn WITH (url = '" + remote.toUri() + "', clone_mode = 'remote_clone')");
            assertThat(runner.execute("SELECT text FROM git_nowork.remote_dyn.files WHERE path = 'f.txt'").getOnlyValue())
                    .isEqualTo("remote\n");
        }

        // When shared-managed-storage=true with a shared cache directory, remote workers CAN read managed repos
        Path sharedCache = localTemp.resolve("shared-cache");
        Session sharedSession = testSessionBuilder()
                .setCatalog("git_shared")
                .setSchema("default")
                .build();
        try (DistributedQueryRunner runner = DistributedQueryRunner.builder(sharedSession)
                .setWorkerCount(1)
                .addCoordinatorProperty("node-scheduler.include-coordinator", "false")
                .build()) {
            runner.installPlugin(new GitPlugin());
            runner.createCatalog("git_shared", "git", Map.of(
                    "git.url", remote.toUri().toString(),
                    "git.allowed-schemes", "file",
                    "git.allow-writes", "true",
                    "git.writable", "true",
                    "git.allow-protected-branch-writes", "true",
                    "git.shared-managed-storage", "true",
                    "git.cache-directory", sharedCache.toString()));

            runner.execute("CREATE SCHEMA git_shared.shared_managed");
            runner.execute(
                    Session.builder(sharedSession)
                            .setCatalogSessionProperty("git_shared", "create_branch_if_missing", "true")
                            .build(),
                    "CALL git_shared.system.commit_file('shared_managed', 'main', 'shared.txt', 'ok\n', 'Init')");
            assertThat(runner.execute("SELECT text FROM git_shared.shared_managed.files WHERE path = 'shared.txt'").getOnlyValue())
                    .isEqualTo("ok\n");
        }
    }

    private static Path createBareRepoWithFile(Path barePath, String filePath, String content)
            throws Exception
    {
        Path workDir = Files.createTempDirectory("trino-git-work-");
        try (Git _ = Git.init().setBare(true).setInitialBranch("main").setDirectory(barePath.toFile()).call();
                Git work = Git.init().setInitialBranch("main").setDirectory(workDir.toFile()).call()) {
            Path target = workDir.resolve(filePath);
            Files.createDirectories(target.getParent());
            Files.writeString(target, content);
            work.add().addFilepattern(filePath).call();
            work.commit().setAuthor("Test", "test@example.com").setCommitter("Test", "test@example.com").setMessage("Init").call();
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

    private static final class IsolatedNodeCacheGitPlugin
            implements Plugin
    {
        private final Path cacheRoot;

        private IsolatedNodeCacheGitPlugin(Path cacheRoot)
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
                    Map<String, String> perNodeConfig = new HashMap<>(config);
                    Path nodeCache = cacheRoot.resolve(context.getCurrentNode().getNodeIdentifier());
                    perNodeConfig.put("git.cache-directory", nodeCache.toString());
                    return delegate.create(catalogName, perNodeConfig, context);
                }
            });
        }
    }
}
