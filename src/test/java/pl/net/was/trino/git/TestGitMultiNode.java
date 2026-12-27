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
import org.eclipse.jgit.lib.CommitBuilder;
import org.eclipse.jgit.lib.ObjectId;
import org.eclipse.jgit.lib.ObjectInserter;
import org.eclipse.jgit.lib.PersonIdent;
import org.eclipse.jgit.lib.RefUpdate;
import org.eclipse.jgit.revwalk.RevCommit;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Stream;

import static com.google.common.io.MoreFiles.deleteRecursively;
import static com.google.common.io.RecursiveDeleteOption.ALLOW_INSECURE;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static org.assertj.core.api.Assertions.assertThat;

public class TestGitMultiNode
        extends AbstractTestQueryFramework
{
    private static final String CONNECTOR_NAME = "git_isolated";

    private final Map<String, String> workerFetchIntervalOverrides = new ConcurrentHashMap<>();
    private Path cacheRoot;
    private TestingGitRepository repository;

    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        cacheRoot = Files.createTempDirectory("trino-git-multinode-cache-");
        closeAfterClass(() -> deleteRecursively(cacheRoot, ALLOW_INSECURE));
        repository = closeAfterClass(new TestingGitRepository());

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
            queryRunner.installPlugin(new PerNodeCacheGitPlugin(cacheRoot, workerFetchIntervalOverrides));
            queryRunner.createCatalog("git", CONNECTOR_NAME, Map.of(
                    "git.url", repository.getUri().toString(),
                    "git.allowed-schemes", "file",
                    "git.commits-per-split", "3"));
            return queryRunner;
        }
        catch (Throwable t) {
            queryRunner.close();
            throw t;
        }
    }

    @Test
    public void testIndependentCoordinatorAndWorkerClones()
            throws IOException
    {
        assertThat(query("SELECT count(*) FROM git.default.commits")).matches("VALUES BIGINT '8'");
        assertThat(query("SELECT count(*) FROM git.default.branches")).matches("VALUES BIGINT '3'");
        assertThat(query("SELECT count(*) FROM git.default.tags")).matches("VALUES BIGINT '2'");
        assertThat(query("SELECT count(*) FROM git.default.trees")).matches("VALUES BIGINT '39'");
        assertThat(query("SELECT count(*) FROM git.default.objects")).matches("VALUES BIGINT '7'");
        assertThat(query("SELECT count(*) FROM git.default.diff_stats")).matches("VALUES BIGINT '10'");
        assertThat(query("SELECT count(*) FROM git.default.idents")).matches("VALUES BIGINT '3'");
        assertThat(query("SELECT count(*) FROM git.default.commit_stats")).matches("VALUES BIGINT '8'");

        Path coordinatorCache = cacheRoot.resolve("git").resolve("coordinator");
        assertThat(countSubdirectories(coordinatorCache)).isEqualTo(1);

        // with default split affinity and cache-preferred-hosts-count=1, all splits route to a single worker
        List<Path> workerCaches = findWorkerCaches(cacheRoot.resolve("git"));
        assertThat(workerCaches).hasSize(1);
        assertThat(countSubdirectories(workerCaches.getFirst())).isEqualTo(1);
    }

    @Test
    public void testWorkerFetchesMissingCoordinatorPinnedCommit()
            throws Exception
    {
        try (TestingGitRepository upstream = new TestingGitRepository()) {
            // coordinator fetches every query while workers cache for 1h, so workers must fetch missing pinned commits on demand
            workerFetchIntervalOverrides.put("git_pinned", "1h");
            getQueryRunner().createCatalog("git_pinned", CONNECTOR_NAME, Map.of(
                    "git.url", upstream.getUri().toString(),
                    "git.allowed-schemes", "file",
                    "git.fetch-interval", "0s",
                    "git.commits-per-split", "2"));

            String mainBranch = "SELECT object_id FROM git_pinned.default.branches WHERE name = 'refs/heads/main'";
            assertThat(query(mainBranch))
                    .matches("VALUES VARCHAR '%s'".formatted(upstream.getEmptyCommit().getName()));

            // exercise the explicit commit-id fetch path first before any ref-based scan warms the worker
            RevCommit explicitFetchCommit = upstream.addEmptyCommit("Fetched via explicit commit id");
            assertThat(query("SELECT message FROM git_pinned.default.commits WHERE object_id = '%s'".formatted(explicitFetchCommit.getName())))
                    .matches("VALUES VARCHAR 'Fetched via explicit commit id'");

            // exercise the pinned-ref fetch path independently with a second unseen commit
            RevCommit pinnedRefCommit = upstream.addEmptyCommit("Fetched via pinned ref snapshot");
            assertThat(query(mainBranch))
                    .matches("VALUES VARCHAR '%s'".formatted(pinnedRefCommit.getName()));
        }
    }

    @Test
    public void testRefreshPropagatesAcrossNodesIncludingForcePush()
            throws Exception
    {
        try (TestingGitRepository upstream = new TestingGitRepository()) {
            getQueryRunner().createCatalog("git_refresh_multi", CONNECTOR_NAME, Map.of(
                    "git.url", upstream.getUri().toString(),
                    "git.allowed-schemes", "file",
                    "git.fetch-interval", "1h"));

            String mainBranch = "SELECT object_id FROM git_refresh_multi.default.branches WHERE name = 'refs/heads/main'";
            RevCommit initialTip = upstream.getEmptyCommit();
            assertThat(query(mainBranch)).matches("VALUES VARCHAR '%s'".formatted(initialTip.getName()));

            RevCommit advancedTip = upstream.addEmptyCommit("New upstream commit");
            assertThat(query(mainBranch)).matches("VALUES VARCHAR '%s'".formatted(initialTip.getName()));

            assertUpdate("CALL git_refresh_multi.system.refresh()");
            assertThat(query(mainBranch)).matches("VALUES VARCHAR '%s'".formatted(advancedTip.getName()));

            // force-push main to a brand-new divergent commit unseen by the workers and verify refresh updates query-visible state and worker fetches
            ObjectId forcePushedCommitId;
            try (Git source = Git.open(Path.of(upstream.getUri()).toFile());
                    ObjectInserter inserter = source.getRepository().newObjectInserter()) {
                PersonIdent ident = new PersonIdent("Alice", "alice@example.com", Instant.parse("2024-07-01T10:00:00Z"), ZoneOffset.UTC);
                CommitBuilder builder = new CommitBuilder();
                builder.setTreeId(upstream.getInitialCommit().getTree());
                builder.setParentId(upstream.getInitialCommit());
                builder.setAuthor(ident);
                builder.setCommitter(ident);
                builder.setMessage("Divergent force-pushed commit");
                forcePushedCommitId = inserter.insert(builder);
                inserter.flush();

                RefUpdate reset = source.getRepository().updateRef("refs/heads/main");
                reset.setNewObjectId(forcePushedCommitId);
                reset.setForceUpdate(true);
                assertThat(reset.forceUpdate()).isEqualTo(RefUpdate.Result.FORCED);
            }
            assertUpdate("CALL git_refresh_multi.system.refresh('default')");
            assertThat(query("SELECT message FROM git_refresh_multi.default.commits WHERE object_id = '%s'".formatted(forcePushedCommitId.name())))
                    .matches("VALUES VARCHAR 'Divergent force-pushed commit'");
            assertThat(query(mainBranch))
                    .matches("VALUES VARCHAR '%s'".formatted(forcePushedCommitId.name()));
            assertThat(query("SELECT count(*) FROM git_refresh_multi.default.commits WHERE object_id = '%s'".formatted(advancedTip.getName())))
                    .matches("VALUES BIGINT '0'");
        }
    }

    @Test
    public void testSplitAffinityDisabledMultiNode()
            throws IOException
    {
        getQueryRunner().createCatalog("git_no_affinity", CONNECTOR_NAME, Map.of(
                "git.url", repository.getUri().toString(),
                "git.allowed-schemes", "file",
                "git.split-affinity", "false",
                "git.commits-per-split", "1"));

        assertThat(query("SELECT count(*) FROM git_no_affinity.default.commits")).matches("VALUES BIGINT '8'");
        assertThat(query("SELECT count(*) FROM git_no_affinity.default.branches")).matches("VALUES BIGINT '3'");
        assertThat(query("SELECT count(*) FROM git_no_affinity.default.trees")).matches("VALUES BIGINT '39'");

        // with affinity disabled and 1 commit per split, splits spread across both workers
        List<Path> workerCaches = findWorkerCaches(cacheRoot.resolve("git_no_affinity"));
        assertThat(workerCaches).hasSize(2);
        assertThat(workerCaches).allSatisfy(cache -> assertThat(countSubdirectories(cache)).isEqualTo(1));
    }

    private static long countSubdirectories(Path directory)
            throws IOException
    {
        if (!Files.isDirectory(directory)) {
            return 0;
        }
        try (Stream<Path> entries = Files.list(directory)) {
            return entries.filter(Files::isDirectory).count();
        }
    }

    private static List<Path> findWorkerCaches(Path catalogCacheRoot)
            throws IOException
    {
        try (Stream<Path> entries = Files.list(catalogCacheRoot)) {
            return entries
                    .filter(Files::isDirectory)
                    .filter(path -> path.getFileName().toString().startsWith("worker-"))
                    .toList();
        }
    }

    private static final class PerNodeCacheGitPlugin
            implements Plugin
    {
        private final Path cacheRoot;
        private final Map<String, String> workerFetchIntervalOverrides;

        private PerNodeCacheGitPlugin(Path cacheRoot, Map<String, String> workerFetchIntervalOverrides)
        {
            this.cacheRoot = cacheRoot;
            this.workerFetchIntervalOverrides = workerFetchIntervalOverrides;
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
                    return CONNECTOR_NAME;
                }

                @Override
                public Connector create(String catalogName, Map<String, String> config, ConnectorContext context)
                {
                    boolean coordinator = context.getCurrentNode().isCoordinator();
                    String nodeDir = coordinator ? "coordinator" : "worker-" + context.getCurrentNode().getNodeIdentifier();
                    Map<String, String> nodeConfig = new HashMap<>(config);
                    nodeConfig.put("git.cache-directory", cacheRoot.resolve(catalogName).resolve(nodeDir).toString());
                    if (!coordinator && workerFetchIntervalOverrides.containsKey(catalogName)) {
                        nodeConfig.put("git.fetch-interval", workerFetchIntervalOverrides.get(catalogName));
                    }
                    return delegate.create(catalogName, nodeConfig, context);
                }
            });
        }
    }
}
