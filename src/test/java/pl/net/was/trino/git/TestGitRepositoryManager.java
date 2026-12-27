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

import com.sun.net.httpserver.HttpServer;
import io.airlift.units.Duration;
import org.eclipse.jgit.api.Git;
import org.eclipse.jgit.lib.Repository;
import org.eclipse.jgit.revwalk.RevCommit;
import org.eclipse.jgit.revwalk.RevWalk;
import org.eclipse.jgit.transport.CredentialItem;
import org.eclipse.jgit.transport.URIish;
import org.eclipse.jgit.transport.UsernamePasswordCredentialsProvider;
import org.eclipse.jgit.util.FS;
import org.eclipse.jgit.util.SystemReader;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;

import static com.google.common.io.MoreFiles.deleteRecursively;
import static com.google.common.io.RecursiveDeleteOption.ALLOW_INSECURE;
import static io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy;
import static java.util.concurrent.Executors.newFixedThreadPool;
import static java.util.concurrent.TimeUnit.HOURS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.eclipse.jgit.lib.Constants.HEAD;
import static pl.net.was.trino.git.GitErrorCode.GIT_AUTHENTICATION_ERROR;
import static pl.net.was.trino.git.GitErrorCode.GIT_CLONE_ERROR;
import static pl.net.was.trino.git.GitErrorCode.GIT_FETCH_ERROR;
import static pl.net.was.trino.git.GitErrorCode.GIT_OPEN_ERROR;
import static pl.net.was.trino.git.GitErrorCode.GIT_REPOSITORY_NOT_FOUND;

public class TestGitRepositoryManager
{
    @Test
    public void testCloneMissingRepository(@TempDir Path tempDir)
    {
        GitRepositoryManager repositoryManager = new GitRepositoryManager(new GitConfig()
                .setUrl(URI.create("file:///nonexistent/trino-git/repo"))
                .setCacheDirectory(tempDir.resolve("cache").toFile()));
        try {
            assertTrinoExceptionThrownBy(() -> repositoryManager.getRepository("default", Snapshot.latest(0)))
                    .hasErrorCode(GIT_REPOSITORY_NOT_FOUND)
                    .hasMessage("Failed to clone file:///nonexistent/trino-git/repo: repository not found");
        }
        finally {
            repositoryManager.close();
        }
    }

    @Test
    public void testFetchRemovedRepository(@TempDir Path tempDir)
            throws Exception
    {
        Path source = tempDir.resolve("source");
        Git.init().setDirectory(source.toFile()).call().close();
        URI url = source.toUri();
        GitRepositoryManager repositoryManager = new GitRepositoryManager(new GitConfig()
                .setUrl(url)
                .setFetchInterval(new Duration(0, SECONDS))
                .setCacheDirectory(tempDir.resolve("cache").toFile()));
        try {
            repositoryManager.getRepository("default", Snapshot.latest(0)).close();

            deleteRecursively(source, ALLOW_INSECURE);
            assertTrinoExceptionThrownBy(() -> repositoryManager.getRepository("default", Snapshot.latest(0)))
                    .hasErrorCode(GIT_REPOSITORY_NOT_FOUND)
                    .hasMessage("Failed to fetch %s: repository not found".formatted(url));
        }
        finally {
            repositoryManager.close();
        }
    }

    @Test
    public void testAuthenticationFailure(@TempDir Path tempDir)
            throws Exception
    {
        HttpServer server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        server.createContext("/", exchange -> {
            exchange.getResponseHeaders().add("WWW-Authenticate", "Basic realm=\"git\"");
            exchange.sendResponseHeaders(401, -1);
            exchange.close();
        });
        server.start();
        try {
            URI url = URI.create("http://localhost:%d/repo.git".formatted(server.getAddress().getPort()));
            for (GitConfig config : List.of(
                    new GitConfig(),
                    new GitConfig().setUsername("user").setPassword("wrong"))) {
                GitRepositoryManager repositoryManager = new GitRepositoryManager(config
                        .setUrl(url)
                        .setCacheDirectory(tempDir.resolve("cache").toFile()));
                try {
                    assertTrinoExceptionThrownBy(() -> repositoryManager.getRepository("default", Snapshot.latest(0)))
                            .hasErrorCode(GIT_AUTHENTICATION_ERROR)
                            .hasMessage("Failed to clone %s: authentication failed, check git.username and git.password".formatted(url));
                }
                finally {
                    repositoryManager.close();
                }
            }
        }
        finally {
            server.stop(0);
        }
    }

    @Test
    public void testCredentialsAreNotStored(@TempDir Path tempDir)
            throws Exception
    {
        URI url = TestGitClient.setupRepo(tempDir.resolve("source"));

        GitRepositoryManager repositoryManager = new GitRepositoryManager(new GitConfig()
                .setUrl(url)
                .setUsername("user")
                .setPassword("secret-password")
                .setCacheDirectory(tempDir.resolve("cache").toFile()));
        try (Git repo = repositoryManager.getRepository("default", Snapshot.latest(0))) {
            Path config = repo.getRepository().getDirectory().toPath().resolve("config");
            assertThat(Files.readString(config))
                    .contains(url.toString())
                    .doesNotContain("secret-password");
        }
        finally {
            repositoryManager.close();
        }
    }

    @Test
    public void testCacheDirectoryAccessibleByOthers(@TempDir Path tempDir)
            throws IOException
    {
        Path cacheDirectory = Files.createDirectory(tempDir.resolve("cache"), PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rwxr-x---")));
        GitRepositoryManager repositoryManager = new GitRepositoryManager(new GitConfig()
                .setUrl(URI.create("file:///nonexistent/trino-git/repo"))
                .setCacheDirectory(cacheDirectory.toFile()));
        try {
            assertTrinoExceptionThrownBy(() -> repositoryManager.getRepository("default", Snapshot.latest(0)))
                    .hasErrorCode(GIT_OPEN_ERROR)
                    .hasMessageContaining("must be accessible only by its owner");
        }
        finally {
            repositoryManager.close();
        }
    }

    @Test
    public void testCacheDirectoryCreatedForOwnerOnly(@TempDir Path tempDir)
            throws IOException
    {
        Path cacheDirectory = tempDir.resolve("cache");
        GitRepositoryManager.getLocalPath(cacheDirectory, URI.create("https://example.com/repo.git"));
        assertThat(Files.getPosixFilePermissions(cacheDirectory)).isEqualTo(PosixFilePermissions.fromString("rwx------"));
    }

    @Test
    public void testCacheDirectorySymlinkRejected(@TempDir Path tempDir)
            throws IOException
    {
        Path target = Files.createDirectory(tempDir.resolve("target"), PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rwx------")));
        Path symlink = Files.createSymbolicLink(tempDir.resolve("symlink-cache"), target);
        GitRepositoryManager repositoryManager = new GitRepositoryManager(new GitConfig()
                .setUrl(URI.create("file:///nonexistent/trino-git/repo"))
                .setCacheDirectory(symlink.toFile()));
        try {
            assertTrinoExceptionThrownBy(() -> repositoryManager.getRepository("default", Snapshot.latest(0)))
                    .hasErrorCode(GIT_OPEN_ERROR)
                    .hasMessageContaining("symbolic link");
        }
        finally {
            repositoryManager.close();
        }
    }

    @Test
    public void testCredentialsScopedToTargetHost()
            throws Exception
    {
        UsernamePasswordCredentialsProvider delegate = new UsernamePasswordCredentialsProvider("user", "secret");
        GitRepositoryManager.HostScopedCredentialsProvider scoped = new GitRepositoryManager.HostScopedCredentialsProvider(
                URI.create("https://git.example.com/org/repo.git"),
                delegate);
        CredentialItem.Username username = new CredentialItem.Username();
        CredentialItem.Password password = new CredentialItem.Password();

        assertThat(scoped.get(new URIish("https://git.example.com:443/org/repo.git"), username, password)).isTrue();
        assertThat(username.getValue()).isEqualTo("user");
        assertThat(new String(password.getValue())).isEqualTo("secret");

        CredentialItem.Username otherUser = new CredentialItem.Username();
        CredentialItem.Password otherPass = new CredentialItem.Password();
        assertThat(scoped.get(new URIish("https://evil.example.org/org/repo.git"), otherUser, otherPass)).isFalse();
        assertThat(otherUser.getValue()).isNull();
        assertThat(otherPass.getValue()).isNull();
        assertThat(scoped.get(new URIish("http://git.example.com/org/repo.git"), otherUser, otherPass)).isFalse();
    }

    @Test
    public void testConcurrentClones(@TempDir Path tempDir)
            throws Exception
    {
        URI url = TestGitClient.setupRepo(tempDir.resolve("source"));
        Path cacheDirectory = tempDir.resolve("cache");

        int threads = 16;
        ExecutorService executor = newFixedThreadPool(threads);
        try {
            CyclicBarrier barrier = new CyclicBarrier(threads);
            List<Future<Long>> commitCounts = new ArrayList<>();
            for (int i = 0; i < threads; i++) {
                commitCounts.add(executor.submit(() -> {
                    // separate instances, like separate catalogs using the same repository
                    GitRepositoryManager repositoryManager = new GitRepositoryManager(new GitConfig()
                            .setUrl(url)
                            .setCacheDirectory(cacheDirectory.toFile()));
                    try {
                        barrier.await();
                        try (Git repo = repositoryManager.getRepository("default", Snapshot.latest(0))) {
                            return countCommits(repo.getRepository());
                        }
                    }
                    finally {
                        repositoryManager.close();
                    }
                }));
            }
            for (Future<Long> commitCount : commitCounts) {
                assertThat(commitCount.get()).isEqualTo(2);
            }
        }
        finally {
            executor.shutdownNow();
        }
    }

    @Test
    public void testReplacesIncompleteClone(@TempDir Path tempDir)
            throws Exception
    {
        URI url = TestGitClient.setupRepo(tempDir.resolve("source"));
        Path cacheDirectory = tempDir.resolve("cache");
        Path clone = GitRepositoryManager.getLocalPath(cacheDirectory, url);
        Files.createDirectories(clone.resolve(".git"));

        GitRepositoryManager repositoryManager = new GitRepositoryManager(new GitConfig()
                .setUrl(url)
                .setCacheDirectory(cacheDirectory.toFile()));
        try (Git repo = repositoryManager.getRepository("default", Snapshot.latest(0))) {
            assertThat(countCommits(repo.getRepository())).isEqualTo(2);
        }
        finally {
            repositoryManager.close();
        }
    }

    @Test
    public void testReplacesCloneOfAnotherRepository(@TempDir Path tempDir)
            throws Exception
    {
        URI url = TestGitClient.setupRepo(tempDir.resolve("source"));
        Path cacheDirectory = tempDir.resolve("cache");
        Path clone = GitRepositoryManager.getLocalPath(cacheDirectory, url);
        Git.init().setDirectory(clone.toFile()).call().close();

        GitRepositoryManager repositoryManager = new GitRepositoryManager(new GitConfig()
                .setUrl(url)
                .setCacheDirectory(cacheDirectory.toFile()));
        try (Git repo = repositoryManager.getRepository("default", Snapshot.latest(0))) {
            assertThat(countCommits(repo.getRepository())).isEqualTo(2);
        }
        finally {
            repositoryManager.close();
        }
    }

    @Test
    public void testFollowsRemoteBranches(@TempDir Path tempDir)
            throws Exception
    {
        URI url = TestGitClient.setupRepo(tempDir.resolve("source"));
        GitRepositoryManager repositoryManager = new GitRepositoryManager(new GitConfig()
                .setUrl(url)
                .setFetchInterval(new Duration(0, SECONDS))
                .setCacheDirectory(tempDir.resolve("cache").toFile()));
        try {
            repositoryManager.getRepository("default", Snapshot.latest(0)).close();

            try (Git source = Git.open(Path.of(url).toFile())) {
                RevCommit commit = source.commit().setMessage("New commit").setAllowEmpty(true).setSign(false).call();
                source.branchCreate().setName("feature").call();
                source.getRepository().updateRef(HEAD).link("refs/heads/feature");

                try (Git repo = repositoryManager.getRepository("default", Snapshot.latest(0))) {
                    assertThat(repo.getRepository().exactRef("refs/heads/master").getObjectId()).isEqualTo(commit.getId());
                    assertThat(repo.getRepository().exactRef("refs/heads/feature").getObjectId()).isEqualTo(commit.getId());
                    assertThat(repo.getRepository().exactRef(HEAD).getTarget().getName()).isEqualTo("refs/heads/feature");
                    assertThat(repo.getRepository().getRefDatabase().getRefsByPrefix("refs/remotes/")).isEmpty();
                }

                source.getRepository().updateRef(HEAD).link("refs/heads/master");
                source.branchDelete().setBranchNames("feature").setForce(true).call();
                try (Git repo = repositoryManager.getRepository("default", Snapshot.latest(0))) {
                    assertThat(repo.getRepository().exactRef("refs/heads/feature")).isNull();
                    assertThat(repo.getRepository().exactRef(HEAD).getTarget().getName()).isEqualTo("refs/heads/master");
                }
            }
        }
        finally {
            repositoryManager.close();
        }
    }

    @Test
    public void testFetchInterval(@TempDir Path tempDir)
            throws Exception
    {
        Path source = tempDir.resolve("source");
        try (Git git = Git.init().setDirectory(source.toFile()).setInitialBranch("main").call()) {
            RevCommit first = git.commit().setMessage("first").setAllowEmpty(true).setSign(false).call();
            GitConfig config = new GitConfig()
                    .setUrl(source.toUri())
                    .setCacheDirectory(tempDir.resolve("cache").toFile());
            GitRepositoryManager cachingManager = new GitRepositoryManager(config.setFetchInterval(new Duration(1, HOURS)));
            try {
                Repository repository = cachingManager.getRepository("default", Snapshot.latest(0)).getRepository();
                assertThat(repository.resolve("refs/heads/main")).isEqualTo(first);

                RevCommit second = git.commit().setMessage("second").setAllowEmpty(true).setSign(false).call();
                // the open repository is reused, and not fetched again
                assertThat(cachingManager.getRepository("default", Snapshot.latest(0)).getRepository()).isSameAs(repository);
                assertThat(repository.resolve("refs/heads/main")).isEqualTo(first);

                GitRepositoryManager fetchingManager = new GitRepositoryManager(config.setFetchInterval(new Duration(0, SECONDS)));
                try {
                    assertThat(fetchingManager.getRepository("default", Snapshot.latest(0)).getRepository().resolve("refs/heads/main")).isEqualTo(second);
                    // pinned snapshots already present locally must not trigger redundant fetches even with fetch-interval=0s
                    Snapshot pinned = new Snapshot(0, Optional.of(Map.of("refs/heads/main", second.getName())));
                    deleteRecursively(source, ALLOW_INSECURE);
                    assertThat(fetchingManager.getRepository("default", pinned).getRepository().resolve("refs/heads/main")).isEqualTo(second);
                }
                finally {
                    fetchingManager.close();
                }
            }
            finally {
                cachingManager.close();
            }
        }
    }

    @Test
    public void testSharedRepositoryHandleAcrossAliasedSchemas(@TempDir Path tempDir)
            throws Exception
    {
        Path source = tempDir.resolve("source");
        try (Git git = Git.init().setDirectory(source.toFile()).setInitialBranch("main").call()) {
            git.commit().setMessage("first").setAllowEmpty(true).setSign(false).call();
        }
        GitRepositoryManager repositoryManager = new GitRepositoryManager(new GitConfig()
                .setUrl(source.toUri())
                .setRepositories(List.of("alias=" + source.toUri()))
                .setCacheDirectory(tempDir.resolve("cache").toFile())
                .setFetchInterval(new Duration(1, HOURS)));
        try {
            Repository first = repositoryManager.getRepository("default", Snapshot.latest(0)).getRepository();
            Repository second = repositoryManager.getRepository("alias", Snapshot.latest(0)).getRepository();
            assertThat(second).isSameAs(first);
        }
        finally {
            repositoryManager.close();
        }
    }

    @Test
    public void testClonesSingleSlashFileUriAndIsolatedConfigSave(@TempDir Path tempDir)
            throws Exception
    {
        Path source = tempDir.resolve("source.git");
        try (Git git = Git.init().setDirectory(source.toFile()).setInitialBranch("main").call()) {
            git.commit().setMessage("first").setAllowEmpty(true).setSign(false).call();
        }
        // File.toURI() produces file:/path (single slash), which JGit URIish normalizes to file:///path
        URI fileUri = source.toFile().toURI();
        GitRepositoryManager repositoryManager = new GitRepositoryManager(new GitConfig()
                .setUrl(fileUri)
                .setCacheDirectory(tempDir.resolve("cache").toFile()));
        try {
            assertThat(countCommits(repositoryManager.getRepository("default", Snapshot.latest(0)).getRepository())).isEqualTo(1);
            // saving the isolated JGit config must be a no-op instead of failing with NPE
            SystemReader.getInstance().openJGitConfig(null, FS.DETECTED).save();
        }
        finally {
            repositoryManager.close();
        }
    }

    @Test
    public void testFetchesDetachedOnlyHeadCommit(@TempDir Path tempDir)
            throws Exception
    {
        Path source = tempDir.resolve("source");
        RevCommit detachedCommit;
        try (Git git = Git.init().setDirectory(source.toFile()).setInitialBranch("main").call()) {
            RevCommit base = git.commit().setMessage("base").setAllowEmpty(true).setSign(false).call();
            git.checkout().setName(base.getName()).call();
            // commit reachable exclusively from detached HEAD, not any branch or tag
            detachedCommit = git.commit().setMessage("detached-only").setAllowEmpty(true).setSign(false).call();
        }
        GitRepositoryManager repositoryManager = new GitRepositoryManager(new GitConfig()
                .setUrl(source.toUri())
                .setCacheDirectory(tempDir.resolve("cache").toFile()));
        try {
            Repository repo = repositoryManager.getRepository("default", Snapshot.latest(0)).getRepository();
            assertThat(repo.exactRef(HEAD).isSymbolic()).isFalse();
            assertThat(repo.exactRef(HEAD).getObjectId()).isEqualTo(detachedCommit.getId());
            assertThat(repo.getObjectDatabase().has(detachedCommit)).isTrue();
        }
        finally {
            repositoryManager.close();
        }

        // transitioning remote from detached HEAD to an unborn branch clears stale local HEAD
        try (Git git = Git.open(source.toFile())) {
            git.getRepository().updateRef(HEAD).link("refs/heads/unborn");
        }
        GitRepositoryManager refreshed = new GitRepositoryManager(new GitConfig()
                .setUrl(source.toUri())
                .setCacheDirectory(tempDir.resolve("cache").toFile())
                .setFetchInterval(new Duration(0, SECONDS)));
        try {
            Repository repo = refreshed.getRepository("default", Snapshot.latest(0)).getRepository();
            assertThat(repo.exactRef(HEAD).getObjectId()).isNull();
        }
        finally {
            refreshed.close();
        }
    }

    @Test
    public void testFailsWhenRequiredPinnedObjectMissingAfterFetch(@TempDir Path tempDir)
            throws Exception
    {
        Path source = tempDir.resolve("source");
        try (Git git = Git.init().setDirectory(source.toFile()).setInitialBranch("main").call()) {
            git.commit().setMessage("first").setAllowEmpty(true).setSign(false).call();
        }
        GitRepositoryManager worker = new GitRepositoryManager(new GitConfig()
                .setUrl(source.toUri())
                .setCacheDirectory(tempDir.resolve("worker").toFile()));
        try {
            String vanishedCommitId = "0123456789abcdef0123456789abcdef01234567";
            assertTrinoExceptionThrownBy(() -> worker.getRepository("default", Snapshot.latest(0), Optional.of(List.of(vanishedCommitId))))
                    .hasErrorCode(GIT_FETCH_ERROR)
                    .hasMessageContaining("not available after fetch");
        }
        finally {
            worker.close();
        }
    }

    @Test
    public void testColdManagerReusesDiskCacheForPinnedSnapshot(@TempDir Path tempDir)
            throws Exception
    {
        Path source = tempDir.resolve("source");
        RevCommit commit;
        try (Git git = Git.init().setDirectory(source.toFile()).setInitialBranch("main").call()) {
            commit = git.commit().setMessage("first").setAllowEmpty(true).setSign(false).call();
        }
        Path cacheDir = tempDir.resolve("cache");
        GitConfig config = new GitConfig()
                .setUrl(source.toUri())
                .setCacheDirectory(cacheDir.toFile());
        GitRepositoryManager warm = new GitRepositoryManager(config);
        try {
            warm.getRepository("default", Snapshot.latest(0));
        }
        finally {
            warm.close();
        }

        // delete upstream; a cold manager should satisfy pinned commits from the existing disk cache without fetching
        deleteRecursively(source, ALLOW_INSECURE);
        GitRepositoryManager cold = new GitRepositoryManager(config);
        try {
            Repository repo = cold.getRepository("default", Snapshot.latest(0), Optional.of(List.of(commit.getName()))).getRepository();
            assertThat(repo.getObjectDatabase().has(commit)).isTrue();
        }
        finally {
            cold.close();
        }
        assertTrinoExceptionThrownBy(() -> cold.getRepository("default", Snapshot.latest(0)))
                .hasErrorCode(GIT_OPEN_ERROR)
                .hasMessageContaining("closed");
    }

    @Test
    public void testCloneServerErrorReturnsGitCloneError(@TempDir Path tempDir)
            throws Exception
    {
        AtomicInteger requests = new AtomicInteger();
        HttpServer server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        server.createContext("/", exchange -> {
            requests.incrementAndGet();
            exchange.sendResponseHeaders(500, -1);
            exchange.close();
        });
        server.start();
        try {
            URI url = URI.create("http://localhost:%d/repo.git".formatted(server.getAddress().getPort()));
            GitRepositoryManager repositoryManager = new GitRepositoryManager(new GitConfig()
                    .setUrl(url)
                    .setCacheDirectory(tempDir.resolve("cache").toFile()));
            try {
                assertTrinoExceptionThrownBy(() -> repositoryManager.getRepository("default", Snapshot.latest(0)))
                        .hasErrorCode(GIT_CLONE_ERROR)
                        .hasMessageContaining("Failed to clone");
                assertThat(requests.get()).isGreaterThan(0);
            }
            finally {
                repositoryManager.close();
            }
        }
        finally {
            server.stop(0);
        }
    }

    @Test
    public void testDiskReusedCloneFetchesMissingPinnedRefAlongsideExistingRequiredCommitId(@TempDir Path tempDir)
            throws Exception
    {
        Path cacheDir = tempDir.resolve("cache-pinned-reuse");
        try (TestingGitRepository upstream = new TestingGitRepository()) {
            GitConfig config = new GitConfig()
                    .setUrl(upstream.getUri())
                    .setAllowedSchemes(Set.of("file"))
                    .setFetchInterval(Duration.valueOf("1h"))
                    .setCacheDirectory(cacheDir.toFile());

            String oldCommitId = upstream.getInitialCommit().getName();
            // warm disk clone with initial commits, then close manager to simulate worker restart
            GitRepositoryManager first = new GitRepositoryManager(config);
            try {
                first.getRepository("default", Snapshot.latest(0));
            }
            finally {
                first.close();
            }

            // advance upstream so a new pinned snapshot contains a ref tip absent from the disk clone
            RevCommit newTip = upstream.addEmptyCommit("New tip after worker restart");
            Snapshot newerSnapshot = Snapshot.pinned(1, Map.of("refs/heads/main", newTip.getName()), Map.of("HEAD", "refs/heads/main"));

            // passing both oldCommitId (already local) and newerSnapshot (contains unseen ref tip) must fetch instead of failing validation
            GitRepositoryManager restarted = new GitRepositoryManager(config);
            try {
                Git repo = restarted.getRepository("default", newerSnapshot, Optional.of(List.of(oldCommitId)));
                assertThat(repo.getRepository().getObjectDatabase().has(newTip)).isTrue();
            }
            finally {
                restarted.close();
            }
        }
    }

    private static long countCommits(Repository repository)
            throws IOException
    {
        try (RevWalk revWalk = new RevWalk(repository)) {
            long count = 0;
            var commits = CommitWalks.walkCommits(revWalk, repository.getRefDatabase().getRefs(), Optional.empty());
            while (commits.hasNext()) {
                commits.next();
                count++;
            }
            return count;
        }
    }
}
