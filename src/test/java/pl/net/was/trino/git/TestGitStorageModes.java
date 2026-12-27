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

import io.airlift.units.Duration;
import org.eclipse.jgit.api.Git;
import org.eclipse.jgit.api.ResetCommand;
import org.eclipse.jgit.lib.Repository;
import org.eclipse.jgit.lib.StoredConfig;
import org.eclipse.jgit.revwalk.RevCommit;
import org.eclipse.jgit.revwalk.RevWalk;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.List;
import java.util.Optional;
import java.util.Set;

import static com.google.common.io.MoreFiles.deleteRecursively;
import static com.google.common.io.RecursiveDeleteOption.ALLOW_INSECURE;
import static io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static pl.net.was.trino.git.GitErrorCode.GIT_FETCH_ERROR;
import static pl.net.was.trino.git.GitErrorCode.GIT_OPEN_ERROR;
import static pl.net.was.trino.git.GitErrorCode.GIT_REPOSITORY_NOT_FOUND;

public class TestGitStorageModes
{
    @Test
    public void testLocalDirectWorkTreeBareReadOnlyAndMonotonicRevision(@TempDir Path tempDir)
            throws Exception
    {
        GitRepositoryManager.isolateFromHostGitConfig();
        Path workTree = tempDir.resolve("worktree");
        RevCommit first;
        try (Git git = Git.init().setDirectory(workTree.toFile()).setInitialBranch("main").call()) {
            Files.writeString(workTree.resolve("README.md"), "hello\n");
            git.add().addFilepattern("README.md").call();
            first = git.commit().setMessage("first").setSign(false).call();
        }
        byte[] configBefore = Files.readAllBytes(workTree.resolve(".git/config"));

        Path bareRepo = tempDir.resolve("bare.git");
        try (Git cloned = Git.cloneRepository()
                .setURI(workTree.toUri().toString())
                .setDirectory(bareRepo.toFile())
                .setBare(true)
                .call()) {
            assertThat(cloned.getRepository().isBare()).isTrue();
        }

        // make bareRepo read-only to verify local_direct performs no writes inside the target repo
        boolean isPosix = bareRepo.getFileSystem().supportedFileAttributeViews().contains("posix");
        if (isPosix) {
            Files.setPosixFilePermissions(bareRepo, PosixFilePermissions.fromString("r-xr-xr-x"));
        }

        Path emptyCache = tempDir.resolve("unused-cache");
        GitRepositoryManager manager = new GitRepositoryManager(new GitConfig()
                .setUrl(workTree.toUri())
                .setRepositories(List.of("bare=" + bareRepo.toUri()))
                .setAllowedSchemes(Set.of("file"))
                .setCloneMode(RepositoryMode.LOCAL_DIRECT)
                .setCacheDirectory(emptyCache.toFile()));
        try {
            Snapshot firstSnapshot = manager.pinSnapshot("default", 0);
            assertThat(firstSnapshot.refs().orElseThrow()).containsEntry("refs/heads/main", first.getName());
            assertThat(countCommits(manager.getRepository("default", firstSnapshot).getRepository())).isEqualTo(1);
            assertThat(countCommits(manager.getRepository("bare", Snapshot.latest(0)).getRepository())).isEqualTo(1);

            long revision1 = manager.getRepositoryRevision("default");
            assertThat(revision1).isGreaterThan(0L);
            assertThat(manager.getRepositoryRevision("default")).isEqualTo(revision1);

            // local_direct must not create any cache clone or mutate target repo config
            assertThat(Files.exists(emptyCache)).isFalse();
            assertThat(Files.readAllBytes(workTree.resolve(".git/config"))).isEqualTo(configBefore);

            // transient missing-object error sets status=error, and a subsequent valid read clears it back to ready
            assertTrinoExceptionThrownBy(() -> manager.getRepository(
                    "default",
                    Snapshot.latest(0),
                    Optional.of(List.of("0000000000000000000000000000000000000000"))))
                    .hasErrorCode(GIT_FETCH_ERROR);
            assertThat(manager.getRepositoryStatus("default", 0).status()).isEqualTo("error");

            manager.getRepository("default", firstSnapshot);
            RepositoryStatus recovered = manager.getRepositoryStatus("default", 0);
            assertThat(recovered.status()).isEqualTo("ready");
            assertThat(recovered.lastError()).isEmpty();

            // new commits strictly increase the local_direct revision
            RevCommit second;
            try (Git git = Git.open(workTree.toFile())) {
                second = git.commit().setMessage("second").setAllowEmpty(true).setSign(false).call();
            }
            Snapshot secondSnapshot = manager.pinSnapshot("default", 0);
            assertThat(secondSnapshot.refs().orElseThrow()).containsEntry("refs/heads/main", second.getName());
            assertThat(countCommits(manager.getRepository("default", secondSnapshot).getRepository())).isEqualTo(2);
            long revision2 = manager.getRepositoryRevision("default");
            assertThat(revision2).isGreaterThan(revision1);

            // if a cached local_direct repo vanishes from disk, subsequent access evicts it and fails with NOT_FOUND
            Path ephemeralRepo = tempDir.resolve("ephemeral-repo");
            try (Git git = Git.init().setDirectory(ephemeralRepo.toFile()).setInitialBranch("main").call()) {
                git.commit().setMessage("temp").setAllowEmpty(true).setSign(false).call();
            }
            GitRepositoryManager ephemeralManager = new GitRepositoryManager(new GitConfig()
                    .setUrl(ephemeralRepo.toUri())
                    .setAllowedSchemes(Set.of("file"))
                    .setCloneMode(RepositoryMode.LOCAL_DIRECT)
                    .setCacheDirectory(tempDir.resolve("ephemeral-cache").toFile()));
            try {
                assertThat(countCommits(ephemeralManager.getRepository("default", Snapshot.latest(0)).getRepository())).isEqualTo(1);
                long revisionBeforeDelete = ephemeralManager.getRepositoryRevision("default");
                deleteRecursively(ephemeralRepo, ALLOW_INSECURE);
                // empty .git mount point must also be rejected rather than returning zero rows
                Files.createDirectories(ephemeralRepo.resolve(".git"));
                assertTrinoExceptionThrownBy(() -> ephemeralManager.pinSnapshot("default", 0))
                        .hasErrorCode(GIT_OPEN_ERROR);
                assertThat(ephemeralManager.getRepositoryStatus("default", 0).status()).isEqualTo("error");

                deleteRecursively(ephemeralRepo, ALLOW_INSECURE);
                assertTrinoExceptionThrownBy(() -> ephemeralManager.pinSnapshot("default", 0))
                        .hasErrorCode(GIT_REPOSITORY_NOT_FOUND);

                // replacing the deleted repo must advance the monotonic revision rather than resetting it
                try (Git git = Git.init().setDirectory(ephemeralRepo.toFile()).setInitialBranch("main").call()) {
                    git.commit().setMessage("recreated").setAllowEmpty(true).setSign(false).call();
                }
                assertThat(countCommits(ephemeralManager.getRepository("default", Snapshot.latest(0)).getRepository())).isEqualTo(1);
                assertThat(ephemeralManager.getRepositoryRevision("default")).isGreaterThan(revisionBeforeDelete);
            }
            finally {
                ephemeralManager.close();
            }
        }
        finally {
            manager.close();
            if (isPosix) {
                Files.setPosixFilePermissions(bareRepo, PosixFilePermissions.fromString("rwxr-xr-x"));
            }
        }

        // closing the manager leaves the local repository intact
        assertThat(Files.exists(workTree.resolve(".git/HEAD"))).isTrue();
        assertThat(Files.exists(bareRepo.resolve("HEAD"))).isTrue();
    }

    @Test
    public void testLocalDirectRejectsMissingSymlinkAndLinkedWorktree(@TempDir Path tempDir)
            throws Exception
    {
        GitRepositoryManager.isolateFromHostGitConfig();
        Path realRepo = tempDir.resolve("real-repo");
        try (Git git = Git.init().setDirectory(realRepo.toFile()).setInitialBranch("main").call()) {
            git.commit().setMessage("init").setAllowEmpty(true).setSign(false).call();
        }
        Path symlinkRepo = tempDir.resolve("symlink-repo");
        Files.createSymbolicLink(symlinkRepo, realRepo);

        Path linkedWorktree = tempDir.resolve("linked-worktree");
        Files.createDirectories(linkedWorktree);
        Files.writeString(linkedWorktree.resolve(".git"), "gitdir: " + realRepo.resolve(".git") + "\n");

        GitRepositoryManager manager = new GitRepositoryManager(new GitConfig()
                .setUrl(tempDir.resolve("does-not-exist").toUri())
                .setRepositories(List.of(
                        "symlink=" + symlinkRepo.toUri(),
                        "linked=" + linkedWorktree.toUri()))
                .setAllowedSchemes(Set.of("file"))
                .setCloneMode(RepositoryMode.LOCAL_DIRECT)
                .setCacheDirectory(tempDir.resolve("cache").toFile()));
        try {
            assertTrinoExceptionThrownBy(() -> manager.getRepository("default", Snapshot.latest(0)))
                    .hasErrorCode(GIT_REPOSITORY_NOT_FOUND);
            assertTrinoExceptionThrownBy(() -> manager.getRepository("symlink", Snapshot.latest(0)))
                    .hasErrorCode(GIT_OPEN_ERROR)
                    .hasMessageContaining("symbolic link");
            assertTrinoExceptionThrownBy(() -> manager.getRepository("linked", Snapshot.latest(0)))
                    .hasErrorCode(GIT_OPEN_ERROR)
                    .hasMessageContaining("worktree");
        }
        finally {
            manager.close();
        }
    }

    @Test
    public void testCustomFetchRefspecsAndNonFastForwardRejection(@TempDir Path tempDir)
            throws Exception
    {
        GitRepositoryManager.isolateFromHostGitConfig();
        Path source = tempDir.resolve("source");
        RevCommit first;
        try (Git git = Git.init().setDirectory(source.toFile()).setInitialBranch("main").call()) {
            first = git.commit().setMessage("annotated").setAllowEmpty(true).setSign(false).call();
            git.notesAdd().setObjectId(first).setMessage("review: approved").call();
            git.commit().setMessage("second").setAllowEmpty(true).setSign(false).call();
        }

        // forced refspecs fetch notes and branches cleanly
        GitRepositoryManager notesManager = new GitRepositoryManager(new GitConfig()
                .setUrl(source.toUri())
                .setAllowedSchemes(Set.of("file"))
                .setFetchRefspecs(List.of(
                        "+refs/heads/*:refs/heads/*",
                        "+refs/tags/*:refs/tags/*",
                        "+refs/notes/*:refs/notes/*"))
                .setCacheDirectory(tempDir.resolve("cache-notes").toFile()));
        try {
            Repository repo = notesManager.getRepository("default", Snapshot.latest(0)).getRepository();
            assertThat(repo.exactRef("refs/notes/commits")).isNotNull();
            assertThat(repo.exactRef("refs/heads/main")).isNotNull();
        }
        finally {
            notesManager.close();
        }

        // non-forced refspec must fail with GIT_FETCH_ERROR when upstream rewrites a branch
        GitRepositoryManager nonForcedManager = new GitRepositoryManager(new GitConfig()
                .setUrl(source.toUri())
                .setAllowedSchemes(Set.of("file"))
                .setFetchRefspecs(List.of("refs/heads/*:refs/heads/*"))
                .setFetchInterval(new Duration(0, SECONDS))
                .setCacheDirectory(tempDir.resolve("cache-non-forced").toFile()));
        try {
            nonForcedManager.getRepository("default", Snapshot.latest(0));
            try (Git git = Git.open(source.toFile())) {
                git.reset().setMode(ResetCommand.ResetType.HARD).setRef(first.getName()).call();
                git.commit().setMessage("divergent").setAllowEmpty(true).setSign(false).call();
            }
            assertTrinoExceptionThrownBy(() -> nonForcedManager.getRepository("default", Snapshot.latest(1)))
                    .hasErrorCode(GIT_FETCH_ERROR)
                    .hasMessageContaining("REJECTED");
        }
        finally {
            nonForcedManager.close();
        }
    }

    @Test
    public void testOpenExistingSanitizesInjectedHttpConfig(@TempDir Path tempDir)
            throws Exception
    {
        GitRepositoryManager.isolateFromHostGitConfig();
        Path source = tempDir.resolve("source");
        TestGitClient.setupRepo(source);
        Path cacheDir = tempDir.resolve("cache");

        GitConfig config = new GitConfig()
                .setUrl(source.toUri())
                .setAllowedSchemes(Set.of("file"))
                .setCacheDirectory(cacheDir.toFile());

        GitRepositoryManager first = new GitRepositoryManager(config);
        try {
            first.getRepository("default", Snapshot.latest(0));
        }
        finally {
            first.close();
        }

        Path cachedRepoDir = cacheDir.resolve(GitRepositoryManager.repositoryKey(source.toUri()));
        try (Git git = Git.open(cachedRepoDir.toFile())) {
            StoredConfig repoConfig = git.getRepository().getConfig();
            repoConfig.setBoolean("http", null, "sslVerify", false);
            repoConfig.setString("http", null, "cookieFile", "/tmp/cookies.txt");
            repoConfig.setBoolean("http", null, "saveCookies", true);
            repoConfig.setString("http", "https://example.com", "extraHeader", "X-Injected: 1");
            repoConfig.setString("credential", null, "helper", "store");
            repoConfig.save();
        }

        GitRepositoryManager second = new GitRepositoryManager(config);
        try {
            Repository reopened = second.getRepository("default", Snapshot.latest(0)).getRepository();
            assertThat(reopened.getConfig().getString("http", null, "sslVerify")).isNull();
            assertThat(reopened.getConfig().getString("http", null, "cookieFile")).isNull();
            assertThat(reopened.getConfig().getString("http", null, "saveCookies")).isNull();
            assertThat(reopened.getConfig().getSubsections("http")).isEmpty();
            assertThat(reopened.getConfig().getNames("credential")).isEmpty();
        }
        finally {
            second.close();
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
