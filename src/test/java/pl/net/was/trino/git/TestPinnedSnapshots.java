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
import org.eclipse.jgit.lib.Repository;
import org.eclipse.jgit.revwalk.RevCommit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static io.trino.spi.StandardErrorCode.TRANSACTION_ALREADY_ABORTED;
import static io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy;
import static java.util.UUID.randomUUID;
import static java.util.concurrent.TimeUnit.HOURS;
import static org.assertj.core.api.Assertions.assertThat;

public class TestPinnedSnapshots
{
    @Test
    public void testPinsRefsPerTransaction(@TempDir Path tempDir)
            throws Exception
    {
        Path source = tempDir.resolve("source");
        try (Git git = Git.init().setDirectory(source.toFile()).setInitialBranch("main").call()) {
            RevCommit first = git.commit().setMessage("first").setAllowEmpty(true).setSign(false).call();
            GitConfig config = new GitConfig()
                    .setUrl(source.toUri())
                    .setRepositories(List.of("alias=" + source.toUri()))
                    .setCacheDirectory(tempDir.resolve("coordinator").toFile())
                    .setFetchInterval(new Duration(1, HOURS));
            GitRepositoryManager repositoryManager = new GitRepositoryManager(config);
            try {
                RefreshGenerations refreshGenerations = new RefreshGenerations(config);
                PinnedSnapshots pinnedSnapshots = new PinnedSnapshots(repositoryManager, refreshGenerations);

                GitTransactionHandle firstTransaction = new GitTransactionHandle(randomUUID());
                pinnedSnapshots.begin(firstTransaction);
                Snapshot firstSnapshot = pinnedSnapshots.get(firstTransaction, "default");
                assertThat(firstSnapshot.refs().orElseThrow())
                        .containsEntry("refs/heads/main", first.getName())
                        .containsEntry("HEAD", first.getName());

                RevCommit second = git.commit().setMessage("second").setAllowEmpty(true).setSign(false).call();
                // refreshing only one alias refreshes the shared repository generation for all aliases
                refreshGenerations.refresh("alias");
                // scans in the same transaction (including aliased schemas) keep reading the same commits
                assertThat(pinnedSnapshots.get(firstTransaction, "default")).isEqualTo(firstSnapshot);
                assertThat(pinnedSnapshots.get(firstTransaction, "alias")).isEqualTo(firstSnapshot);

                GitTransactionHandle secondTransaction = new GitTransactionHandle(randomUUID());
                pinnedSnapshots.begin(secondTransaction);
                // reading 'default' first after refreshing 'alias' must still pick up the new commit
                Snapshot secondSnapshot = pinnedSnapshots.get(secondTransaction, "default");
                assertThat(secondSnapshot.refs().orElseThrow()).containsEntry("refs/heads/main", second.getName());
                assertThat(secondSnapshot.refreshGeneration()).isGreaterThan(firstSnapshot.refreshGeneration());
                assertThat(pinnedSnapshots.get(secondTransaction, "alias")).isEqualTo(secondSnapshot);

                // releasing a transaction prevents late get() calls from recreating an unreleased entry
                pinnedSnapshots.release(firstTransaction);
                assertTrinoExceptionThrownBy(() -> pinnedSnapshots.get(firstTransaction, "default"))
                        .hasErrorCode(TRANSACTION_ALREADY_ABORTED);
                pinnedSnapshots.release(secondTransaction);
            }
            finally {
                repositoryManager.close();
            }
        }
    }

    @Test
    public void testFetchesMissingPinnedCommits(@TempDir Path tempDir)
            throws Exception
    {
        Path source = tempDir.resolve("source");
        try (Git git = Git.init().setDirectory(source.toFile()).setInitialBranch("main").call()) {
            git.commit().setMessage("first").setAllowEmpty(true).setSign(false).call();
            GitRepositoryManager worker = new GitRepositoryManager(new GitConfig()
                    .setUrl(source.toUri())
                    .setCacheDirectory(tempDir.resolve("worker").toFile())
                    .setFetchInterval(new Duration(1, HOURS)));
            try {
                worker.getRepository("default", Snapshot.latest(0)).close();

                // the coordinator pinned a commit this worker hasn't fetched yet
                RevCommit second = git.commit().setMessage("second").setAllowEmpty(true).setSign(false).call();
                Snapshot snapshot = new Snapshot(0, Optional.of(Map.of("refs/heads/main", second.getName())));
                Repository repository = worker.getRepository("default", snapshot).getRepository();
                assertThat(repository.getObjectDatabase().has(second)).isTrue();
                assertThat(repository.resolve("refs/heads/main")).isEqualTo(second);
            }
            finally {
                worker.close();
            }
        }
    }
}
