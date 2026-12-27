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

import io.trino.spi.TrinoException;
import io.trino.spi.catalog.CatalogName;
import io.trino.spi.connector.ConnectorSession;
import io.trino.testing.TestingConnectorSession;
import org.eclipse.jgit.api.Git;
import org.eclipse.jgit.lib.FileMode;
import org.eclipse.jgit.lib.ObjectId;
import org.eclipse.jgit.lib.RefUpdate;
import org.eclipse.jgit.lib.Repository;
import org.eclipse.jgit.revwalk.RevCommit;
import org.eclipse.jgit.revwalk.RevWalk;
import org.eclipse.jgit.storage.file.FileRepositoryBuilder;
import org.eclipse.jgit.transport.RefSpec;
import org.eclipse.jgit.treewalk.TreeWalk;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import pl.net.was.trino.git.GitWriter.BranchCreateRequest;
import pl.net.was.trino.git.GitWriter.BranchDeleteRequest;
import pl.net.was.trino.git.GitWriter.CherryPickRequest;
import pl.net.was.trino.git.GitWriter.CommitRequest;
import pl.net.was.trino.git.GitWriter.FastForwardMode;
import pl.net.was.trino.git.GitWriter.FileChange;
import pl.net.was.trino.git.GitWriter.GcRequest;
import pl.net.was.trino.git.GitWriter.GcResult;
import pl.net.was.trino.git.GitWriter.MergeRequest;
import pl.net.was.trino.git.GitWriter.MergeStrategyKind;
import pl.net.was.trino.git.GitWriter.RefUpdateRequest;
import pl.net.was.trino.git.GitWriter.RevertRequest;
import pl.net.was.trino.git.GitWriter.TagCreateRequest;
import pl.net.was.trino.git.GitWriter.WriteResult;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Stream;

import static com.google.common.io.MoreFiles.deleteRecursively;
import static com.google.common.io.RecursiveDeleteOption.ALLOW_INSECURE;
import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static pl.net.was.trino.git.GitErrorCode.GIT_CONFLICT;
import static pl.net.was.trino.git.GitErrorCode.GIT_MERGE_CONFLICT;
import static pl.net.was.trino.git.GitErrorCode.GIT_NON_FAST_FORWARD;

public class TestGitWriterWorkflows
{
    @Test
    public void testFastForwardNoFfStrategiesAndConflictMerges(@TempDir Path tempDir)
            throws Exception
    {
        Path remote = createBareRemote(tempDir.resolve("remote.git"));
        GitConfig config = new GitConfig()
                .setUrl(remote.toUri())
                .setAllowedSchemes(Set.of("file"))
                .setAllowWrites(true)
                .setWritable(true)
                .setAllowForcePush(true)
                .setAllowProtectedBranchWrites(true)
                .setProtectedBranches(List.of("main"))
                .setCacheDirectory(tempDir.resolve("cache").toFile());
        ConnectorSession session = TestingConnectorSession.builder()
                .setPropertyMetadata(new GitSessionProperties().getSessionProperties())
                .build();

        GitRepositoryManager manager = new GitRepositoryManager(config);
        try {
            GitWriter writer = new GitWriter(manager, new RefreshGenerations(config), new GitWriteGuard(config));

            // create feature branch and add a file -> fast-forward merge into main
            writer.createBranch(BranchCreateRequest.builder("default", session, "feat-ff").setFromRef("main").build());
            WriteResult ffCommit = writer.commitFiles(CommitRequest.builder("default", session)
                    .setBranch("feat-ff")
                    .setMessage("Add ff.txt")
                    .setChanges(List.of(FileChange.upsert("ff.txt", FileMode.REGULAR_FILE, "ff\n".getBytes(UTF_8))))
                    .build());

            // strategy=ours with fast_forward=only must fail because ours preserves target tree
            assertThatThrownBy(() -> writer.merge(MergeRequest.builder("default", session)
                    .setSourceRef("feat-ff")
                    .setTargetBranch("main")
                    .setStrategy(MergeStrategyKind.OURS)
                    .setFastForwardMode(FastForwardMode.ONLY)
                    .build()))
                    .isInstanceOf(TrinoException.class)
                    .extracting(e -> ((TrinoException) e).getErrorCode())
                    .isEqualTo(GIT_NON_FAST_FORWARD.toErrorCode());

            WriteResult ffMerge = writer.merge(MergeRequest.builder("default", session)
                    .setSourceRef("feat-ff")
                    .setTargetBranch("main")
                    .setFastForwardMode(FastForwardMode.ONLY)
                    .build());
            assertThat(ffMerge.newOid()).isEqualTo(ffCommit.newOid());
            assertThat(ffMerge.pushed()).isTrue();

            // strategy=ours even on a fast-forward-eligible branch must create a 2-parent merge preserving target tree
            writer.createBranch(BranchCreateRequest.builder("default", session, "feat-ours").setFromRef("main").build());
            writer.commitFiles(CommitRequest.builder("default", session)
                    .setBranch("feat-ours")
                    .setMessage("Modify README on feat-ours")
                    .setChanges(List.of(FileChange.upsert("README.md", FileMode.REGULAR_FILE, "from feat-ours\n".getBytes(UTF_8))))
                    .build());
            WriteResult oursMerge = writer.merge(MergeRequest.builder("default", session)
                    .setSourceRef("feat-ours")
                    .setTargetBranch("main")
                    .setStrategy(MergeStrategyKind.OURS)
                    .setFastForwardMode(FastForwardMode.ALLOW)
                    .build());
            try (Repository remoteRepo = new FileRepositoryBuilder().setGitDir(remote.toFile()).setMustExist(true).build();
                    RevWalk walk = new RevWalk(remoteRepo)) {
                RevCommit mergeCommit = walk.parseCommit(oursMerge.newOid());
                assertThat(mergeCommit.getParentCount()).isEqualTo(2);
                assertThat(readFileText(remoteRepo, mergeCommit, "README.md")).isEqualTo("base\n");
            }

            // strategy=theirs takes source tree on diverged history
            writer.createBranch(BranchCreateRequest.builder("default", session, "feat-theirs").setFromRef("main").build());
            writer.commitFiles(CommitRequest.builder("default", session)
                    .setBranch("main")
                    .setMessage("Edit README on main")
                    .setChanges(List.of(FileChange.upsert("README.md", FileMode.REGULAR_FILE, "main version\n".getBytes(UTF_8))))
                    .build());
            writer.commitFiles(CommitRequest.builder("default", session)
                    .setBranch("feat-theirs")
                    .setMessage("Edit README on feat-theirs")
                    .setChanges(List.of(FileChange.upsert("README.md", FileMode.REGULAR_FILE, "theirs version\n".getBytes(UTF_8))))
                    .build());
            WriteResult theirsMerge = writer.merge(MergeRequest.builder("default", session)
                    .setSourceRef("feat-theirs")
                    .setTargetBranch("main")
                    .setStrategy(MergeStrategyKind.THEIRS)
                    .build());
            try (Repository remoteRepo = new FileRepositoryBuilder().setGitDir(remote.toFile()).setMustExist(true).build();
                    RevWalk walk = new RevWalk(remoteRepo)) {
                RevCommit mergeCommit = walk.parseCommit(theirsMerge.newOid());
                assertThat(mergeCommit.getParentCount()).isEqualTo(2);
                assertThat(readFileText(remoteRepo, mergeCommit, "README.md")).isEqualTo("theirs version\n");
            }

            // strategy=resolve merges non-overlapping diverged changes cleanly
            writer.createBranch(BranchCreateRequest.builder("default", session, "feat-resolve").setFromRef("main").build());
            writer.commitFiles(CommitRequest.builder("default", session)
                    .setBranch("main")
                    .setMessage("Add main-resolve.txt")
                    .setChanges(List.of(FileChange.upsert("main-resolve.txt", FileMode.REGULAR_FILE, "m\n".getBytes(UTF_8))))
                    .build());
            writer.commitFiles(CommitRequest.builder("default", session)
                    .setBranch("feat-resolve")
                    .setMessage("Add feat-resolve.txt")
                    .setChanges(List.of(FileChange.upsert("feat-resolve.txt", FileMode.REGULAR_FILE, "f\n".getBytes(UTF_8))))
                    .build());
            WriteResult resolveMerge = writer.merge(MergeRequest.builder("default", session)
                    .setSourceRef("feat-resolve")
                    .setTargetBranch("main")
                    .setStrategy(MergeStrategyKind.RESOLVE)
                    .build());
            try (Repository remoteRepo = new FileRepositoryBuilder().setGitDir(remote.toFile()).setMustExist(true).build();
                    RevWalk walk = new RevWalk(remoteRepo)) {
                RevCommit mergeCommit = walk.parseCommit(resolveMerge.newOid());
                assertThat(mergeCommit.getParentCount()).isEqualTo(2);
                assertThat(readFileText(remoteRepo, mergeCommit, "main-resolve.txt")).isEqualTo("m\n");
                assertThat(readFileText(remoteRepo, mergeCommit, "feat-resolve.txt")).isEqualTo("f\n");
            }

            // merged branch can be deleted without force
            writer.deleteBranch(BranchDeleteRequest.builder("default", session, "feat-ff").setForce(false).build());

            // unmerged branch cannot be deleted without force
            writer.createBranch(BranchCreateRequest.builder("default", session, "feat-unmerged").setFromRef("main").build());
            writer.commitFiles(CommitRequest.builder("default", session)
                    .setBranch("feat-unmerged")
                    .setMessage("Unmerged work")
                    .setChanges(List.of(FileChange.upsert("unmerged.txt", FileMode.REGULAR_FILE, "u\n".getBytes(UTF_8))))
                    .build());
            assertThatThrownBy(() -> writer.deleteBranch(BranchDeleteRequest.builder("default", session, "feat-unmerged").setForce(false).build()))
                    .isInstanceOf(TrinoException.class)
                    .extracting(e -> ((TrinoException) e).getErrorCode())
                    .isEqualTo(GIT_NON_FAST_FORWARD.toErrorCode());

            // non-forced remote delete cannot rely on an unpublished staged merge
            writer.merge(MergeRequest.builder("default", session)
                    .setSourceRef("feat-unmerged")
                    .setTargetBranch("main")
                    .setFastForwardMode(FastForwardMode.NO)
                    .setPush(false)
                    .build());
            // immediate push=true delete must fail because published HEAD does not contain feat-unmerged yet
            assertThatThrownBy(() -> writer.deleteBranch(BranchDeleteRequest.builder("default", session, "feat-unmerged")
                    .setForce(false)
                    .setPush(true)
                    .build()))
                    .isInstanceOf(TrinoException.class)
                    .extracting(e -> ((TrinoException) e).getErrorCode())
                    .isEqualTo(GIT_NON_FAST_FORWARD.toErrorCode());
            // deferred push=false delete stages, but pushing the delete before pushing main must fail
            writer.deleteBranch(BranchDeleteRequest.builder("default", session, "feat-unmerged")
                    .setForce(false)
                    .setPush(false)
                    .build());
            assertThatThrownBy(() -> writer.pushPendingRefs("default", session, Optional.of("refs/heads/feat-unmerged"), false))
                    .isInstanceOf(TrinoException.class)
                    .extracting(e -> ((TrinoException) e).getErrorCode())
                    .isEqualTo(GIT_NON_FAST_FORWARD.toErrorCode());
            // after pushing main first, pushing the deferred delete succeeds
            writer.pushPendingRefs("default", session, Optional.of("refs/heads/main"), false);
            writer.pushPendingRefs("default", session, Optional.of("refs/heads/feat-unmerged"), false);

            // conflicting merge fails with GIT_MERGE_CONFLICT listing conflicting path
            writer.createBranch(BranchCreateRequest.builder("default", session, "feat-conflict").setFromRef("main").build());
            writer.commitFiles(CommitRequest.builder("default", session)
                    .setBranch("main")
                    .setMessage("Edit shared.txt on main")
                    .setChanges(List.of(FileChange.upsert("shared.txt", FileMode.REGULAR_FILE, "line from main\n".getBytes(UTF_8))))
                    .build());
            writer.commitFiles(CommitRequest.builder("default", session)
                    .setBranch("feat-conflict")
                    .setMessage("Edit shared.txt on feat")
                    .setChanges(List.of(FileChange.upsert("shared.txt", FileMode.REGULAR_FILE, "line from feat\n".getBytes(UTF_8))))
                    .build());

            assertThatThrownBy(() -> writer.merge(MergeRequest.builder("default", session)
                    .setSourceRef("feat-conflict")
                    .setTargetBranch("main")
                    .build()))
                    .isInstanceOf(TrinoException.class)
                    .satisfies(e -> {
                        assertThat(((TrinoException) e).getErrorCode()).isEqualTo(GIT_MERGE_CONFLICT.toErrorCode());
                        assertThat(e.getMessage()).contains("shared.txt");
                    });

            // staging a rewind of an unmerged remote branch to a merged commit must NOT allow immediate non-forced remote deletion
            writer.createBranch(BranchCreateRequest.builder("default", session, "feat-unmerged-staged").setFromRef("main").build());
            writer.commitFiles(CommitRequest.builder("default", session)
                    .setBranch("feat-unmerged-staged")
                    .setMessage("Unmerged remote tip")
                    .setChanges(List.of(FileChange.upsert("unmerged-staged.txt", FileMode.REGULAR_FILE, "u\n".getBytes(UTF_8))))
                    .build());
            // rewind feat-unmerged-staged in staging only (push=false) to main
            ObjectId mainOid;
            try (Repository remoteRepo = new FileRepositoryBuilder().setGitDir(remote.toFile()).setMustExist(true).build()) {
                mainOid = remoteRepo.exactRef("refs/heads/main").getObjectId();
            }
            ConnectorSession forceSession = TestingConnectorSession.builder()
                    .setPropertyMetadata(new GitSessionProperties().getSessionProperties())
                    .setPropertyValues(Map.of(GitSessionProperties.ALLOW_FORCE_UPDATE, true))
                    .build();
            writer.updateRef(RefUpdateRequest.builder("default", "refs/heads/feat-unmerged-staged", forceSession)
                    .setNewOid(mainOid)
                    .setForce(true)
                    .setPush(false)
                    .build());
            assertThatThrownBy(() -> writer.deleteBranch(BranchDeleteRequest.builder("default", session, "feat-unmerged-staged")
                    .setForce(false)
                    .setPush(true)
                    .build()))
                    .isInstanceOf(TrinoException.class)
                    .extracting(e -> ((TrinoException) e).getErrorCode())
                    .isEqualTo(GIT_NON_FAST_FORWARD.toErrorCode());
            // clean up staged rewind and force-delete the branch
            writer.deleteBranch(BranchDeleteRequest.builder("default", session, "feat-unmerged-staged").setForce(true).setPush(true).build());

            // force delete removes unmerged branch
            writer.deleteBranch(BranchDeleteRequest.builder("default", session, "feat-conflict").setForce(true).build());
        }
        finally {
            manager.close();
        }
    }

    @Test
    public void testCherryPickRevertRootCommitsConflictsAndGcProtection(@TempDir Path tempDir)
            throws Exception
    {
        Path remote = createBareRemote(tempDir.resolve("remote.git"));
        GitConfig config = new GitConfig()
                .setUrl(remote.toUri())
                .setAllowedSchemes(Set.of("file"))
                .setAllowWrites(true)
                .setWritable(true)
                .setAllowProtectedBranchWrites(true)
                .setProtectedBranches(List.of())
                .setCacheDirectory(tempDir.resolve("cache").toFile());
        ConnectorSession session = TestingConnectorSession.builder()
                .setPropertyMetadata(new GitSessionProperties().getSessionProperties())
                .build();

        RepositoryRegistry registry = new RepositoryRegistry(config);
        GitRepositoryManager manager = new GitRepositoryManager(config, registry, GitTracing.noop());
        RefreshGenerations refreshGenerations = new RefreshGenerations(registry);
        PinnedSnapshots pinnedSnapshots = new PinnedSnapshots(manager, refreshGenerations);
        try {
            GitWriter writer = new GitWriter(manager, refreshGenerations, new GitWriteGuard(config), GitSigningService.disabled(), GitTracing.noop(), pinnedSnapshots);

            // cherry-pick and revert an orphan root commit
            WriteResult rootOnOrphan = writer.commitFiles(CommitRequest.builder("default", session)
                    .setBranch("orphan")
                    .setCreateBranchIfMissing(true)
                    .setMessage("Root commit on orphan branch")
                    .setChanges(List.of(FileChange.upsert("orphan.txt", FileMode.REGULAR_FILE, "root content\n".getBytes(UTF_8))))
                    .build());
            WriteResult pickedRoot = writer.cherryPick(CherryPickRequest.builder("default", session)
                    .setCommitId(rootOnOrphan.newOid().getName())
                    .setTargetBranch("main")
                    .build());
            // re-applying the same commit produces an empty cherry-pick and fails with GIT_CONFLICT
            assertThatThrownBy(() -> writer.cherryPick(CherryPickRequest.builder("default", session)
                    .setCommitId(rootOnOrphan.newOid().getName())
                    .setTargetBranch("main")
                    .build()))
                    .isInstanceOf(TrinoException.class)
                    .extracting(e -> ((TrinoException) e).getErrorCode())
                    .isEqualTo(GIT_CONFLICT.toErrorCode());
            // revert the root commit on orphan itself (parent count == 0)
            writer.revert(RevertRequest.builder("default", session)
                    .setCommitId(rootOnOrphan.newOid().getName())
                    .setTargetBranch("orphan")
                    .build());
            // modify orphan.txt on main so reverting pickedRoot causes a conflict
            writer.commitFiles(CommitRequest.builder("default", session)
                    .setBranch("main")
                    .setMessage("Modify orphan.txt")
                    .setChanges(List.of(FileChange.upsert("orphan.txt", FileMode.REGULAR_FILE, "modified content\n".getBytes(UTF_8))))
                    .build());
            assertThatThrownBy(() -> writer.revert(RevertRequest.builder("default", session)
                    .setCommitId(pickedRoot.newOid().getName())
                    .setTargetBranch("main")
                    .build()))
                    .isInstanceOf(TrinoException.class)
                    .satisfies(e -> {
                        assertThat(((TrinoException) e).getErrorCode()).isEqualTo(GIT_MERGE_CONFLICT.toErrorCode());
                        assertThat(e.getMessage()).contains("orphan.txt");
                    });

            // cherry-pick onto main with push=false, then verify GC is blocked for BOTH prune_now=false and prune_now=true
            writer.createBranch(BranchCreateRequest.builder("default", session, "dev").setFromRef("main").build());
            WriteResult devCommit = writer.commitFiles(CommitRequest.builder("default", session)
                    .setBranch("dev")
                    .setMessage("Add cherry.txt")
                    .setChanges(List.of(FileChange.upsert("cherry.txt", FileMode.REGULAR_FILE, "picked\n".getBytes(UTF_8))))
                    .build());
            WriteResult picked = writer.cherryPick(CherryPickRequest.builder("default", session)
                    .setCommitId(devCommit.newOid().getName())
                    .setTargetBranch("main")
                    .setPush(false)
                    .build());
            assertThat(picked.pushed()).isFalse();

            assertThatThrownBy(() -> writer.gc(GcRequest.builder("default", session).setPruneNow(false).build()))
                    .isInstanceOf(TrinoException.class)
                    .extracting(e -> ((TrinoException) e).getErrorCode())
                    .isEqualTo(GIT_CONFLICT.toErrorCode());
            assertThatThrownBy(() -> writer.gc(GcRequest.builder("default", session).setPruneNow(true).build()))
                    .isInstanceOf(TrinoException.class)
                    .extracting(e -> ((TrinoException) e).getErrorCode())
                    .isEqualTo(GIT_CONFLICT.toErrorCode());

            writer.createTag(TagCreateRequest.builder("default", session, "v1.0")
                    .setTargetRef("main")
                    .setMessage(Optional.of("Release 1.0"))
                    .setPush(false)
                    .build());

            List<WriteResult> pushed = writer.pushPendingRefs("default", session, Optional.empty(), false);
            assertThat(pushed).hasSize(2);
            assertThat(pushed).allMatch(WriteResult::pushed);

            // GC must also be rejected while an active transaction holds a pinned snapshot for the repo
            GitTransactionHandle tx = new GitTransactionHandle(UUID.randomUUID());
            pinnedSnapshots.begin(tx);
            try {
                pinnedSnapshots.get(tx, "default");
                assertThatThrownBy(() -> writer.gc(GcRequest.builder("default", session).setPruneNow(false).build()))
                        .isInstanceOf(TrinoException.class)
                        .extracting(e -> ((TrinoException) e).getErrorCode())
                        .isEqualTo(GIT_CONFLICT.toErrorCode());
            }
            finally {
                pinnedSnapshots.release(tx);
            }

            // trying to cherry-pick a merge commit fails with NOT_SUPPORTED
            writer.commitFiles(CommitRequest.builder("default", session)
                    .setBranch("dev")
                    .setMessage("Second dev file")
                    .setChanges(List.of(FileChange.upsert("dev2.txt", FileMode.REGULAR_FILE, "2\n".getBytes(UTF_8))))
                    .build());
            WriteResult mergeCommit = writer.merge(MergeRequest.builder("default", session)
                    .setSourceRef("dev")
                    .setTargetBranch("main")
                    .setFastForwardMode(FastForwardMode.NO)
                    .build());
            assertThatThrownBy(() -> writer.cherryPick(CherryPickRequest.builder("default", session)
                    .setCommitId(mergeCommit.newOid().getName())
                    .setTargetBranch("main")
                    .build()))
                    .isInstanceOf(TrinoException.class)
                    .extracting(e -> ((TrinoException) e).getErrorCode())
                    .isEqualTo(NOT_SUPPORTED.toErrorCode());

            // gc succeeds and writes commit-graph AND pack bitmap index
            GcResult gcResult = writer.gc(GcRequest.builder("default", session).setPruneNow(true).build());
            assertThat(gcResult.packedObjects()).isGreaterThan(0);
            assertThat(gcResult.packCount()).isGreaterThan(0);
            Path cachedRepoDir = tempDir.resolve("cache").resolve(manager.getRepositoryKey("default"));
            assertThat(Files.exists(cachedRepoDir.resolve("objects/info/commit-graph"))).isTrue();
            try (Stream<Path> packFiles = Files.list(cachedRepoDir.resolve("objects/pack"))) {
                assertThat(packFiles.anyMatch(path -> path.getFileName().toString().endsWith(".bitmap"))).isTrue();
            }
        }
        finally {
            manager.close();
        }
    }

    @Test
    public void testUnbornHeadWithStagedInitialBranch(@TempDir Path tempDir)
            throws Exception
    {
        Path emptyRemote = tempDir.resolve("empty.git");
        try (Git _ = Git.init().setBare(true).setInitialBranch("master").setDirectory(emptyRemote.toFile()).call()) {
            // empty remote with unborn HEAD -> refs/heads/master
        }
        GitConfig config = new GitConfig()
                .setUrl(emptyRemote.toUri())
                .setAllowedSchemes(Set.of("file"))
                .setAllowWrites(true)
                .setWritable(true)
                .setAllowProtectedBranchWrites(true)
                .setProtectedBranches(List.of())
                .setCacheDirectory(tempDir.resolve("cache").toFile());
        ConnectorSession session = TestingConnectorSession.builder()
                .setPropertyMetadata(new GitSessionProperties().getSessionProperties())
                .build();

        GitRepositoryManager manager = new GitRepositoryManager(config);
        try {
            GitWriter writer = new GitWriter(manager, new RefreshGenerations(config), new GitWriteGuard(config));
            WriteResult initial = writer.commitFiles(CommitRequest.builder("default", session)
                    .setBranch("master")
                    .setCreateBranchIfMissing(true)
                    .setPush(false)
                    .setMessage("Initial staged commit")
                    .setChanges(List.of(FileChange.upsert("init.txt", FileMode.REGULAR_FILE, "hello\n".getBytes(UTF_8))))
                    .build());

            // subsequent HEAD-based branch creation must resolve unborn symbolic HEAD against staged refs/heads/master
            WriteResult branched = writer.createBranch(BranchCreateRequest.builder("default", session, "feat")
                    .setFromRef("HEAD")
                    .setPush(false)
                    .build());
            assertThat(branched.newOid()).isEqualTo(initial.newOid());
        }
        finally {
            manager.close();
        }
    }

    @Test
    public void testDeferredNonForcedDeleteRevalidatesRemoteHead(@TempDir Path tempDir)
            throws Exception
    {
        Path remote = createBareRemote(tempDir.resolve("remote.git"));
        ObjectId initialMain;
        try (Repository remoteRepo = new FileRepositoryBuilder().setGitDir(remote.toFile()).setMustExist(true).build()) {
            initialMain = remoteRepo.exactRef("refs/heads/main").getObjectId();
        }

        GitConfig config = new GitConfig()
                .setUrl(remote.toUri())
                .setAllowedSchemes(Set.of("file"))
                .setAllowWrites(true)
                .setWritable(true)
                .setAllowProtectedBranchWrites(true)
                .setProtectedBranches(List.of())
                .setCacheDirectory(tempDir.resolve("cache").toFile());
        ConnectorSession session = TestingConnectorSession.builder()
                .setPropertyMetadata(new GitSessionProperties().getSessionProperties())
                .build();

        GitRepositoryManager manager = new GitRepositoryManager(config);
        try {
            GitWriter writer = new GitWriter(manager, new RefreshGenerations(config), new GitWriteGuard(config));
            writer.createBranch(BranchCreateRequest.builder("default", session, "feat").setFromRef("main").build());
            writer.commitFiles(CommitRequest.builder("default", session)
                    .setBranch("feat")
                    .setMessage("Add feat.txt")
                    .setChanges(List.of(FileChange.upsert("feat.txt", FileMode.REGULAR_FILE, "feat\n".getBytes(UTF_8))))
                    .build());
            writer.merge(MergeRequest.builder("default", session)
                    .setSourceRef("feat")
                    .setTargetBranch("main")
                    .setFastForwardMode(FastForwardMode.NO)
                    .build());

            // stage non-forced delete while feat is merged into main
            writer.deleteBranch(BranchDeleteRequest.builder("default", session, "feat")
                    .setForce(false)
                    .setPush(false)
                    .build());

            // externally rewind main on the remote so feat is no longer merged into remote HEAD
            try (Repository remoteRepo = new FileRepositoryBuilder().setGitDir(remote.toFile()).setMustExist(true).build()) {
                RefUpdate rewind = remoteRepo.updateRef("refs/heads/main");
                rewind.setNewObjectId(initialMain);
                rewind.setForceUpdate(true);
                assertThat(rewind.update()).isEqualTo(RefUpdate.Result.FORCED);
            }

            // pushing the deferred non-forced delete must refresh remote HEAD and reject deletion
            assertThatThrownBy(() -> writer.pushPendingRefs("default", session, Optional.of("refs/heads/feat"), false))
                    .isInstanceOf(TrinoException.class)
                    .extracting(e -> ((TrinoException) e).getErrorCode())
                    .isEqualTo(GIT_NON_FAST_FORWARD.toErrorCode());

            // verify feat was NOT deleted on the remote
            try (Repository remoteRepo = new FileRepositoryBuilder().setGitDir(remote.toFile()).setMustExist(true).build()) {
                assertThat(remoteRepo.exactRef("refs/heads/feat")).isNotNull();
            }

            // switching remote default branch HEAD -> refs/heads/other (leaving main merged) also rejects deferred non-forced delete
            try (Repository remoteRepo = new FileRepositoryBuilder().setGitDir(remote.toFile()).setMustExist(true).build()) {
                ObjectId featOid = remoteRepo.exactRef("refs/heads/feat").getObjectId();
                RefUpdate restoreMain = remoteRepo.updateRef("refs/heads/main");
                restoreMain.setNewObjectId(featOid);
                restoreMain.setForceUpdate(true);
                assertThat(restoreMain.update()).isIn(RefUpdate.Result.FORCED, RefUpdate.Result.FAST_FORWARD);
                RefUpdate createOther = remoteRepo.updateRef("refs/heads/other");
                createOther.setNewObjectId(initialMain);
                assertThat(createOther.update()).isEqualTo(RefUpdate.Result.NEW);
                assertThat(remoteRepo.updateRef("HEAD").link("refs/heads/other"))
                        .isIn(RefUpdate.Result.FORCED, RefUpdate.Result.NEW, RefUpdate.Result.NO_CHANGE);
            }
            assertThatThrownBy(() -> writer.pushPendingRefs("default", session, Optional.of("refs/heads/feat"), false))
                    .isInstanceOf(TrinoException.class)
                    .extracting(e -> ((TrinoException) e).getErrorCode())
                    .isEqualTo(GIT_NON_FAST_FORWARD.toErrorCode());

            // detached remote HEAD allows deleting a branch merged into advertised HEAD and rejects an unmerged branch
            try (Repository remoteRepo = new FileRepositoryBuilder().setGitDir(remote.toFile()).setMustExist(true).build()) {
                ObjectId featOid = remoteRepo.exactRef("refs/heads/feat").getObjectId();
                RefUpdate createFeat2 = remoteRepo.updateRef("refs/heads/feat2");
                createFeat2.setNewObjectId(featOid);
                assertThat(createFeat2.update()).isEqualTo(RefUpdate.Result.NEW);
                RefUpdate detach = remoteRepo.updateRef("HEAD", true);
                detach.setNewObjectId(featOid);
                detach.setForceUpdate(true);
                assertThat(detach.update()).isIn(RefUpdate.Result.FORCED, RefUpdate.Result.NEW, RefUpdate.Result.NO_CHANGE);
            }
            WriteResult deletedOnDetachedHead = writer.deleteBranch(BranchDeleteRequest.builder("default", session, "feat2")
                    .setForce(false)
                    .setPush(true)
                    .build());
            assertThat(deletedOnDetachedHead.pushed()).isTrue();
        }
        finally {
            manager.close();
        }
    }

    @Test
    public void testGcBlockedAcrossAliasedLocalDirectPathsAndStaleRegistrationRejected(@TempDir Path tempDir)
            throws Exception
    {
        Path localRepo = tempDir.resolve("local-repo");
        try (Git git = Git.init().setInitialBranch("main").setDirectory(localRepo.toFile()).call()) {
            Files.writeString(localRepo.resolve("a.txt"), "alpha\n");
            git.add().addFilepattern("a.txt").call();
            git.commit().setAuthor("Init", "init@example.com").setCommitter("Init", "init@example.com").setMessage("Init").call();
        }

        Path reposFile = tempDir.resolve("repos.json");
        Files.writeString(reposFile,
                """
                {
                  "repositories": {
                    "worktree_alias": {
                      "url": "%s",
                      "mode": "local_direct",
                      "writable": true
                    },
                    "gitdir_alias": {
                      "url": "%s",
                      "mode": "local_direct",
                      "writable": true
                    }
                  }
                }
                """.formatted(localRepo.toUri(), localRepo.resolve(".git").toUri()));

        GitConfig config = new GitConfig()
                .setRepositoriesFile(reposFile.toFile())
                .setAllowedSchemes(Set.of("file"))
                .setAllowWrites(true)
                .setWritable(true)
                .setAllowProtectedBranchWrites(true)
                .setProtectedBranches(List.of())
                .setCacheDirectory(tempDir.resolve("cache").toFile());
        ConnectorSession session = TestingConnectorSession.builder()
                .setPropertyMetadata(new GitSessionProperties().getSessionProperties())
                .build();

        RepositoryRegistry registry = new RepositoryRegistry(new CatalogName("git"), config);
        GitRepositoryManager manager = new GitRepositoryManager(config, registry, GitTracing.noop());
        RefreshGenerations refreshGenerations = new RefreshGenerations(registry);
        PinnedSnapshots pinnedSnapshots = new PinnedSnapshots(manager, refreshGenerations);
        try {
            GitWriter writer = new GitWriter(manager, refreshGenerations, new GitWriteGuard(config), GitSigningService.disabled(), GitTracing.noop(), pinnedSnapshots);

            // active snapshot on /repo must block GC on /repo/.git (same physical git directory)
            GitTransactionHandle tx = new GitTransactionHandle(UUID.randomUUID());
            pinnedSnapshots.begin(tx);
            try {
                pinnedSnapshots.get(tx, "worktree_alias");
                assertThatThrownBy(() -> writer.gc(GcRequest.builder("gitdir_alias", session).setPruneNow(true).build()))
                        .isInstanceOf(TrinoException.class)
                        .extracting(e -> ((TrinoException) e).getErrorCode())
                        .isEqualTo(GIT_CONFLICT.toErrorCode());
            }
            finally {
                pinnedSnapshots.release(tx);
            }

            // dropping and recreating a dynamic schema invalidates stale registrationId during executeWrite
            RepositorySpec firstSpec = registry.createSchema("recreated", Map.of());
            assertThat(refreshGenerations.refresh("recreated")).isTrue();
            assertThat(refreshGenerations.get("recreated")).isGreaterThan(0L);
            manager.dropDynamicSchema("recreated", true);
            refreshGenerations.removeKey(firstSpec.repositoryKey());
            // refreshing a dropped key or unknown schema must not recreate generation entries
            assertThat(refreshGenerations.refreshByKey(firstSpec.repositoryKey())).isFalse();
            assertThat(refreshGenerations.getByKey(firstSpec.repositoryKey())).isEqualTo(0L);
            assertThat(refreshGenerations.refresh("nonexistent_schema")).isFalse();
            assertThat(refreshGenerations.get("nonexistent_schema")).isEqualTo(0L);
            // removeKey on an active/recreated key must preserve its generation
            RepositorySpec secondSpec = registry.createSchema("recreated", Map.of());
            assertThat(refreshGenerations.refresh("recreated")).isTrue();
            long activeGeneration = refreshGenerations.get("recreated");
            refreshGenerations.removeKey(secondSpec.repositoryKey());
            assertThat(refreshGenerations.get("recreated")).isEqualTo(activeGeneration);
            assertThat(secondSpec.registrationId()).isNotEqualTo(firstSpec.registrationId());
            assertThatThrownBy(() -> manager.executeWrite(
                    "recreated",
                    Optional.of(firstSpec.registrationId()),
                    false,
                    _ -> null))
                    .isInstanceOf(TrinoException.class)
                    .extracting(e -> ((TrinoException) e).getErrorCode())
                    .isEqualTo(GIT_CONFLICT.toErrorCode());
            manager.dropDynamicSchema("recreated", true);
        }
        finally {
            manager.close();
        }
    }

    private static String readFileText(Repository repo, RevCommit commit, String path)
            throws Exception
    {
        try (TreeWalk walk = TreeWalk.forPath(repo, path, commit.getTree())) {
            assertThat(walk).as("path %s in commit %s", path, commit.getName()).isNotNull();
            ObjectId blobId = walk.getObjectId(0);
            return new String(repo.open(blobId).getBytes(), UTF_8);
        }
    }

    private static Path createBareRemote(Path barePath)
            throws Exception
    {
        Path workDir = Files.createTempDirectory("trino-git-wf-work-");
        try (Git _ = Git.init().setBare(true).setInitialBranch("main").setDirectory(barePath.toFile()).call();
                Git work = Git.init().setInitialBranch("main").setDirectory(workDir.toFile()).call()) {
            Files.writeString(workDir.resolve("README.md"), "base\n");
            work.add().addFilepattern("README.md").call();
            work.commit().setAuthor("Init", "init@example.com").setCommitter("Init", "init@example.com").setMessage("Initial commit").call();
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
