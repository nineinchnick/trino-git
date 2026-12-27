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
import io.trino.spi.ErrorCodeSupplier;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.type.TimeZoneKey;
import io.trino.testing.TestingConnectorSession;
import org.eclipse.jgit.lib.CommitBuilder;
import org.eclipse.jgit.lib.FileMode;
import org.eclipse.jgit.lib.ObjectId;
import org.eclipse.jgit.lib.ObjectInserter;
import org.eclipse.jgit.lib.ObjectReader;
import org.eclipse.jgit.lib.PersonIdent;
import org.eclipse.jgit.lib.Ref;
import org.eclipse.jgit.lib.RefUpdate;
import org.eclipse.jgit.lib.Repository;
import org.eclipse.jgit.lib.TreeFormatter;
import org.eclipse.jgit.notes.Note;
import org.eclipse.jgit.notes.NoteMap;
import org.eclipse.jgit.revwalk.RevCommit;
import org.eclipse.jgit.revwalk.RevTag;
import org.eclipse.jgit.revwalk.RevWalk;
import org.eclipse.jgit.storage.file.FileRepositoryBuilder;
import org.eclipse.jgit.treewalk.TreeWalk;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import pl.net.was.trino.git.GitWriter.AnnotatedTagSpec;
import pl.net.was.trino.git.GitWriter.CommitInsertRequest;
import pl.net.was.trino.git.GitWriter.CommitRequest;
import pl.net.was.trino.git.GitWriter.FileChange;
import pl.net.was.trino.git.GitWriter.NoteBatchRequest;
import pl.net.was.trino.git.GitWriter.NoteMutation;
import pl.net.was.trino.git.GitWriter.ObjectInsertRequest;
import pl.net.was.trino.git.GitWriter.PlumbingCommitSpec;
import pl.net.was.trino.git.GitWriter.RefBatchEntry;
import pl.net.was.trino.git.GitWriter.RefBatchEntry.RefAction;
import pl.net.was.trino.git.GitWriter.RefBatchRequest;
import pl.net.was.trino.git.GitWriter.TagBatchRequest;
import pl.net.was.trino.git.GitWriter.TagMutation;
import pl.net.was.trino.git.GitWriter.WriteResult;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static io.trino.spi.StandardErrorCode.INVALID_ARGUMENTS;
import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.eclipse.jgit.lib.Constants.OBJ_BLOB;
import static org.eclipse.jgit.lib.Constants.OBJ_COMMIT;
import static pl.net.was.trino.git.GitErrorCode.GIT_CONFLICT;
import static pl.net.was.trino.git.GitErrorCode.GIT_INVALID_REF;
import static pl.net.was.trino.git.GitErrorCode.GIT_NON_FAST_FORWARD;
import static pl.net.was.trino.git.GitErrorCode.GIT_PROTECTED_BRANCH;

public class TestGitWriterDml
{
    private static final GitSessionProperties SESSION_PROPERTIES = new GitSessionProperties();

    @Test
    public void testWriteGuardRefAndModeHelpers()
    {
        assertThat(GitWriteGuard.resolveTagRef("v1.0")).isEqualTo("refs/tags/v1.0");
        assertThat(GitWriteGuard.resolveTagRef("refs/tags/v1.0")).isEqualTo("refs/tags/v1.0");
        assertTrinoError(() -> GitWriteGuard.resolveTagRef("refs/heads/main"), GIT_INVALID_REF);
        assertTrinoError(() -> GitWriteGuard.resolveTagRef("refs/tags/"), GIT_INVALID_REF);

        assertThat(GitWriteGuard.resolveNotesRef("commits")).isEqualTo("refs/notes/commits");
        assertThat(GitWriteGuard.resolveNotesRef("refs/notes/review")).isEqualTo("refs/notes/review");
        assertTrinoError(() -> GitWriteGuard.resolveNotesRef("refs/heads/main"), GIT_INVALID_REF);
        assertTrinoError(() -> GitWriteGuard.resolveNotesRef("refs/notes/"), GIT_INVALID_REF);

        assertThat(GitWriteGuard.parseFileMode(Optional.empty(), Optional.empty())).isEqualTo(FileMode.REGULAR_FILE);
        assertThat(GitWriteGuard.parseFileMode(Optional.of("100755"), Optional.of("executable"))).isEqualTo(FileMode.EXECUTABLE_FILE);
        assertThat(GitWriteGuard.parseFileMode(Optional.empty(), Optional.of("symlink"))).isEqualTo(FileMode.SYMLINK);
        assertTrinoError(() -> GitWriteGuard.parseFileMode(Optional.of("100644"), Optional.of("executable")), INVALID_ARGUMENTS);
        assertTrinoError(() -> GitWriteGuard.parseFileMode(Optional.of("160000"), Optional.empty()), INVALID_ARGUMENTS);
        assertTrinoError(() -> GitWriteGuard.parseObjectId("not-a-sha", "object_id"), INVALID_ARGUMENTS);
        assertTrinoError(() -> GitWriteGuard.parseNonZeroObjectId(ObjectId.zeroId().getName(), "object_id"), INVALID_ARGUMENTS);
        assertTrinoError(() -> GitWriteGuard.validateIdentityValue("author name", "a".repeat(2000)), INVALID_ARGUMENTS);
    }

    @Test
    public void testApplyRefBatchCreateUpdateDeleteAndProtectedGuards(@TempDir Path tempDir)
            throws Exception
    {
        Path bareOrigin = createBareOrigin(tempDir.resolve("origin.git"));
        ObjectId initialCommit = readRefOid(bareOrigin, "refs/heads/main");
        GitConfig config = baseRemoteConfig(bareOrigin, tempDir.resolve("cache"))
                .setAllowProtectedBranchWrites(true)
                .setAllowForcePush(true);

        try (WriterFixture fixture = new WriterFixture(config)) {
            ConnectorSession defaultSession = session(Map.of());
            List<WriteResult> created = fixture.writer.applyRefBatch(RefBatchRequest.builder("default", defaultSession)
                    .setEntries(List.of(
                            RefBatchEntry.builder("refs/heads/b1", RefAction.CREATE)
                                    .setExpectedOldOid(ObjectId.zeroId())
                                    .setNewOid(initialCommit)
                                    .build(),
                            RefBatchEntry.builder("refs/heads/b2", RefAction.CREATE)
                                    .setExpectedOldOid(ObjectId.zeroId())
                                    .setNewOid(initialCommit)
                                    .build()))
                    .build());
            assertThat(created).hasSize(2);
            assertThat(readRefOid(bareOrigin, "refs/heads/b1")).isEqualTo(initialCommit);
            assertThat(readRefOid(bareOrigin, "refs/heads/b2")).isEqualTo(initialCommit);

            // UPDATE with zero OID is rejected instead of acting as DELETE
            assertTrinoError(
                    () -> fixture.writer.applyRefBatch(RefBatchRequest.builder("default", defaultSession)
                            .setEntries(List.of(RefBatchEntry.builder("refs/heads/b2", RefAction.UPDATE)
                                    .setExpectedOldOid(initialCommit)
                                    .setNewOid(ObjectId.zeroId())
                                    .build()))
                            .build()),
                    INVALID_ARGUMENTS);
            assertThat(readRefOid(bareOrigin, "refs/heads/b2")).isEqualTo(initialCommit);

            WriteResult committed = fixture.writer.commitFiles(CommitRequest.builder(
                            "default",
                            session(Map.of("branch", "b1", "commit_message", "Advance b1")))
                    .setChanges(List.of(FileChange.create("new.txt", FileMode.REGULAR_FILE, "hello\n".getBytes(UTF_8))))
                    .build());
            ObjectId secondCommit = committed.newOid();

            // fast-forward update on protected main succeeds even when allow_force_update=true
            ConnectorSession forceSession = session(Map.of("allow_force_update", true));
            fixture.writer.applyRefBatch(RefBatchRequest.builder("default", forceSession)
                    .setEntries(List.of(RefBatchEntry.builder("refs/heads/main", RefAction.UPDATE)
                            .setExpectedOldOid(initialCommit)
                            .setNewOid(secondCommit)
                            .setAllowForce(true)
                            .build()))
                    .build());
            assertThat(readRefOid(bareOrigin, "refs/heads/main")).isEqualTo(secondCommit);

            // non-fast-forward rewind on protected main is blocked even when allow_force_update=true
            assertTrinoError(
                    () -> fixture.writer.applyRefBatch(RefBatchRequest.builder("default", forceSession)
                            .setEntries(List.of(RefBatchEntry.builder("refs/heads/main", RefAction.UPDATE)
                                    .setExpectedOldOid(secondCommit)
                                    .setNewOid(initialCommit)
                                    .setAllowForce(true)
                                    .build()))
                            .build()),
                    GIT_PROTECTED_BRANCH);

            // mixed create + delete fails cleanly before staging on remote_clone with push=true
            assertTrinoError(
                    () -> fixture.writer.applyRefBatch(RefBatchRequest.builder("default", defaultSession)
                            .setEntries(List.of(
                                    RefBatchEntry.builder("refs/heads/b3", RefAction.CREATE)
                                            .setExpectedOldOid(ObjectId.zeroId())
                                            .setNewOid(secondCommit)
                                            .build(),
                                    RefBatchEntry.builder("refs/heads/b2", RefAction.DELETE)
                                            .setExpectedOldOid(initialCommit)
                                            .build()))
                            .build()),
                    NOT_SUPPORTED);
            assertThat(readRefOid(bareOrigin, "refs/heads/b3")).isNull();
            assertThat(readRefOid(bareOrigin, "refs/heads/b2")).isEqualTo(initialCommit);

            // concurrent remote creation at the SAME commit rejects fresh CREATE instead of silently succeeding
            updateRefDirectly(bareOrigin, "refs/heads/raced-same", initialCommit);
            assertTrinoError(
                    () -> fixture.writer.applyRefBatch(RefBatchRequest.builder("default", defaultSession)
                            .setEntries(List.of(
                                    RefBatchEntry.builder("refs/heads/b-other", RefAction.CREATE)
                                            .setExpectedOldOid(ObjectId.zeroId())
                                            .setNewOid(initialCommit)
                                            .build(),
                                    RefBatchEntry.builder("refs/heads/raced-same", RefAction.CREATE)
                                            .setExpectedOldOid(ObjectId.zeroId())
                                            .setNewOid(initialCommit)
                                            .build()))
                            .build()),
                    GIT_NON_FAST_FORWARD);
            assertThat(readRefOid(bareOrigin, "refs/heads/b-other")).isNull();

            // rejected remote batch touching b1 itself preserves b1's earlier pending commit and staging ref
            WriteResult stagedB1 = fixture.writer.commitFiles(CommitRequest.builder(
                            "default",
                            session(Map.of("branch", "b1", "commit_message", "Staged b1", "push", false)))
                    .setChanges(List.of(FileChange.create("staged-b1.txt", FileMode.REGULAR_FILE, "staged".getBytes(UTF_8))))
                    .build());
            ObjectId originalStagedTip = stagedB1.newOid();
            updateRefDirectly(bareOrigin, "refs/heads/raced-after-pending", initialCommit);
            assertTrinoError(
                    () -> fixture.writer.applyRefBatch(RefBatchRequest.builder("default", forceSession)
                            .setEntries(List.of(
                                    RefBatchEntry.builder("refs/heads/b1", RefAction.UPDATE)
                                            .setExpectedOldOid(originalStagedTip)
                                            .setNewOid(secondCommit)
                                            .setAllowForce(true)
                                            .build(),
                                    RefBatchEntry.builder("refs/heads/raced-after-pending", RefAction.CREATE)
                                            .setExpectedOldOid(ObjectId.zeroId())
                                            .setNewOid(initialCommit)
                                            .build()))
                            .build()),
                    GIT_NON_FAST_FORWARD);
            List<WriteResult> pushedPending = fixture.writer.pushPendingRefs("default", defaultSession, Optional.of("refs/heads/b1"), false);
            assertThat(pushedPending).hasSize(1);
            assertThat(readRefOid(bareOrigin, "refs/heads/b1")).isEqualTo(originalStagedTip);
            assertThat(readBlobOid(bareOrigin, "refs/heads/b1", "staged-b1.txt")).isNotNull();

            // atomic multi-delete succeeds
            ObjectId b1Tip = readRefOid(bareOrigin, "refs/heads/b1");
            fixture.writer.applyRefBatch(RefBatchRequest.builder("default", defaultSession)
                    .setEntries(List.of(
                            RefBatchEntry.builder("refs/heads/b1", RefAction.DELETE).setExpectedOldOid(b1Tip).build(),
                            RefBatchEntry.builder("refs/heads/b2", RefAction.DELETE).setExpectedOldOid(initialCommit).build()))
                    .build());
            assertThat(readRefOid(bareOrigin, "refs/heads/b1")).isNull();
            assertThat(readRefOid(bareOrigin, "refs/heads/b2")).isNull();
        }
    }

    @Test
    public void testLocalDirectAtomicBatchLeavesRefsUntouchedOnFailure(@TempDir Path tempDir)
            throws Exception
    {
        Path bareLocal = createBareOrigin(tempDir.resolve("local.git"));
        ObjectId initialCommit = readRefOid(bareLocal, "refs/heads/main");
        GitConfig localConfig = new GitConfig()
                .setUrl(bareLocal.toUri())
                .setCloneMode(RepositoryMode.LOCAL_DIRECT)
                .setCacheDirectory(tempDir.resolve("cache").toFile())
                .setAllowWrites(true)
                .setWritable(true);

        try (WriterFixture fixture = new WriterFixture(localConfig)) {
            ConnectorSession s = session(Map.of());
            // create two branches atomically via BatchRefUpdate
            fixture.writer.applyRefBatch(RefBatchRequest.builder("default", s)
                    .setEntries(List.of(
                            RefBatchEntry.builder("refs/heads/lb1", RefAction.CREATE)
                                    .setExpectedOldOid(ObjectId.zeroId())
                                    .setNewOid(initialCommit)
                                    .build(),
                            RefBatchEntry.builder("refs/heads/lb2", RefAction.CREATE)
                                    .setExpectedOldOid(ObjectId.zeroId())
                                    .setNewOid(initialCommit)
                                    .build()))
                    .build());
            assertThat(readRefOid(bareLocal, "refs/heads/lb1")).isEqualTo(initialCommit);
            assertThat(readRefOid(bareLocal, "refs/heads/lb2")).isEqualTo(initialCommit);

            // create a lock file on lb2 after prevalidation setup so JGit's PackedBatchRefUpdate hits LOCK_FAILURE mid-batch
            Path lb2Lock = bareLocal.resolve("refs/heads/lb2.lock");
            Files.createDirectories(lb2Lock.getParent());
            Files.writeString(lb2Lock, "locked");
            try {
                assertTrinoError(
                        () -> fixture.writer.applyRefBatch(RefBatchRequest.builder("default", s)
                                .setEntries(List.of(
                                        RefBatchEntry.builder("refs/heads/lb3", RefAction.CREATE)
                                                .setExpectedOldOid(ObjectId.zeroId())
                                                .setNewOid(initialCommit)
                                                .build(),
                                        RefBatchEntry.builder("refs/heads/lb2", RefAction.DELETE)
                                                .setExpectedOldOid(initialCommit)
                                                .build()))
                                .build()),
                        GIT_CONFLICT);
            }
            finally {
                Files.deleteIfExists(lb2Lock);
            }
            // atomic PackedBatchRefUpdate aborts the entire batch: lb3 was not created and lb2 remains intact
            assertThat(readRefOid(bareLocal, "refs/heads/lb3")).isNull();
            assertThat(readRefOid(bareLocal, "refs/heads/lb2")).isEqualTo(initialCommit);
        }
    }

    @Test
    public void testApplyTagBatchLightweightAnnotatedUpdateAndDelete(@TempDir Path tempDir)
            throws Exception
    {
        Path bareOrigin = createBareOrigin(tempDir.resolve("origin.git"));
        ObjectId initialCommit = readRefOid(bareOrigin, "refs/heads/main");
        GitConfig config = baseRemoteConfig(bareOrigin, tempDir.resolve("cache"))
                .setAllowForcePush(true);

        try (WriterFixture fixture = new WriterFixture(config)) {
            ConnectorSession defaultSession = session(Map.of());
            List<WriteResult> created = fixture.writer.applyTagBatch(TagBatchRequest.builder("default", defaultSession)
                    .setMutations(List.of(
                            TagMutation.builder("v1.0-light", TagMutation.TagAction.CREATE)
                                    .setExplicitTargetOid(initialCommit)
                                    .build(),
                            TagMutation.builder("refs/tags/v1.0-ann", TagMutation.TagAction.CREATE)
                                    .setExplicitTargetOid(initialCommit)
                                    .setAnnotatedTag(AnnotatedTagSpec.builder("Release 1.0")
                                            .setTaggerName("Release Bot")
                                            .setTaggerEmail("bot@example.com")
                                            .build())
                                    .build()))
                    .build());
            assertThat(created).hasSize(2);
            assertThat(readRefOid(bareOrigin, "refs/tags/v1.0-light")).isEqualTo(initialCommit);

            ObjectId annTagOid = readRefOid(bareOrigin, "refs/tags/v1.0-ann");
            assertThat(annTagOid).isNotEqualTo(initialCommit);
            try (Repository origin = openBare(bareOrigin);
                    RevWalk walk = new RevWalk(origin)) {
                RevTag tag = walk.parseTag(annTagOid);
                assertThat(tag.getObject().getId()).isEqualTo(initialCommit);
                assertThat(tag.getFullMessage()).isEqualTo("Release 1.0");
                assertThat(tag.getTaggerIdent().getName()).isEqualTo("Release Bot");
            }

            // concurrent remote tag at same commit rejects fresh CREATE
            updateRefDirectly(bareOrigin, "refs/tags/raced-tag", initialCommit);
            assertTrinoError(
                    () -> fixture.writer.applyTagBatch(TagBatchRequest.builder("default", defaultSession)
                            .setMutations(List.of(TagMutation.builder("raced-tag", TagMutation.TagAction.CREATE)
                                    .setExpectedOldOid(ObjectId.zeroId())
                                    .setExplicitTargetOid(initialCommit)
                                    .build()))
                            .build()),
                    GIT_NON_FAST_FORWARD);

            // duplicate create rejected
            assertTrinoError(
                    () -> fixture.writer.applyTagBatch(TagBatchRequest.builder("default", defaultSession)
                            .setMutations(List.of(TagMutation.builder("v1.0-light", TagMutation.TagAction.CREATE)
                                    .setExplicitTargetOid(initialCommit)
                                    .build()))
                            .build()),
                    GIT_CONFLICT);

            // update rejected without session allow_force_update
            assertTrinoError(
                    () -> fixture.writer.applyTagBatch(TagBatchRequest.builder("default", defaultSession)
                            .setMutations(List.of(TagMutation.builder("v1.0-ann", TagMutation.TagAction.UPDATE)
                                    .setExpectedOldOid(annTagOid)
                                    .setAnnotatedTag(AnnotatedTagSpec.builder("Updated 1.0").build())
                                    .build()))
                            .build()),
                    GIT_NON_FAST_FORWARD);

            // update annotated tag message preserves underlying commit (does not wrap old tag object)
            ConnectorSession forceSession = session(Map.of("allow_force_update", true));
            fixture.writer.applyTagBatch(TagBatchRequest.builder("default", forceSession)
                    .setMutations(List.of(TagMutation.builder("v1.0-ann", TagMutation.TagAction.UPDATE)
                            .setExpectedOldOid(annTagOid)
                            .setAnnotatedTag(AnnotatedTagSpec.builder("Updated 1.0").build())
                            .build()))
                    .build());
            ObjectId updatedTagOid = readRefOid(bareOrigin, "refs/tags/v1.0-ann");
            try (Repository origin = openBare(bareOrigin);
                    RevWalk walk = new RevWalk(origin)) {
                RevTag tag = walk.parseTag(updatedTagOid);
                assertThat(tag.getObject().getId()).isEqualTo(initialCommit);
                assertThat(tag.getFullMessage()).isEqualTo("Updated 1.0");
            }

            // delete both tags atomically
            fixture.writer.applyTagBatch(TagBatchRequest.builder("default", defaultSession)
                    .setMutations(List.of(
                            TagMutation.builder("v1.0-light", TagMutation.TagAction.DELETE)
                                    .setExpectedOldOid(initialCommit)
                                    .build(),
                            TagMutation.builder("v1.0-ann", TagMutation.TagAction.DELETE)
                                    .setExpectedOldOid(updatedTagOid)
                                    .build()))
                    .build());
            assertThat(readRefOid(bareOrigin, "refs/tags/v1.0-light")).isNull();
            assertThat(readRefOid(bareOrigin, "refs/tags/v1.0-ann")).isNull();
        }
    }

    @Test
    public void testApplyNoteBatchInsertUpdateDeleteAndGuards(@TempDir Path tempDir)
            throws Exception
    {
        Path bareOrigin = createBareOrigin(tempDir.resolve("origin.git"));
        ObjectId initialCommit = readRefOid(bareOrigin, "refs/heads/main");
        ObjectId initialTree = readTreeOid(bareOrigin, initialCommit);

        // default fetch-refspecs excludes refs/notes/* so remote note writes are rejected
        GitConfig defaultRefspecs = baseRemoteConfig(bareOrigin, tempDir.resolve("cache1"));
        try (WriterFixture fixture = new WriterFixture(defaultRefspecs)) {
            assertTrinoError(
                    () -> fixture.writer.applyNoteBatch(NoteBatchRequest.builder("default", session(Map.of("commit_message", "Add note")))
                            .setMutations(List.of(NoteMutation.builder("refs/notes/commits", initialCommit, NoteMutation.NoteAction.INSERT)
                                    .setContents("initial note")
                                    .build()))
                            .build()),
                    NOT_SUPPORTED);
        }

        GitConfig withNotesRefspec = baseRemoteConfig(bareOrigin, tempDir.resolve("cache2"))
                .setFetchRefspecs(List.of(
                        "+refs/heads/*:refs/heads/*",
                        "+refs/tags/*:refs/tags/*",
                        "+refs/notes/*:refs/notes/*"));
        try (WriterFixture fixture = new WriterFixture(withNotesRefspec)) {
            // missing commit_message rejected when allow-auto-commit-message=false
            assertTrinoError(
                    () -> fixture.writer.applyNoteBatch(NoteBatchRequest.builder("default", session(Map.of()))
                            .setMutations(List.of(NoteMutation.builder("commits", initialCommit, NoteMutation.NoteAction.INSERT)
                                    .setContents("no msg")
                                    .build()))
                            .build()),
                    INVALID_ARGUMENTS);

            ConnectorSession s = session(Map.of("commit_message", "Update notes"));
            fixture.writer.applyNoteBatch(NoteBatchRequest.builder("default", s)
                    .setMutations(List.of(
                            NoteMutation.builder("commits", initialCommit, NoteMutation.NoteAction.INSERT)
                                    .setContents("first note")
                                    .build(),
                            NoteMutation.builder("refs/notes/review", initialCommit, NoteMutation.NoteAction.INSERT)
                                    .setContents("LGTM")
                                    .build()))
                    .build());

            ObjectId noteBlobId = readNoteBlobId(bareOrigin, "refs/notes/commits", initialCommit);
            assertThat(readNoteText(bareOrigin, "refs/notes/commits", initialCommit)).contains("first note");
            assertThat(readNoteText(bareOrigin, "refs/notes/review", initialCommit)).contains("LGTM");

            // duplicate insert rejected
            assertTrinoError(
                    () -> fixture.writer.applyNoteBatch(NoteBatchRequest.builder("default", s)
                            .setMutations(List.of(NoteMutation.builder("refs/notes/commits", initialCommit, NoteMutation.NoteAction.INSERT)
                                    .setContents("duplicate")
                                    .build()))
                            .build()),
                    GIT_CONFLICT);

            // CAS mismatch on update rejected
            assertTrinoError(
                    () -> fixture.writer.applyNoteBatch(NoteBatchRequest.builder("default", s)
                            .setMutations(List.of(NoteMutation.builder("refs/notes/commits", initialCommit, NoteMutation.NoteAction.UPDATE)
                                    .setExpectedNoteObjectId(initialCommit)
                                    .setContents("stale update")
                                    .build()))
                            .build()),
                    GIT_CONFLICT);

            // CAS update succeeds
            fixture.writer.applyNoteBatch(NoteBatchRequest.builder("default", s)
                    .setMutations(List.of(NoteMutation.builder("refs/notes/commits", initialCommit, NoteMutation.NoteAction.UPDATE)
                            .setExpectedNoteObjectId(noteBlobId)
                            .setContents("updated note")
                            .build()))
                    .build());
            assertThat(readNoteText(bareOrigin, "refs/notes/commits", initialCommit)).contains("updated note");
            ObjectId updatedBlobId = readNoteBlobId(bareOrigin, "refs/notes/commits", initialCommit);

            // CAS delete succeeds
            fixture.writer.applyNoteBatch(NoteBatchRequest.builder("default", s)
                    .setMutations(List.of(NoteMutation.builder("refs/notes/commits", initialCommit, NoteMutation.NoteAction.DELETE)
                            .setExpectedNoteObjectId(updatedBlobId)
                            .build()))
                    .build());
            assertThat(readNoteText(bareOrigin, "refs/notes/commits", initialCommit)).isEmpty();
        }

        // tree-backed notes ref rejected explicitly
        updateRefDirectly(bareOrigin, "refs/notes/tree-only", initialTree);
        GitConfig localNotesConfig = new GitConfig()
                .setUrl(bareOrigin.toUri())
                .setCloneMode(RepositoryMode.LOCAL_DIRECT)
                .setCacheDirectory(tempDir.resolve("cache3").toFile())
                .setAllowWrites(true)
                .setWritable(true)
                .setAllowAutoCommitMessage(true);
        try (WriterFixture fixture = new WriterFixture(localNotesConfig)) {
            assertTrinoError(
                    () -> fixture.writer.applyNoteBatch(NoteBatchRequest.builder("default", session(Map.of()))
                            .setMutations(List.of(NoteMutation.builder("refs/notes/tree-only", initialCommit, NoteMutation.NoteAction.INSERT)
                                    .setContents("blocked")
                                    .build()))
                            .build()),
                    NOT_SUPPORTED);
        }
    }

    @Test
    public void testFileCreateCopyBlobAndPendingMergeGuard(@TempDir Path tempDir)
            throws Exception
    {
        Path bareOrigin = createBareOrigin(tempDir.resolve("origin.git"));
        ObjectId initialCommit = readRefOid(bareOrigin, "refs/heads/main");
        GitConfig config = baseRemoteConfig(bareOrigin, tempDir.resolve("cache"));

        try (WriterFixture fixture = new WriterFixture(config)) {
            fixture.writer.applyRefBatch(RefBatchRequest.builder("default", session(Map.of()))
                    .setEntries(List.of(RefBatchEntry.builder("refs/heads/feature", RefAction.CREATE)
                            .setExpectedOldOid(ObjectId.zeroId())
                            .setNewOid(initialCommit)
                            .build()))
                    .build());

            // create rejects existing README.md
            assertTrinoError(
                    () -> fixture.writer.commitFiles(CommitRequest.builder(
                                    "default",
                                    session(Map.of("branch", "feature", "commit_message", "Duplicate create")))
                            .setChanges(List.of(FileChange.create("README.md", FileMode.REGULAR_FILE, "clash".getBytes(UTF_8))))
                            .build()),
                    GIT_CONFLICT);

            ObjectId readmeBlobId = readBlobOid(bareOrigin, "refs/heads/feature", "README.md");
            // rename + chmod via copyBlob preserves exact blob OID
            fixture.writer.commitFiles(CommitRequest.builder(
                            "default",
                            session(Map.of("branch", "feature", "commit_message", "Rename and chmod")))
                    .setChanges(List.of(
                            FileChange.delete("README.md"),
                            FileChange.copyBlob("README.sh", FileMode.EXECUTABLE_FILE, readmeBlobId, true)))
                    .build());
            assertThat(readBlobOid(bareOrigin, "refs/heads/feature", "README.md")).isNull();
            assertThat(readBlobOid(bareOrigin, "refs/heads/feature", "README.sh")).isEqualTo(readmeBlobId);

            // push=false stages commit; captureBranchHeadForMerge rejects unpushed branch
            fixture.writer.commitFiles(CommitRequest.builder(
                            "default",
                            session(Map.of("branch", "feature", "commit_message", "Staged commit", "push", false)))
                    .setChanges(List.of(FileChange.create("staged.txt", FileMode.REGULAR_FILE, "pending".getBytes(UTF_8))))
                    .build());
            assertTrinoError(
                    () -> fixture.writer.captureBranchHeadForMerge("default", session(Map.of("branch", "feature")), false),
                    GIT_CONFLICT);
        }
    }

    @Test
    public void testPlumbingObjectsAndCommitsAtomicityLocalDirectAndRemoteStaged(@TempDir Path tempDir)
            throws Exception
    {
        Path bareOrigin = createBareOrigin(tempDir.resolve("origin.git"));
        ObjectId initialCommit = readRefOid(bareOrigin, "refs/heads/main");
        ObjectId initialTree = readTreeOid(bareOrigin, initialCommit);

        // local_direct writes objects and commits directly into the repo
        GitConfig localConfig = new GitConfig()
                .setUrl(bareOrigin.toUri())
                .setCloneMode(RepositoryMode.LOCAL_DIRECT)
                .setCacheDirectory(tempDir.resolve("cache-local").toFile())
                .setAllowWrites(true)
                .setWritable(true)
                .setIncludeQueryIdTrailer(false);
        try (WriterFixture fixture = new WriterFixture(localConfig)) {
            ConnectorSession s = session(Map.of());
            List<ObjectId> blobs = fixture.writer.insertObjects(ObjectInsertRequest.builder("default", s)
                    .setBlobs(List.of("hello plumbing\n".getBytes(UTF_8)))
                    .build());
            assertThat(blobs).hasSize(1);
            try (Repository repo = openBare(bareOrigin)) {
                assertThat(repo.getObjectDatabase().has(blobs.getFirst())).isTrue();
            }

            // failed commit batch (valid first commit + invalid second tree) must leave zero commits in ODB
            Instant fixedTime = Instant.ofEpochSecond(1_700_000_500L);
            ObjectId wouldBeFirstId;
            try (ObjectInserter.Formatter formatter = new ObjectInserter.Formatter()) {
                PersonIdent ident = new PersonIdent("user", "user@trino.local", fixedTime, ZoneOffset.UTC);
                CommitBuilder cb = new CommitBuilder();
                cb.setTreeId(initialTree);
                cb.setAuthor(ident);
                cb.setCommitter(ident);
                cb.setEncoding(UTF_8);
                cb.setMessage("Should not be written\n");
                wouldBeFirstId = formatter.idFor(OBJ_COMMIT, cb.build());
            }
            assertTrinoError(
                    () -> fixture.writer.insertCommits(CommitInsertRequest.builder("default", s)
                            .setTimestamp(fixedTime)
                            .setCommits(List.of(
                                    PlumbingCommitSpec.builder(initialTree, "Should not be written").build(),
                                    PlumbingCommitSpec.builder(ObjectId.fromString("deadbeefdeadbeefdeadbeefdeadbeefdeadbeef"), "Bad tree").build()))
                            .build()),
                    INVALID_ARGUMENTS);
            try (Repository repo = openBare(bareOrigin)) {
                assertThat(repo.getObjectDatabase().has(wouldBeFirstId)).isFalse();
            }

            // orphan commit + child commit
            List<ObjectId> commits = fixture.writer.insertCommits(CommitInsertRequest.builder("default", s)
                    .setCommits(List.of(
                            PlumbingCommitSpec.builder(initialTree, "Orphan commit").build(),
                            PlumbingCommitSpec.builder(initialTree, "Child commit")
                                    .setParents(List.of(initialCommit))
                                    .setAuthorName("Alice")
                                    .setAuthorEmail("alice@example.com")
                                    .build()))
                    .build());
            assertThat(commits).hasSize(2);
            try (Repository repo = openBare(bareOrigin);
                    RevWalk walk = new RevWalk(repo)) {
                RevCommit orphan = walk.parseCommit(commits.get(0));
                assertThat(orphan.getParentCount()).isEqualTo(0);
                assertThat(orphan.getTree().getId()).isEqualTo(initialTree);
                RevCommit child = walk.parseCommit(commits.get(1));
                assertThat(child.getParentCount()).isEqualTo(1);
                assertThat(child.getParent(0).getId()).isEqualTo(initialCommit);
                assertThat(child.getAuthorIdent().getName()).isEqualTo("Alice");
            }
        }

        // remote_clone rejects push=true for unreferenced objects/commits, stages when push=false, then branch push publishes
        GitConfig remoteConfig = baseRemoteConfig(bareOrigin, tempDir.resolve("cache-remote"));
        try (WriterFixture fixture = new WriterFixture(remoteConfig)) {
            assertTrinoError(
                    () -> fixture.writer.insertObjects(ObjectInsertRequest.builder("default", session(Map.of()))
                            .setBlobs(List.of("x".getBytes(UTF_8)))
                            .build()),
                    INVALID_ARGUMENTS);
            assertTrinoError(
                    () -> fixture.writer.insertCommits(CommitInsertRequest.builder("default", session(Map.of()))
                            .setCommits(List.of(PlumbingCommitSpec.builder(initialTree, "unpushed").build()))
                            .build()),
                    INVALID_ARGUMENTS);

            ConnectorSession stagedSession = session(Map.of("push", false));
            List<ObjectId> stagedCommits = fixture.writer.insertCommits(CommitInsertRequest.builder("default", stagedSession)
                    .setCommits(List.of(PlumbingCommitSpec.builder(initialTree, "Staged plumbing commit")
                            .setParents(List.of(initialCommit))
                            .build()))
                    .build());
            assertThat(stagedCommits).hasSize(1);
            ObjectId stagedCommitId = stagedCommits.getFirst();

            // creating a branch pointing to the staged commit with push=true publishes it to origin
            fixture.writer.applyRefBatch(RefBatchRequest.builder("default", session(Map.of()))
                    .setEntries(List.of(RefBatchEntry.builder("refs/heads/from-plumbing", RefAction.CREATE)
                            .setExpectedOldOid(ObjectId.zeroId())
                            .setNewOid(stagedCommitId)
                            .build()))
                    .build());
            assertThat(readRefOid(bareOrigin, "refs/heads/from-plumbing")).isEqualTo(stagedCommitId);
        }
    }

    private static GitConfig baseRemoteConfig(Path bareOrigin, Path cacheDir)
    {
        return new GitConfig()
                .setUrl(bareOrigin.toUri())
                .setCacheDirectory(cacheDir.toFile())
                .setFetchInterval(new Duration(1, SECONDS))
                .setAllowWrites(true)
                .setWritable(true);
    }

    private static ConnectorSession session(Map<String, Object> properties)
    {
        return TestingConnectorSession.builder()
                .setTimeZoneKey(TimeZoneKey.UTC_KEY)
                .setPropertyMetadata(SESSION_PROPERTIES.getSessionProperties())
                .setPropertyValues(properties)
                .build();
    }

    private static Path createBareOrigin(Path bareDir)
            throws IOException
    {
        Files.createDirectories(bareDir);
        try (Repository repo = new FileRepositoryBuilder()
                .setGitDir(bareDir.toFile())
                .setBare()
                .build()) {
            repo.create(true);
            try (ObjectInserter inserter = repo.newObjectInserter()) {
                ObjectId blobId = inserter.insert(OBJ_BLOB, "hello world\n".getBytes(UTF_8));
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

    private static void updateRefDirectly(Path bareDir, String refName, ObjectId target)
            throws IOException
    {
        try (Repository repo = openBare(bareDir)) {
            RefUpdate update = repo.updateRef(refName);
            update.setNewObjectId(target);
            update.setForceUpdate(true);
            update.update();
        }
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

    private static ObjectId readBlobOid(Path bareDir, String refName, String path)
            throws IOException
    {
        try (Repository repo = openBare(bareDir);
                RevWalk walk = new RevWalk(repo)) {
            Ref ref = repo.exactRef(refName);
            RevCommit commit = walk.parseCommit(ref.getObjectId());
            try (TreeWalk treeWalk = TreeWalk.forPath(repo, path, commit.getTree())) {
                return treeWalk == null ? null : treeWalk.getObjectId(0);
            }
        }
    }

    private static ObjectId readNoteBlobId(Path bareDir, String noteRef, ObjectId targetOid)
            throws IOException
    {
        try (Repository repo = openBare(bareDir);
                RevWalk walk = new RevWalk(repo);
                ObjectReader reader = repo.newObjectReader()) {
            Ref ref = repo.exactRef(noteRef);
            if (ref == null) {
                return null;
            }
            Note note = NoteMap.read(reader, walk.parseCommit(ref.getObjectId())).getNote(targetOid);
            return note == null ? null : note.getData().copy();
        }
    }

    private static Optional<String> readNoteText(Path bareDir, String noteRef, ObjectId targetOid)
            throws IOException
    {
        ObjectId blobId = readNoteBlobId(bareDir, noteRef, targetOid);
        if (blobId == null) {
            return Optional.empty();
        }
        try (Repository repo = openBare(bareDir)) {
            return Optional.of(new String(repo.open(blobId).getBytes(), UTF_8));
        }
    }

    private static void assertTrinoError(Runnable action, ErrorCodeSupplier expected)
    {
        assertThatThrownBy(action::run)
                .isInstanceOf(TrinoException.class)
                .extracting(e -> ((TrinoException) e).getErrorCode())
                .isEqualTo(expected.toErrorCode());
    }

    private static final class WriterFixture
            implements AutoCloseable
    {
        final GitRepositoryManager repositoryManager;
        final RefreshGenerations refreshGenerations;
        final GitWriteGuard writeGuard;
        final GitWriter writer;

        WriterFixture(GitConfig config)
        {
            this.repositoryManager = new GitRepositoryManager(config);
            this.refreshGenerations = new RefreshGenerations(config);
            this.writeGuard = new GitWriteGuard(config);
            this.writer = new GitWriter(repositoryManager, refreshGenerations, writeGuard);
        }

        @Override
        public void close()
        {
            repositoryManager.close();
        }
    }
}
