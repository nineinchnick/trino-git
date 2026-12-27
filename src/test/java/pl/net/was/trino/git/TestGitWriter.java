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

import io.airlift.units.DataSize;
import io.airlift.units.Duration;
import io.trino.spi.ErrorCodeSupplier;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.RetryMode;
import io.trino.spi.type.TimeZoneKey;
import io.trino.testing.TestingConnectorSession;
import org.eclipse.jgit.api.Git;
import org.eclipse.jgit.lib.CommitBuilder;
import org.eclipse.jgit.lib.FileMode;
import org.eclipse.jgit.lib.GpgConfig;
import org.eclipse.jgit.lib.GpgSignature;
import org.eclipse.jgit.lib.ObjectId;
import org.eclipse.jgit.lib.ObjectInserter;
import org.eclipse.jgit.lib.PersonIdent;
import org.eclipse.jgit.lib.Ref;
import org.eclipse.jgit.lib.RefUpdate;
import org.eclipse.jgit.lib.Repository;
import org.eclipse.jgit.lib.Signer;
import org.eclipse.jgit.lib.StoredConfig;
import org.eclipse.jgit.lib.TagBuilder;
import org.eclipse.jgit.lib.TreeFormatter;
import org.eclipse.jgit.revwalk.RevCommit;
import org.eclipse.jgit.revwalk.RevWalk;
import org.eclipse.jgit.storage.file.FileRepositoryBuilder;
import org.eclipse.jgit.transport.CredentialsProvider;
import org.eclipse.jgit.treewalk.TreeWalk;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import pl.net.was.trino.git.GitWriter.BranchHead;
import pl.net.was.trino.git.GitWriter.CommitRequest;
import pl.net.was.trino.git.GitWriter.FileChange;
import pl.net.was.trino.git.GitWriter.RefUpdateRequest;
import pl.net.was.trino.git.GitWriter.WriteResult;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;

import static com.google.common.io.MoreFiles.deleteRecursively;
import static com.google.common.io.RecursiveDeleteOption.ALLOW_INSECURE;
import static io.airlift.units.DataSize.Unit.KILOBYTE;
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
import static pl.net.was.trino.git.GitErrorCode.GIT_OPEN_ERROR;
import static pl.net.was.trino.git.GitErrorCode.GIT_PROTECTED_BRANCH;
import static pl.net.was.trino.git.GitErrorCode.GIT_PUSH_ERROR;
import static pl.net.was.trino.git.GitErrorCode.GIT_REPOSITORY_NOT_FOUND;
import static pl.net.was.trino.git.GitErrorCode.GIT_WRITE_DISABLED;

public class TestGitWriter
{
    private static final GitSessionProperties SESSION_PROPERTIES = new GitSessionProperties();
    private static final long CONCURRENCY_TIMEOUT_SECONDS = 15;

    @Test
    public void testWriteDisabledByDefault(@TempDir Path tempDir)
            throws Exception
    {
        Path bareOrigin = createBareOrigin(tempDir.resolve("origin.git"));
        GitConfig disabledCatalog = baseRemoteConfig(bareOrigin, tempDir.resolve("cache1"))
                .setAllowWrites(false)
                .setWritable(true);
        try (WriterFixture fixture = new WriterFixture(disabledCatalog)) {
            assertTrinoError(
                    () -> fixture.writer.commitFiles(CommitRequest.builder("default", session(Map.of("branch", "feature", "commit_message", "blocked")))
                            .setChanges(List.of(FileChange.upsert("new.txt", "data".getBytes(UTF_8))))
                            .build()),
                    GIT_WRITE_DISABLED);
        }

        GitConfig disabledRepo = baseRemoteConfig(bareOrigin, tempDir.resolve("cache2"))
                .setAllowWrites(true)
                .setWritable(false);
        try (WriterFixture fixture = new WriterFixture(disabledRepo)) {
            assertTrinoError(
                    () -> fixture.writer.commitFiles(CommitRequest.builder("default", session(Map.of("branch", "feature", "commit_message", "blocked")))
                            .setChanges(List.of(FileChange.upsert("new.txt", "data".getBytes(UTF_8))))
                            .build()),
                    GIT_WRITE_DISABLED);
        }
    }

    @Test
    public void testInCoreCommitModesTrailerAndRefresh(@TempDir Path tempDir)
            throws Exception
    {
        Path bareOrigin = createBareOrigin(tempDir.resolve("origin.git"));
        GitConfig config = baseRemoteConfig(bareOrigin, tempDir.resolve("cache"))
                .setAllowWrites(true)
                .setWritable(true);

        try (WriterFixture fixture = new WriterFixture(config)) {
            long beforeGen = fixture.refreshGenerations.get("default");
            ConnectorSession session = TestingConnectorSession.builder()
                    .setPropertyMetadata(SESSION_PROPERTIES.getSessionProperties())
                    .setTimeZoneKey(TimeZoneKey.getTimeZoneKey("Europe/Warsaw"))
                    .setPropertyValues(Map.of(
                            GitSessionProperties.BRANCH, "feature",
                            GitSessionProperties.COMMIT_MESSAGE, "Add scripts and remove old file",
                            GitSessionProperties.AUTHOR_NAME, "Ada Lovelace",
                            GitSessionProperties.AUTHOR_EMAIL, "ada@example.org"))
                    .build();

            WriteResult result = fixture.writer.commitFiles(CommitRequest.builder("default", session)
                    .setChanges(List.of(
                            FileChange.upsert("bin/run.sh", FileMode.EXECUTABLE_FILE, "#!/bin/sh\necho hi\n".getBytes(UTF_8)),
                            FileChange.upsert("link.txt", FileMode.SYMLINK, "README.md".getBytes(UTF_8)),
                            FileChange.upsert("README.md", "updated\n".getBytes(UTF_8)),
                            FileChange.delete("dir/old.txt")))
                    .setTimestamp(Instant.parse("2026-06-15T10:00:00Z"))
                    .build());

            assertThat(result.fullRefName()).isEqualTo("refs/heads/feature");
            assertThat(result.pushed()).isTrue();
            assertThat(result.newOid()).isNotEqualTo(result.oldOid());
            assertThat(fixture.refreshGenerations.get("default")).isGreaterThan(beforeGen);

            try (Repository origin = openBare(bareOrigin);
                    RevWalk walk = new RevWalk(origin)) {
                assertThat(origin.exactRef("refs/heads/feature").getObjectId()).isEqualTo(result.newOid());
                RevCommit commit = walk.parseCommit(result.newOid());
                assertThat(commit.getParentCount()).isEqualTo(1);
                assertThat(commit.getParent(0).getId()).isEqualTo(result.oldOid());
                assertThat(commit.getAuthorIdent().getName()).isEqualTo("Ada Lovelace");
                assertThat(commit.getAuthorIdent().getEmailAddress()).isEqualTo("ada@example.org");
                assertThat(commit.getAuthorIdent().getZoneOffset().getTotalSeconds()).isEqualTo(2 * 3600);
                assertThat(commit.getCommitterIdent().getName()).isEqualTo(session.getUser());
                assertThat(commit.getFullMessage()).contains("Add scripts and remove old file");
                assertThat(commit.getFooterLines("Trino-Query-Id")).containsExactly(session.getQueryId());

                assertThat(readFileMode(origin, commit, "bin/run.sh")).isEqualTo(FileMode.EXECUTABLE_FILE);
                assertThat(readFileText(origin, commit, "bin/run.sh")).isEqualTo("#!/bin/sh\necho hi\n");
                assertThat(readFileMode(origin, commit, "link.txt")).isEqualTo(FileMode.SYMLINK);
                assertThat(readFileText(origin, commit, "link.txt")).isEqualTo("README.md");
                assertThat(readFileText(origin, commit, "README.md")).isEqualTo("updated\n");
                assertThat(hasPath(origin, commit, "dir/old.txt")).isFalse();
            }
        }
    }

    @Test
    public void testBranchCreationEmptyCommitMergeAndSignerSanitization(@TempDir Path tempDir)
            throws Exception
    {
        Path bareOrigin = createBareOrigin(tempDir.resolve("origin.git"));
        GitConfig config = baseRemoteConfig(bareOrigin, tempDir.resolve("cache"))
                .setAllowWrites(true)
                .setWritable(true);

        try (WriterFixture fixture = new WriterFixture(config)) {
            ConnectorSession defaultSession = session(Map.of(
                    GitSessionProperties.BRANCH, "brand-new",
                    GitSessionProperties.COMMIT_MESSAGE, "Create branch"));

            assertTrinoError(
                    () -> fixture.writer.commitFiles(CommitRequest.builder("default", defaultSession)
                            .setChanges(List.of(FileChange.upsert("hello.txt", "world".getBytes(UTF_8))))
                            .build()),
                    GIT_INVALID_REF);

            WriteResult created = fixture.writer.commitFiles(CommitRequest.builder("default", defaultSession)
                    .setCreateBranchIfMissing(true)
                    .setChanges(List.of(FileChange.upsert("hello.txt", "world".getBytes(UTF_8))))
                    .build());
            assertThat(created.oldOid()).isEqualTo(ObjectId.zeroId());
            assertThat(created.pushed()).isTrue();

            ConnectorSession featureSession = session(Map.of(
                    GitSessionProperties.BRANCH, "brand-new",
                    GitSessionProperties.COMMIT_MESSAGE, "Empty commit"));
            assertTrinoError(
                    () -> fixture.writer.commitFiles(CommitRequest.builder("default", featureSession)
                            .setChanges(List.of(FileChange.upsert("hello.txt", "world".getBytes(UTF_8))))
                            .build()),
                    INVALID_ARGUMENTS);

            // signer failure must not leak sensitive details in message or causal chain
            Signer failingSigner = new Signer()
            {
                @Override
                public GpgSignature sign(Repository repo, GpgConfig gpgConfig, byte[] data, PersonIdent committer, String signingKey, CredentialsProvider credentialsProvider)
                {
                    throw new IllegalStateException("SECRET_SIGNING_PASSPHRASE_12345");
                }

                @Override
                public boolean canLocateSigningKey(Repository repo, GpgConfig gpgConfig, PersonIdent committer, String signingKey, CredentialsProvider credentialsProvider)
                {
                    return true;
                }
            };
            assertThatThrownBy(() -> fixture.writer.commitFiles(CommitRequest.builder("default", featureSession)
                    .setAllowEmptyCommit(true)
                    .setSigner(failingSigner)
                    .build()))
                    .isInstanceOf(TrinoException.class)
                    .satisfies(error -> {
                        assertThat(((TrinoException) error).getErrorCode()).isEqualTo(GIT_OPEN_ERROR.toErrorCode());
                        assertNoSecretInChain(error, "SECRET_SIGNING_PASSPHRASE_12345");
                    });

            Signer testSigner = new Signer()
            {
                @Override
                public GpgSignature sign(Repository repo, GpgConfig gpgConfig, byte[] data, PersonIdent committer, String signingKey, CredentialsProvider credentialsProvider)
                {
                    return new GpgSignature("-----BEGIN PGP SIGNATURE-----\nfake\n-----END PGP SIGNATURE-----\n".getBytes(UTF_8));
                }

                @Override
                public boolean canLocateSigningKey(Repository repo, GpgConfig gpgConfig, PersonIdent committer, String signingKey, CredentialsProvider credentialsProvider)
                {
                    return true;
                }
            };
            WriteResult emptySigned = fixture.writer.commitFiles(CommitRequest.builder("default", featureSession)
                    .setAllowEmptyCommit(true)
                    .setSigner(testSigner)
                    .build());

            BranchHead featureHead = fixture.writer.captureBranchHead("default", session(Map.of()), Optional.of("feature"), false);
            assertThat(featureHead.fullRefName()).isEqualTo("refs/heads/feature");
            WriteResult mergeResult = fixture.writer.commitFiles(CommitRequest.builder("default", featureSession)
                    .setMessage("Merge feature into brand-new")
                    .setAdditionalParents(List.of(featureHead.objectId()))
                    .setChanges(List.of(FileChange.upsert("merged.txt", "yes".getBytes(UTF_8))))
                    .build());

            try (Repository origin = openBare(bareOrigin);
                    RevWalk walk = new RevWalk(origin)) {
                RevCommit signedCommit = walk.parseCommit(emptySigned.newOid());
                assertThat(GitSignatures.isSigned(signedCommit.getRawGpgSignature())).isTrue();
                assertThat(GitSignatures.signatureType(signedCommit.getRawGpgSignature())).contains("gpg");

                RevCommit mergeCommit = walk.parseCommit(mergeResult.newOid());
                assertThat(mergeCommit.getParentCount()).isEqualTo(2);
                assertThat(mergeCommit.getParent(0).getId()).isEqualTo(emptySigned.newOid());
                assertThat(mergeCommit.getParent(1).getId()).isEqualTo(featureHead.objectId());
            }
        }
    }

    @Test
    public void testCaptureBranchHeadPinsBranchIdentityAcrossHeadSwitch(@TempDir Path tempDir)
            throws Exception
    {
        Path bareOrigin = createBareOrigin(tempDir.resolve("origin.git"));
        GitConfig config = baseRemoteConfig(bareOrigin, tempDir.resolve("cache"))
                .setAllowWrites(true)
                .setWritable(true)
                .setProtectedBranches(List.of());

        try (WriterFixture fixture = new WriterFixture(config)) {
            // main and feature initially share the exact same tip; HEAD points to refs/heads/main
            BranchHead captured = fixture.writer.captureBranchHead("default", session(Map.of()), Optional.empty(), false);
            assertThat(captured.fullRefName()).isEqualTo("refs/heads/main");

            // switch HEAD on origin to feature (same commit OID as main)
            try (Repository origin = openBare(bareOrigin)) {
                origin.updateRef("HEAD").link("refs/heads/feature");
            }
            // expectedOldOid without pinned branch is rejected
            assertTrinoError(
                    () -> fixture.writer.commitFiles(CommitRequest.builder("default", session(Map.of(GitSessionProperties.COMMIT_MESSAGE, "unpinned")))
                            .setExpectedOldOid(captured.objectId())
                            .setChanges(List.of(FileChange.upsert("unpinned.txt", "x".getBytes(UTF_8))))
                            .build()),
                    INVALID_ARGUMENTS);

            // passing BranchHead preserves refs/heads/main even after HEAD switched to feature
            WriteResult result = fixture.writer.commitFiles(CommitRequest.builder("default", session(Map.of(GitSessionProperties.COMMIT_MESSAGE, "pinned")))
                    .setBranchHead(captured)
                    .setChanges(List.of(FileChange.upsert("pinned.txt", "ok".getBytes(UTF_8))))
                    .build());
            assertThat(result.fullRefName()).isEqualTo("refs/heads/main");
            try (Repository origin = openBare(bareOrigin)) {
                assertThat(origin.exactRef("refs/heads/main").getObjectId()).isEqualTo(result.newOid());
                assertThat(origin.exactRef("refs/heads/feature").getObjectId()).isEqualTo(captured.objectId());
            }
        }
    }

    @Test
    public void testSymbolicRefsCannotBypassProtectionAndNonCommitBranchesRejected(@TempDir Path tempDir)
            throws Exception
    {
        Path bareLocal = createBareOrigin(tempDir.resolve("bare-local.git"));
        ObjectId blobOid;
        ObjectId treeOid;
        ObjectId annotatedTagOid;
        try (Repository repo = openBare(bareLocal);
                RevWalk walk = new RevWalk(repo);
                ObjectInserter inserter = repo.newObjectInserter()) {
            // symbolic ref pointing at protected branch main
            repo.updateRef("refs/heads/alias_to_main").link("refs/heads/main");
            repo.updateRef("refs/heads/chained_alias").link("refs/heads/alias_to_main");
            repo.updateRef("HEAD").link("refs/heads/chained_alias");

            RevCommit mainCommit = walk.parseCommit(repo.exactRef("refs/heads/main").getObjectId());
            treeOid = mainCommit.getTree().getId();
            blobOid = inserter.insert(OBJ_BLOB, "just a blob".getBytes(UTF_8));
            TagBuilder tagBuilder = new TagBuilder();
            tagBuilder.setObjectId(mainCommit.getId(), OBJ_COMMIT);
            tagBuilder.setTag("v0.1");
            tagBuilder.setTagger(new PersonIdent("Alice", "alice@example.com", Instant.parse("2026-01-01T00:00:00Z"), ZoneOffset.UTC));
            tagBuilder.setMessage("annotated\n");
            annotatedTagOid = inserter.insert(tagBuilder);
            inserter.flush();
        }

        GitConfig config = new GitConfig()
                .setUrl(bareLocal.toUri())
                .setAllowedSchemes(Set.of("file"))
                .setCloneMode(RepositoryMode.LOCAL_DIRECT)
                .setAllowWrites(true)
                .setWritable(true)
                .setAllowForcePush(true);

        try (WriterFixture fixture = new WriterFixture(config)) {
            ConnectorSession forceSession = session(Map.of(
                    GitSessionProperties.COMMIT_MESSAGE, "test",
                    GitSessionProperties.ALLOW_FORCE_UPDATE, true));

            // direct mutation of symbolic ref is rejected (never dereferenced into protected main)
            assertTrinoError(
                    () -> fixture.writer.commitFiles(CommitRequest.builder("default", forceSession)
                            .setBranch("alias_to_main")
                            .setChanges(List.of(FileChange.upsert("x.txt", "x".getBytes(UTF_8))))
                            .build()),
                    GIT_CONFLICT);
            assertTrinoError(
                    () -> fixture.writer.updateRef(RefUpdateRequest.builder("default", "refs/heads/alias_to_main", forceSession)
                            .setForce(true)
                            .build()),
                    GIT_CONFLICT);

            // chained symbolic HEAD resolves to protected refs/heads/main and is rejected by branch protection
            assertTrinoError(
                    () -> fixture.writer.commitFiles(CommitRequest.builder("default", forceSession)
                            .setChanges(List.of(FileChange.upsert("x.txt", "x".getBytes(UTF_8))))
                            .build()),
                    GIT_PROTECTED_BRANCH);

            // branch creation and force-update reject non-commit objects (blob, tree, annotated tag)
            for (ObjectId nonCommit : List.of(blobOid, treeOid, annotatedTagOid)) {
                assertTrinoError(
                        () -> fixture.writer.updateRef(RefUpdateRequest.builder("default", "refs/heads/bad-branch", forceSession)
                                .setNewOid(nonCommit)
                                .build()),
                        INVALID_ARGUMENTS);
                assertTrinoError(
                        () -> fixture.writer.updateRef(RefUpdateRequest.builder("default", "refs/heads/feature", forceSession)
                                .setNewOid(nonCommit)
                                .setForce(true)
                                .build()),
                        INVALID_ARGUMENTS);
            }

            // tags still accept annotated tag objects and blobs
            WriteResult tagResult = fixture.writer.updateRef(RefUpdateRequest.builder("default", "refs/tags/v0.1", forceSession)
                    .setNewOid(annotatedTagOid)
                    .build());
            assertThat(tagResult.newOid()).isEqualTo(annotatedTagOid);

            // direct updateRef enforces branch-name restrictions (HEAD and leading hyphen)
            assertTrinoError(
                    () -> fixture.writer.updateRef(RefUpdateRequest.builder("default", "refs/heads/HEAD", forceSession)
                            .setNewOid(annotatedTagOid)
                            .build()),
                    GIT_INVALID_REF);
            assertTrinoError(
                    () -> fixture.writer.updateRef(RefUpdateRequest.builder("default", "refs/heads/-invalid", forceSession)
                            .setNewOid(annotatedTagOid)
                            .build()),
                    GIT_INVALID_REF);
        }
    }

    @Test
    public void testPushDestinationTamperingRejected(@TempDir Path tempDir)
            throws Exception
    {
        Path bareOrigin = createBareOrigin(tempDir.resolve("origin.git"));
        Path rogueOrigin = createBareOrigin(tempDir.resolve("rogue.git"));
        Path cacheDir = tempDir.resolve("cache");
        GitConfig config = baseRemoteConfig(bareOrigin, cacheDir)
                .setAllowWrites(true)
                .setWritable(true);

        try (WriterFixture fixture = new WriterFixture(config)) {
            BranchHead head = fixture.writer.captureBranchHead("default", session(Map.of()), Optional.of("feature"), false);

            // inject a pushurl override directly into the cached clone config on disk
            Path cachedRepoDir = cacheDir.resolve(fixture.manager.getRepositoryKey("default"));
            try (Repository cached = openBare(cachedRepoDir)) {
                StoredConfig stored = cached.getConfig();
                stored.setStringList("remote", "origin", "pushurl", List.of(rogueOrigin.toUri().toString(), bareOrigin.toUri().toString()));
                stored.save();
            }

            assertTrinoError(
                    () -> fixture.writer.commitFiles(CommitRequest.builder("default", session(Map.of(GitSessionProperties.COMMIT_MESSAGE, "tampered")))
                            .setBranchHead(head)
                            .setChanges(List.of(FileChange.upsert("leak.txt", "secret".getBytes(UTF_8))))
                            .build()),
                    GIT_PUSH_ERROR);

            // local ref rolled back and rogue destination untouched
            assertThat(localRefInManager(fixture.manager, "default", "refs/heads/feature")).isEqualTo(head.objectId());
            try (Repository rogue = openBare(rogueOrigin);
                    RevWalk walk = new RevWalk(rogue)) {
                RevCommit rogueTip = walk.parseCommit(rogue.exactRef("refs/heads/feature").getObjectId());
                assertThat(hasPath(rogue, rogueTip, "leak.txt")).isFalse();
            }

            // replace pushurl with a url.*.pushInsteadOf rewrite rule and verify it is also rejected
            try (Repository cached = openBare(cachedRepoDir)) {
                StoredConfig stored = cached.getConfig();
                stored.unset("remote", "origin", "pushurl");
                stored.setString("url", rogueOrigin.toUri().toString(), "pushInsteadOf", bareOrigin.toUri().toString());
                stored.save();
            }
            assertTrinoError(
                    () -> fixture.writer.commitFiles(CommitRequest.builder("default", session(Map.of(GitSessionProperties.COMMIT_MESSAGE, "rewritten")))
                            .setBranchHead(head)
                            .setChanges(List.of(FileChange.upsert("leak2.txt", "secret".getBytes(UTF_8))))
                            .build()),
                    GIT_PUSH_ERROR);

            // replace url.* with tampered http.followRedirects=true and verify push rejects it
            try (Repository cached = openBare(cachedRepoDir)) {
                StoredConfig stored = cached.getConfig();
                stored.unsetSection("url", rogueOrigin.toUri().toString());
                stored.setString("http", null, "followRedirects", "true");
                stored.save();
            }
            assertTrinoError(
                    () -> fixture.writer.commitFiles(CommitRequest.builder("default", session(Map.of(GitSessionProperties.COMMIT_MESSAGE, "redirected")))
                            .setBranchHead(head)
                            .setChanges(List.of(FileChange.upsert("leak3.txt", "secret".getBytes(UTF_8))))
                            .build()),
                    GIT_PUSH_ERROR);

            // unexpected arbitrary http key (for example http.postBuffer) is also rejected
            try (Repository cached = openBare(cachedRepoDir)) {
                StoredConfig stored = cached.getConfig();
                stored.setString("http", null, "followRedirects", "false");
                stored.setString("http", null, "postBuffer", "1048576");
                stored.save();
            }
            assertTrinoError(
                    () -> fixture.writer.commitFiles(CommitRequest.builder("default", session(Map.of(GitSessionProperties.COMMIT_MESSAGE, "http-override")))
                            .setBranchHead(head)
                            .setChanges(List.of(FileChange.upsert("leak4.txt", "secret".getBytes(UTF_8))))
                            .build()),
                    GIT_PUSH_ERROR);
        }

        // reopening a new manager sanitizes pushurl and url.* overrides cleanly so subsequent pushes target origin
        try (WriterFixture reopened = new WriterFixture(config)) {
            WriteResult ok = reopened.writer.commitFiles(CommitRequest.builder(
                            "default",
                            session(Map.of(GitSessionProperties.BRANCH, "feature", GitSessionProperties.COMMIT_MESSAGE, "clean push")))
                    .setChanges(List.of(FileChange.upsert("clean.txt", "ok".getBytes(UTF_8))))
                    .build());
            assertThat(ok.pushed()).isTrue();
            try (Repository origin = openBare(bareOrigin)) {
                assertThat(origin.exactRef("refs/heads/feature").getObjectId()).isEqualTo(ok.newOid());
            }
        }
    }

    @Test
    public void testPathConflictsPayloadBoundariesAndRetryGuards(@TempDir Path tempDir)
            throws Exception
    {
        Path bareOrigin = createBareOrigin(tempDir.resolve("origin.git"));
        GitConfig config = baseRemoteConfig(bareOrigin, tempDir.resolve("cache"))
                .setAllowWrites(true)
                .setWritable(true)
                .setMaxWritePayloadBytes(DataSize.of(2, KILOBYTE));

        try (WriterFixture fixture = new WriterFixture(config)) {
            ConnectorSession featureSession = session(Map.of(
                    GitSessionProperties.BRANCH, "feature",
                    GitSessionProperties.COMMIT_MESSAGE, "Test"));

            assertTrinoError(
                    () -> fixture.writer.commitFiles(CommitRequest.builder("default", featureSession)
                            .setChanges(List.of(
                                    FileChange.upsert("a.txt", "1".getBytes(UTF_8)),
                                    FileChange.upsert("a.txt", "2".getBytes(UTF_8))))
                            .build()),
                    GIT_CONFLICT);

            assertTrinoError(
                    () -> fixture.writer.commitFiles(CommitRequest.builder("default", featureSession)
                            .setChanges(List.of(FileChange.upsert("README.md/child.txt", "x".getBytes(UTF_8))))
                            .build()),
                    GIT_CONFLICT);

            assertTrinoError(
                    () -> fixture.writer.commitFiles(CommitRequest.builder("default", featureSession)
                            .setChanges(List.of(FileChange.upsert("dir", "x".getBytes(UTF_8))))
                            .build()),
                    GIT_CONFLICT);

            assertTrinoError(
                    () -> fixture.writer.commitFiles(CommitRequest.builder("default", featureSession)
                            .setChanges(List.of(
                                    FileChange.upsert("x", "1".getBytes(UTF_8)),
                                    FileChange.upsert("x/y", "2".getBytes(UTF_8))))
                            .build()),
                    GIT_CONFLICT);

            WriteResult replacedDir = fixture.writer.commitFiles(CommitRequest.builder("default", featureSession)
                    .setChanges(List.of(
                            FileChange.delete("dir/old.txt"),
                            FileChange.upsert("dir", "now-a-file".getBytes(UTF_8))))
                    .build());
            WriteResult replacedFile = fixture.writer.commitFiles(CommitRequest.builder("default", featureSession)
                    .setBranch("feature")
                    .setExpectedOldOid(replacedDir.newOid())
                    .setChanges(List.of(
                            FileChange.delete("dir"),
                            FileChange.upsert("dir/nested.txt", "back-to-dir".getBytes(UTF_8))))
                    .build());
            assertThat(replacedFile.pushed()).isTrue();

            assertTrinoError(
                    () -> fixture.writer.commitFiles(CommitRequest.builder("default", featureSession)
                            .setChanges(List.of(FileChange.delete("does-not-exist.txt")))
                            .build()),
                    INVALID_ARGUMENTS);
            assertTrinoError(
                    () -> fixture.writer.commitFiles(CommitRequest.builder("default", featureSession)
                            .setChanges(List.of(FileChange.deleteIfExists("does-not-exist.txt")))
                            .build()),
                    INVALID_ARGUMENTS);

            // exact payload boundary (2048 bytes across two files succeeds; 2049 fails)
            WriteResult atLimit = fixture.writer.commitFiles(CommitRequest.builder("default", featureSession)
                    .setChanges(List.of(
                            FileChange.upsert("part1.bin", new byte[1024]),
                            FileChange.upsert("part2.bin", new byte[1024])))
                    .build());
            assertThat(atLimit.pushed()).isTrue();

            assertTrinoError(
                    () -> fixture.writer.commitFiles(CommitRequest.builder("default", featureSession)
                            .setChanges(List.of(
                                    FileChange.upsert("part1.bin", new byte[1024]),
                                    FileChange.upsert("part2.bin", new byte[1025])))
                            .build()),
                    INVALID_ARGUMENTS);

            assertTrinoError(
                    () -> fixture.writer.commitFiles(CommitRequest.builder("default", featureSession)
                            .setRetryMode(RetryMode.RETRIES_ENABLED)
                            .setChanges(List.of(FileChange.upsert("ok.txt", "ok".getBytes(UTF_8))))
                            .build()),
                    NOT_SUPPORTED);
        }
    }

    @Test
    public void testProtectedBranchesInWriter(@TempDir Path tempDir)
            throws Exception
    {
        Path bareOrigin = createBareOrigin(tempDir.resolve("origin.git"));
        GitConfig strict = baseRemoteConfig(bareOrigin, tempDir.resolve("cache1"))
                .setAllowWrites(true)
                .setWritable(true);

        try (WriterFixture fixture = new WriterFixture(strict)) {
            ConnectorSession mainSession = session(Map.of(
                    GitSessionProperties.BRANCH, "main",
                    GitSessionProperties.COMMIT_MESSAGE, "Push to main"));
            assertTrinoError(
                    () -> fixture.writer.commitFiles(CommitRequest.builder("default", mainSession)
                            .setChanges(List.of(FileChange.upsert("p.txt", "blocked".getBytes(UTF_8))))
                            .build()),
                    GIT_PROTECTED_BRANCH);

            ConnectorSession releaseSession = session(Map.of(
                    GitSessionProperties.BRANCH, "release/1.0",
                    GitSessionProperties.COMMIT_MESSAGE, "Release commit",
                    GitSessionProperties.CREATE_BRANCH_IF_MISSING, true));
            assertTrinoError(
                    () -> fixture.writer.commitFiles(CommitRequest.builder("default", releaseSession)
                            .setChanges(List.of(FileChange.upsert("p.txt", "blocked".getBytes(UTF_8))))
                            .build()),
                    GIT_PROTECTED_BRANCH);
        }

        GitConfig allowFf = baseRemoteConfig(bareOrigin, tempDir.resolve("cache2"))
                .setAllowWrites(true)
                .setWritable(true)
                .setAllowProtectedBranchWrites(true)
                .setAllowForcePush(true);
        try (WriterFixture fixture = new WriterFixture(allowFf)) {
            ConnectorSession mainSession = session(Map.of(
                    GitSessionProperties.BRANCH, "main",
                    GitSessionProperties.COMMIT_MESSAGE, "Fast-forward to main",
                    GitSessionProperties.ALLOW_FORCE_UPDATE, true));
            WriteResult ff = fixture.writer.commitFiles(CommitRequest.builder("default", mainSession)
                    .setChanges(List.of(FileChange.upsert("p.txt", "allowed".getBytes(UTF_8))))
                    .build());
            assertThat(ff.pushed()).isTrue();

            assertTrinoError(
                    () -> fixture.writer.updateRef(RefUpdateRequest.builder("default", "refs/heads/main", mainSession)
                            .setExpectedOldOid(ff.newOid())
                            .setNewOid(ff.oldOid())
                            .setForce(true)
                            .build()),
                    GIT_PROTECTED_BRANCH);
            assertTrinoError(
                    () -> fixture.writer.updateRef(RefUpdateRequest.builder("default", "refs/heads/main", mainSession)
                            .setExpectedOldOid(ff.newOid())
                            .build()),
                    GIT_PROTECTED_BRANCH);
        }
    }

    @Test
    public void testConcurrentCasRaceAndSerializedWrites(@TempDir Path tempDir)
            throws Exception
    {
        Path bareOrigin = createBareOrigin(tempDir.resolve("origin.git"));
        GitConfig config = baseRemoteConfig(bareOrigin, tempDir.resolve("cache"))
                .setAllowWrites(true)
                .setWritable(true);

        try (WriterFixture fixture = new WriterFixture(config)) {
            BranchHead initialHead = fixture.writer.captureBranchHead("default", session(Map.of()), Optional.of("feature"), false);

            int racers = 6;
            CyclicBarrier barrier = new CyclicBarrier(racers);
            AtomicInteger successes = new AtomicInteger();
            AtomicInteger conflicts = new AtomicInteger();
            List<ObjectId> winningIds = new ArrayList<>();

            try (ExecutorService pool = Executors.newFixedThreadPool(racers)) {
                List<Callable<Void>> tasks = new ArrayList<>();
                for (int i = 0; i < racers; i++) {
                    int idx = i;
                    tasks.add(() -> {
                        barrier.await(CONCURRENCY_TIMEOUT_SECONDS, SECONDS);
                        try {
                            WriteResult result = fixture.writer.commitFiles(CommitRequest.builder(
                                            "default",
                                            session(Map.of(GitSessionProperties.COMMIT_MESSAGE, "race-" + idx)))
                                    .setBranchHead(initialHead)
                                    .setChanges(List.of(FileChange.upsert("race-" + idx + ".txt", ("v" + idx).getBytes(UTF_8))))
                                    .build());
                            successes.incrementAndGet();
                            synchronized (winningIds) {
                                winningIds.add(result.newOid());
                            }
                        }
                        catch (TrinoException e) {
                            assertThat(e.getErrorCode()).isEqualTo(GIT_CONFLICT.toErrorCode());
                            conflicts.incrementAndGet();
                        }
                        return null;
                    });
                }
                for (Future<Void> future : pool.invokeAll(tasks, CONCURRENCY_TIMEOUT_SECONDS, SECONDS)) {
                    future.get(CONCURRENCY_TIMEOUT_SECONDS, SECONDS);
                }
            }

            assertThat(successes.get()).isEqualTo(1);
            assertThat(conflicts.get()).isEqualTo(racers - 1);
            try (Repository origin = openBare(bareOrigin)) {
                assertThat(origin.exactRef("refs/heads/feature").getObjectId()).isEqualTo(winningIds.getFirst());
            }

            int workers = 5;
            CyclicBarrier serialBarrier = new CyclicBarrier(workers);
            try (ExecutorService pool = Executors.newFixedThreadPool(workers)) {
                List<Callable<WriteResult>> tasks = new ArrayList<>();
                for (int i = 0; i < workers; i++) {
                    int idx = i;
                    tasks.add(() -> {
                        serialBarrier.await(CONCURRENCY_TIMEOUT_SECONDS, SECONDS);
                        return fixture.writer.commitFiles(CommitRequest.builder(
                                        "default",
                                        session(Map.of(GitSessionProperties.BRANCH, "feature", GitSessionProperties.COMMIT_MESSAGE, "serial-" + idx)))
                                .setChanges(List.of(FileChange.upsert("serial-" + idx + ".txt", ("s" + idx).getBytes(UTF_8))))
                                .build());
                    });
                }
                for (Future<WriteResult> future : pool.invokeAll(tasks, CONCURRENCY_TIMEOUT_SECONDS, SECONDS)) {
                    assertThat(future.get(CONCURRENCY_TIMEOUT_SECONDS, SECONDS).pushed()).isTrue();
                }
            }

            try (Repository origin = openBare(bareOrigin);
                    RevWalk walk = new RevWalk(origin)) {
                RevCommit tip = walk.parseCommit(origin.exactRef("refs/heads/feature").getObjectId());
                for (int i = 0; i < workers; i++) {
                    assertThat(readFileText(origin, tip, "serial-" + i + ".txt")).isEqualTo("s" + i);
                }
            }
        }
    }

    @Test
    public void testFailedPushAtomicallyRollsBackLocalRef(@TempDir Path tempDir)
            throws Exception
    {
        Path bareOrigin = createBareOrigin(tempDir.resolve("origin.git"));
        GitConfig config = baseRemoteConfig(bareOrigin, tempDir.resolve("cache"))
                .setAllowWrites(true)
                .setWritable(true)
                .setAllowForcePush(true);

        try (WriterFixture fixture = new WriterFixture(config)) {
            // 1. Existing branch diverges remotely before push -> rollback restores local ref to C0
            BranchHead capturedFeature = fixture.writer.captureBranchHead("default", session(Map.of()), Optional.of("feature"), false);
            ObjectId externalCommit = commitDirectlyToBare(bareOrigin, "refs/heads/feature", "external.txt", "remote change");

            assertTrinoError(
                    () -> fixture.writer.commitFiles(CommitRequest.builder(
                                    "default",
                                    session(Map.of(GitSessionProperties.COMMIT_MESSAGE, "stale commit")))
                            .setBranchHead(capturedFeature)
                            .setChanges(List.of(FileChange.upsert("local.txt", "stale".getBytes(UTF_8))))
                            .build()),
                    GIT_NON_FAST_FORWARD);

            assertThat(localRefInManager(fixture.manager, "default", "refs/heads/feature")).isEqualTo(capturedFeature.objectId());
            try (Repository origin = openBare(bareOrigin)) {
                assertThat(origin.exactRef("refs/heads/feature").getObjectId()).isEqualTo(externalCommit);
            }

            // 1b. Force-with-lease also fails when remote diverged from expected lease
            ConnectorSession forceSession = session(Map.of(GitSessionProperties.ALLOW_FORCE_UPDATE, true));
            assertTrinoError(
                    () -> fixture.writer.updateRef(RefUpdateRequest.builder("default", "refs/heads/feature", forceSession)
                            .setExpectedOldOid(capturedFeature.objectId())
                            .setNewOid(capturedFeature.objectId())
                            .setForce(true)
                            .build()),
                    GIT_NON_FAST_FORWARD);

            // 2. New branch created remotely before push -> rollback deletes local branch
            ObjectId remoteCreated = commitDirectlyToBare(bareOrigin, "refs/heads/raced-new", "remote.txt", "already there");
            assertTrinoError(
                    () -> fixture.writer.commitFiles(CommitRequest.builder(
                                    "default",
                                    session(Map.of(
                                            GitSessionProperties.BRANCH, "raced-new",
                                            GitSessionProperties.COMMIT_MESSAGE, "create new",
                                            GitSessionProperties.CREATE_BRANCH_IF_MISSING, true)))
                            .setExpectedOldOid(ObjectId.zeroId())
                            .setChanges(List.of(FileChange.upsert("mine.txt", "mine".getBytes(UTF_8))))
                            .build()),
                    GIT_NON_FAST_FORWARD);

            assertThat(localRefInManager(fixture.manager, "default", "refs/heads/raced-new")).isEqualTo(ObjectId.zeroId());
            try (Repository origin = openBare(bareOrigin)) {
                assertThat(origin.exactRef("refs/heads/raced-new").getObjectId()).isEqualTo(remoteCreated);
            }

            // 3. Delete ref race: remote advanced branch -> rollback restores deleted local branch
            BranchHead capturedBeforeDelete = fixture.writer.captureBranchHead("default", session(Map.of()), Optional.of("feature"), false);
            assertThat(capturedBeforeDelete.objectId()).isEqualTo(externalCommit);
            ObjectId advancedRemote = commitDirectlyToBare(bareOrigin, "refs/heads/feature", "more.txt", "moved");

            assertTrinoError(
                    () -> fixture.writer.updateRef(RefUpdateRequest.builder("default", "refs/heads/feature", session(Map.of()))
                            .setExpectedOldOid(capturedBeforeDelete.objectId())
                            .build()),
                    GIT_NON_FAST_FORWARD);

            assertThat(localRefInManager(fixture.manager, "default", "refs/heads/feature")).isEqualTo(capturedBeforeDelete.objectId());
            try (Repository origin = openBare(bareOrigin)) {
                assertThat(origin.exactRef("refs/heads/feature").getObjectId()).isEqualTo(advancedRemote);
            }

            // 4. Transport failure (origin vanished) -> rollback restores local ref and error chain stays sanitized
            BranchHead latestFeature = fixture.writer.captureBranchHead("default", session(Map.of()), Optional.of("feature"), false);
            deleteRecursively(bareOrigin, ALLOW_INSECURE);
            assertThatThrownBy(() -> fixture.writer.commitFiles(CommitRequest.builder(
                            "default",
                            session(Map.of(GitSessionProperties.COMMIT_MESSAGE, "after origin gone")))
                    .setBranchHead(latestFeature)
                    .setChanges(List.of(FileChange.upsert("lost.txt", "x".getBytes(UTF_8))))
                    .build()))
                    .isInstanceOf(TrinoException.class)
                    .satisfies(error -> {
                        assertThat(((TrinoException) error).getErrorCode()).isEqualTo(GIT_REPOSITORY_NOT_FOUND.toErrorCode());
                        assertThat(error.getCause()).isNull();
                    });

            assertThat(localRefInManager(fixture.manager, "default", "refs/heads/feature")).isEqualTo(latestFeature.objectId());
        }
    }

    @Test
    public void testPendingWritesIsolationPersistenceAndMultiRefAtomicity(@TempDir Path tempDir)
            throws Exception
    {
        Path bareOrigin = createBareOrigin(tempDir.resolve("origin.git"));
        ObjectId initialFeatureTip;
        try (Repository origin = openBare(bareOrigin)) {
            initialFeatureTip = origin.exactRef("refs/heads/feature").getObjectId();
            updateRefUnchecked(origin, "refs/heads/feature2", initialFeatureTip);
            updateRefUnchecked(origin, "refs/heads/delete_me", initialFeatureTip);
            updateRefUnchecked(origin, "refs/heads/delete_me2", initialFeatureTip);
            updateRefUnchecked(origin, "refs/heads/other", initialFeatureTip);
        }

        Path coordinatorCache = tempDir.resolve("coordinator-cache");
        Path workerCache = tempDir.resolve("worker-cache");
        GitConfig coordinatorConfig = baseRemoteConfig(bareOrigin, coordinatorCache)
                .setAllowWrites(true)
                .setWritable(true)
                .setAllowForcePush(true)
                .setFetchInterval(new Duration(0, SECONDS));
        GitConfig workerConfig = baseRemoteConfig(bareOrigin, workerCache)
                .setFetchInterval(new Duration(0, SECONDS));

        WriteResult commit1;
        WriteResult commit2;
        WriteResult commitFeature2;
        try (WriterFixture coordinator = new WriterFixture(coordinatorConfig);
                WriterFixture worker = new WriterFixture(workerConfig)) {
            ConnectorSession batchSession = session(Map.of(GitSessionProperties.PUSH, false));

            // no-op push=false ref update does not create a pending entry
            coordinator.writer.updateRef(RefUpdateRequest.builder("default", "refs/heads/feature", batchSession)
                    .setExpectedOldOid(initialFeatureTip)
                    .setNewOid(initialFeatureTip)
                    .build());
            assertThat(coordinator.writer.pushPendingRefs("default", session(Map.of()), Optional.empty(), false)).isEmpty();

            // stage two commits on feature, one on feature2, and a deletion on delete_me with push=false
            commit1 = coordinator.writer.commitFiles(CommitRequest.builder("default", batchSession)
                    .setBranch("feature")
                    .setMessage("Batch 1")
                    .setChanges(List.of(FileChange.upsert("batch1.txt", "one".getBytes(UTF_8))))
                    .build());
            commit2 = coordinator.writer.commitFiles(CommitRequest.builder("default", batchSession)
                    .setBranch("feature")
                    .setMessage("Batch 2")
                    .setChanges(List.of(FileChange.upsert("batch2.txt", "two".getBytes(UTF_8))))
                    .build());
            commitFeature2 = coordinator.writer.commitFiles(CommitRequest.builder("default", batchSession)
                    .setBranch("feature2")
                    .setMessage("Batch feature2")
                    .setChanges(List.of(FileChange.upsert("f2.txt", "two-branch".getBytes(UTF_8))))
                    .build());
            coordinator.writer.updateRef(RefUpdateRequest.builder("default", "refs/heads/delete_me", batchSession)
                    .setExpectedOldOid(initialFeatureTip)
                    .build());

            // 1. Distributed snapshot AND object-database isolation: unpublished commits/blobs are absent from publishedRepo
            Snapshot publishedSnapshot = coordinator.manager.pinSnapshot("default", coordinator.refreshGenerations.get("default"));
            assertThat(publishedSnapshot.refs().orElseThrow().get("refs/heads/feature")).isEqualTo(initialFeatureTip.getName());
            assertThat(publishedSnapshot.refs().orElseThrow().keySet()).noneMatch(ref -> ref.startsWith(GitWriteGuard.PENDING_REF_PREFIX));
            Repository publishedRepo = coordinator.manager.getRepository("default", publishedSnapshot).getRepository();
            assertThat(publishedRepo.getObjectDatabase().has(commit1.newOid())).isFalse();
            assertThat(publishedRepo.getObjectDatabase().has(commit2.newOid())).isFalse();

            Git workerGit = worker.manager.getRepository("default", publishedSnapshot);
            assertThat(workerGit.getRepository().getObjectDatabase().has(initialFeatureTip)).isTrue();

            // 2. Unrelated remote advancement + explicit refresh still fetch normally without clobbering pending commits
            ObjectId remoteOther = commitDirectlyToBare(bareOrigin, "refs/heads/other", "remote-other.txt", "advanced");
            coordinator.refreshGenerations.refresh("default");
            Snapshot refreshed = coordinator.manager.pinSnapshot("default", coordinator.refreshGenerations.get("default"));
            assertThat(refreshed.refs().orElseThrow().get("refs/heads/other")).isEqualTo(remoteOther.getName());
            assertThat(refreshed.refs().orElseThrow().get("refs/heads/feature")).isEqualTo(initialFeatureTip.getName());

            // 3. Mixed update+delete batch is rejected atomically BEFORE sending any command (even with denyDeletes=true on origin)
            try (Repository origin = openBare(bareOrigin)) {
                StoredConfig originConfig = origin.getConfig();
                originConfig.setBoolean("receive", null, "denyDeletes", true);
                originConfig.save();
            }
            assertTrinoError(
                    () -> coordinator.writer.pushPendingRefs("default", session(Map.of()), Optional.empty(), false),
                    NOT_SUPPORTED);
            try (Repository origin = openBare(bareOrigin)) {
                assertThat(origin.exactRef("refs/heads/feature").getObjectId()).isEqualTo(initialFeatureTip);
                assertThat(origin.exactRef("refs/heads/feature2").getObjectId()).isEqualTo(initialFeatureTip);
                StoredConfig originConfig = origin.getConfig();
                originConfig.unset("receive", null, "denyDeletes");
                originConfig.save();
            }

            // push the deletion separately so remaining pending refs are a pure 2-ref update batch
            List<WriteResult> deletedOnly = coordinator.writer.pushPendingRefs("default", session(Map.of()), Optional.of("refs/heads/delete_me"), false);
            assertThat(deletedOnly).hasSize(1);
            try (Repository origin = openBare(bareOrigin)) {
                assertThat(origin.exactRef("refs/heads/delete_me")).isNull();
            }

            // 4. Stale lease on one ref in a 2-ref update batch aborts atomically with GIT_NON_FAST_FORWARD
            ObjectId divergedFeature2 = commitDirectlyToBare(bareOrigin, "refs/heads/feature2", "diverged.txt", "remote");
            assertTrinoError(
                    () -> coordinator.writer.pushPendingRefs("default", session(Map.of()), Optional.empty(), false),
                    GIT_NON_FAST_FORWARD);
            try (Repository origin = openBare(bareOrigin)) {
                assertThat(origin.exactRef("refs/heads/feature").getObjectId()).isEqualTo(initialFeatureTip);
                assertThat(origin.exactRef("refs/heads/feature2").getObjectId()).isEqualTo(divergedFeature2);
                // restore feature2 so the restarted manager can publish both updates atomically
                updateRefUnchecked(origin, "refs/heads/feature2", initialFeatureTip);
            }
        }

        // 5. Restart / reopen manager against the same cache directory: pending state survives on disk!
        try (WriterFixture restarted = new WriterFixture(coordinatorConfig)) {
            long beforeGen = restarted.refreshGenerations.get("default");
            List<WriteResult> pushed = restarted.writer.pushPendingRefs("default", session(Map.of()), Optional.empty(), false);
            assertThat(pushed).hasSize(2);
            assertThat(pushed).extracting(WriteResult::fullRefName)
                    .containsExactlyInAnyOrder("refs/heads/feature", "refs/heads/feature2");
            assertThat(restarted.refreshGenerations.get("default")).isGreaterThan(beforeGen);

            try (Repository origin = openBare(bareOrigin)) {
                assertThat(origin.exactRef("refs/heads/feature").getObjectId()).isEqualTo(commit2.newOid());
                assertThat(origin.exactRef("refs/heads/feature2").getObjectId()).isEqualTo(commitFeature2.newOid());
            }

            // 6. Pure 2-ref delete batch aborts atomically when one ref was concurrently deleted on remote
            ConnectorSession batchSession = session(Map.of(GitSessionProperties.PUSH, false));
            restarted.writer.updateRef(RefUpdateRequest.builder("default", "refs/heads/feature2", batchSession)
                    .setExpectedOldOid(commitFeature2.newOid())
                    .build());
            restarted.writer.updateRef(RefUpdateRequest.builder("default", "refs/heads/delete_me2", batchSession)
                    .setExpectedOldOid(initialFeatureTip)
                    .build());
            try (Repository origin = openBare(bareOrigin)) {
                RefUpdate del = origin.updateRef("refs/heads/delete_me2", true);
                del.setForceUpdate(true);
                assertThat(del.delete()).isEqualTo(RefUpdate.Result.FORCED);
            }
            assertTrinoError(
                    () -> restarted.writer.pushPendingRefs("default", session(Map.of()), Optional.empty(), false),
                    GIT_NON_FAST_FORWARD);
            try (Repository origin = openBare(bareOrigin)) {
                // feature2 must NOT have been deleted partially
                assertThat(origin.exactRef("refs/heads/feature2").getObjectId()).isEqualTo(commitFeature2.newOid());
                // clear pending delete_me2 by recreating and deleting both together
                updateRefUnchecked(origin, "refs/heads/delete_me2", initialFeatureTip);
            }
            List<WriteResult> deletedBatch = restarted.writer.pushPendingRefs("default", session(Map.of()), Optional.empty(), false);
            assertThat(deletedBatch).hasSize(2);

            // verify force-with-lease rewind and tag create/delete
            assertTrinoError(
                    () -> restarted.writer.updateRef(RefUpdateRequest.builder("default", "refs/heads/feature", session(Map.of()))
                            .setExpectedOldOid(commit2.newOid())
                            .setNewOid(commit1.oldOid())
                            .build()),
                    GIT_NON_FAST_FORWARD);

            ConnectorSession forceSession = session(Map.of(GitSessionProperties.ALLOW_FORCE_UPDATE, true));
            WriteResult rewound = restarted.writer.updateRef(RefUpdateRequest.builder("default", "refs/heads/feature", forceSession)
                    .setExpectedOldOid(commit2.newOid())
                    .setNewOid(initialFeatureTip)
                    .setForce(true)
                    .build());
            assertThat(rewound.pushed()).isTrue();
            try (Repository origin = openBare(bareOrigin)) {
                assertThat(origin.exactRef("refs/heads/feature").getObjectId()).isEqualTo(initialFeatureTip);
            }

            WriteResult tagCreated = restarted.writer.updateRef(RefUpdateRequest.builder("default", "refs/tags/v1.0", session(Map.of()))
                    .setExpectedOldOid(ObjectId.zeroId())
                    .setNewOid(initialFeatureTip)
                    .build());
            assertThat(tagCreated.pushed()).isTrue();
            WriteResult tagDeleted = restarted.writer.updateRef(RefUpdateRequest.builder("default", "refs/tags/v1.0", session(Map.of()))
                    .setExpectedOldOid(initialFeatureTip)
                    .build());
            assertThat(tagDeleted.newOid()).isEqualTo(ObjectId.zeroId());
            try (Repository origin = openBare(bareOrigin)) {
                assertThat(origin.exactRef("refs/tags/v1.0")).isNull();
            }
        }
    }

    @Test
    public void testPendingFailClosedCacheRecoveryRefreshIsolationAndFetchRefspecGate(@TempDir Path tempDir)
            throws Exception
    {
        Path bareOrigin = createBareOrigin(tempDir.resolve("origin.git"));
        Path cacheDir = tempDir.resolve("cache");
        GitConfig config = baseRemoteConfig(bareOrigin, cacheDir)
                .setAllowWrites(true)
                .setWritable(true)
                .setFetchInterval(new Duration(600, SECONDS));

        // 1. Explicit refresh preceding a pinned push is NOT consumed by the push (nonzero fetch-interval)
        try (WriterFixture fixture = new WriterFixture(config)) {
            BranchHead featureHead = fixture.writer.captureBranchHead("default", session(Map.of()), Optional.of("feature"), false);
            Snapshot initialSnap = fixture.manager.pinSnapshot("default", fixture.refreshGenerations.get("default"));
            assertThat(initialSnap.refs().orElseThrow()).doesNotContainKey("refs/heads/external_branch");

            ObjectId externalCommit = commitDirectlyToBare(bareOrigin, "refs/heads/external_branch", "ext.txt", "ext");
            fixture.refreshGenerations.refresh("default");

            fixture.writer.commitFiles(CommitRequest.builder("default", session(Map.of(GitSessionProperties.COMMIT_MESSAGE, "pinned push")))
                    .setBranchHead(featureHead)
                    .setChanges(List.of(FileChange.upsert("f.txt", "v1".getBytes(UTF_8))))
                    .build());

            Snapshot afterPush = fixture.manager.pinSnapshot("default", fixture.refreshGenerations.get("default"));
            assertThat(afterPush.refs().orElseThrow().get("refs/heads/external_branch")).isEqualTo(externalCommit.getName());

            // 2. Local reconciliation lock failure leaves pending state recoverable and invalidates freshness
            WriteResult staged = fixture.writer.commitFiles(CommitRequest.builder(
                            "default",
                            session(Map.of(GitSessionProperties.BRANCH, "feature", GitSessionProperties.COMMIT_MESSAGE, "recover me", GitSessionProperties.PUSH, false)))
                    .setChanges(List.of(FileChange.upsert("recover.txt", "r".getBytes(UTF_8))))
                    .build());
            Path publishedRefLock = cacheDir.resolve(fixture.manager.getRepositoryKey("default"))
                    .resolve("refs/heads/feature.lock");
            Files.createDirectories(publishedRefLock.getParent());
            Files.writeString(publishedRefLock, "locked");
            try {
                assertTrinoError(
                        () -> fixture.writer.pushPendingRefs("default", session(Map.of()), Optional.empty(), false),
                        GIT_OPEN_ERROR);
            }
            finally {
                Files.deleteIfExists(publishedRefLock);
            }
            // remote already accepted staged.newOid(); retrying pushPendingRefs recovers idempotently!
            try (Repository origin = openBare(bareOrigin)) {
                assertThat(origin.exactRef("refs/heads/feature").getObjectId()).isEqualTo(staged.newOid());
            }
            List<WriteResult> recovered = fixture.writer.pushPendingRefs("default", session(Map.of()), Optional.empty(), false);
            assertThat(recovered).hasSize(1);
            assertThat(recovered.getFirst().newOid()).isEqualTo(staged.newOid());
            assertThat(fixture.writer.pushPendingRefs("default", session(Map.of()), Optional.empty(), false)).isEmpty();

            // 2b. Accepted deletion also recovers idempotently after local reconciliation failure
            ObjectId delTargetOid = commitDirectlyToBare(bareOrigin, "refs/heads/del_recover", "d.txt", "del");
            fixture.refreshGenerations.refresh("default");
            fixture.manager.pinSnapshot("default", fixture.refreshGenerations.get("default"));
            fixture.writer.updateRef(RefUpdateRequest.builder(
                            "default",
                            "refs/heads/del_recover",
                            session(Map.of(GitSessionProperties.PUSH, false)))
                    .setExpectedOldOid(delTargetOid)
                    .build());
            Path publishedDelLock = cacheDir.resolve(fixture.manager.getRepositoryKey("default"))
                    .resolve("refs/heads/del_recover.lock");
            Files.createDirectories(publishedDelLock.getParent());
            Files.writeString(publishedDelLock, "locked");
            long beforeFailedDelGen = fixture.refreshGenerations.get("default");
            try {
                assertTrinoError(
                        () -> fixture.writer.pushPendingRefs("default", session(Map.of()), Optional.of("refs/heads/del_recover"), false),
                        GIT_OPEN_ERROR);
            }
            finally {
                Files.deleteIfExists(publishedDelLock);
            }
            assertThat(fixture.refreshGenerations.get("default")).isGreaterThan(beforeFailedDelGen);
            try (Repository origin = openBare(bareOrigin)) {
                assertThat(origin.exactRef("refs/heads/del_recover")).isNull();
                // if someone recreated del_recover at its original OID after remote acceptance, recovery MUST NOT delete it again
                updateRefUnchecked(origin, "refs/heads/del_recover", delTargetOid);
            }
            assertTrinoError(
                    () -> fixture.writer.pushPendingRefs("default", session(Map.of()), Optional.of("refs/heads/del_recover"), false),
                    GIT_NON_FAST_FORWARD);
            try (Repository origin = openBare(bareOrigin)) {
                assertThat(origin.exactRef("refs/heads/del_recover").getObjectId()).isEqualTo(delTargetOid);
                // remove the recreated ref so normal accepted-deletion recovery completes cleanly
                RefUpdate del = origin.updateRef("refs/heads/del_recover", true);
                del.setForceUpdate(true);
                assertThat(del.delete()).isEqualTo(RefUpdate.Result.FORCED);
            }
            List<WriteResult> recoveredDel = fixture.writer.pushPendingRefs("default", session(Map.of()), Optional.of("refs/heads/del_recover"), false);
            assertThat(recoveredDel).hasSize(1);
            assertThat(recoveredDel.getFirst().newOid()).isEqualTo(ObjectId.zeroId());
            assertThat(fixture.writer.pushPendingRefs("default", session(Map.of()), Optional.empty(), false)).isEmpty();

            // 3. Stage a pending commit, then corrupt cached clone remote URL -> reopen MUST fail closed without deleting pending state
            fixture.writer.commitFiles(CommitRequest.builder(
                            "default",
                            session(Map.of(GitSessionProperties.BRANCH, "feature", GitSessionProperties.COMMIT_MESSAGE, "keep safe", GitSessionProperties.PUSH, false)))
                    .setChanges(List.of(FileChange.upsert("safe.txt", "safe".getBytes(UTF_8))))
                    .build());
            Path cachedRepoDir = cacheDir.resolve(fixture.manager.getRepositoryKey("default"));
            try (Repository cached = openBare(cachedRepoDir)) {
                StoredConfig stored = cached.getConfig();
                stored.setString("remote", "origin", "url", tempDir.resolve("wrong.git").toUri().toString());
                stored.save();
            }
        }

        Path stagingStateFile = cacheDir.resolve(RepositorySpec.builder("default", bareOrigin.toUri()).setWritable(true).build().repositoryKey() + ".staging")
                .resolve(".trino-pending.json");
        assertThat(Files.exists(stagingStateFile)).isTrue();
        try (WriterFixture reopened = new WriterFixture(config)) {
            assertTrinoError(
                    () -> reopened.manager.pinSnapshot("default", 0L),
                    GIT_OPEN_ERROR);
            assertThat(Files.exists(stagingStateFile)).isTrue();
        }

        // 4. Restricted fetch-refspecs rejects incompatible writes, explicit-ref deletes, and non-force refspec force-updates
        GitConfig restricted = baseRemoteConfig(bareOrigin, tempDir.resolve("restricted-cache"))
                .setAllowWrites(true)
                .setWritable(true)
                .setAllowForcePush(true)
                .setProtectedBranches(List.of())
                .setFetchRefspecs(List.of("+refs/heads/main:refs/heads/main"));
        try (WriterFixture restrictedFixture = new WriterFixture(restricted)) {
            assertTrinoError(
                    () -> restrictedFixture.writer.commitFiles(CommitRequest.builder(
                                    "default",
                                    session(Map.of(
                                            GitSessionProperties.BRANCH, "feature",
                                            GitSessionProperties.COMMIT_MESSAGE, "outside refspec",
                                            GitSessionProperties.CREATE_BRANCH_IF_MISSING, true)))
                            .setChanges(List.of(FileChange.upsert("x.txt", "x".getBytes(UTF_8))))
                            .build()),
                    NOT_SUPPORTED);
            assertTrinoError(
                    () -> restrictedFixture.writer.updateRef(RefUpdateRequest.builder("default", "refs/heads/main", session(Map.of()))
                            .build()),
                    NOT_SUPPORTED);
        }

        GitConfig nonForceRefspec = baseRemoteConfig(bareOrigin, tempDir.resolve("nonforce-cache"))
                .setAllowWrites(true)
                .setWritable(true)
                .setAllowForcePush(true)
                .setProtectedBranches(List.of())
                .setFetchRefspecs(List.of("refs/heads/*:refs/heads/*"));
        try (WriterFixture nonForceFixture = new WriterFixture(nonForceRefspec)) {
            BranchHead head = nonForceFixture.writer.captureBranchHead("default", session(Map.of()), Optional.of("feature"), false);
            assertTrinoError(
                    () -> nonForceFixture.writer.updateRef(RefUpdateRequest.builder(
                                    "default",
                                    "refs/heads/feature",
                                    session(Map.of(GitSessionProperties.ALLOW_FORCE_UPDATE, true)))
                            .setExpectedOldOid(head.objectId())
                            .setNewOid(head.objectId())
                            .setForce(true)
                            .build()),
                    NOT_SUPPORTED);
        }

        // 5. Clone/open failure during write sanitizes exception cause chain
        GitConfig missingRepoConfig = baseRemoteConfig(tempDir.resolve("does-not-exist.git"), tempDir.resolve("missing-cache"))
                .setAllowWrites(true)
                .setWritable(true);
        try (WriterFixture missingFixture = new WriterFixture(missingRepoConfig)) {
            assertThatThrownBy(() -> missingFixture.writer.captureBranchHead("default", session(Map.of()), Optional.of("feature"), false))
                    .isInstanceOf(TrinoException.class)
                    .satisfies(error -> assertThat(error.getCause()).isNull());
        }
    }

    @Test
    public void testLocalDirectBareNonBareAndLinkedWorktreeWrites(@TempDir Path tempDir)
            throws Exception
    {
        Path bareLocal = createBareOrigin(tempDir.resolve("bare-local.git"));
        GitConfig bareConfig = new GitConfig()
                .setUrl(bareLocal.toUri())
                .setAllowedSchemes(Set.of("file"))
                .setCloneMode(RepositoryMode.LOCAL_DIRECT)
                .setAllowWrites(true)
                .setWritable(true);

        try (WriterFixture fixture = new WriterFixture(bareConfig)) {
            long beforeGen = fixture.refreshGenerations.get("default");
            WriteResult result = fixture.writer.commitFiles(CommitRequest.builder(
                            "default",
                            session(Map.of(GitSessionProperties.BRANCH, "feature", GitSessionProperties.COMMIT_MESSAGE, "Local direct bare write")))
                    .setChanges(List.of(FileChange.upsert("local.txt", "direct".getBytes(UTF_8))))
                    .build());
            assertThat(result.pushed()).isFalse();
            assertThat(fixture.refreshGenerations.get("default")).isGreaterThan(beforeGen);

            try (Repository repo = openBare(bareLocal);
                    RevWalk walk = new RevWalk(repo)) {
                RevCommit commit = walk.parseCommit(repo.exactRef("refs/heads/feature").getObjectId());
                assertThat(readFileText(repo, commit, "local.txt")).isEqualTo("direct");
            }
        }

        // non-bare local_direct refuses writes to checked-out branch AND linked worktree branch, allows other branches
        Path nonBare = tempDir.resolve("worktree-local");
        try (Git git = Git.init().setInitialBranch("work").setDirectory(nonBare.toFile()).call()) {
            Files.writeString(nonBare.resolve("init.txt"), "init\n");
            git.add().addFilepattern("init.txt").call();
            git.commit().setAuthor("Alice", "alice@example.com").setCommitter("Alice", "alice@example.com").setMessage("init").call();
            git.branchCreate().setName("linked").call();
            git.branchCreate().setName("other").call();
            Path wtMeta = nonBare.resolve(".git/worktrees/linked_wt");
            Files.createDirectories(wtMeta);
            Files.writeString(wtMeta.resolve("HEAD"), "ref: refs/heads/linked\n");
        }
        GitConfig nonBareConfig = new GitConfig()
                .setUrl(nonBare.toUri())
                .setAllowedSchemes(Set.of("file"))
                .setCloneMode(RepositoryMode.LOCAL_DIRECT)
                .setAllowWrites(true)
                .setWritable(true)
                .setProtectedBranches(List.of());
        try (WriterFixture fixture = new WriterFixture(nonBareConfig)) {
            assertTrinoError(
                    () -> fixture.writer.commitFiles(CommitRequest.builder(
                                    "default",
                                    session(Map.of(GitSessionProperties.BRANCH, "work", GitSessionProperties.COMMIT_MESSAGE, "blocked")))
                            .setChanges(List.of(FileChange.upsert("a.txt", "a".getBytes(UTF_8))))
                            .build()),
                    GIT_CONFLICT);
            assertTrinoError(
                    () -> fixture.writer.commitFiles(CommitRequest.builder(
                                    "default",
                                    session(Map.of(GitSessionProperties.BRANCH, "linked", GitSessionProperties.COMMIT_MESSAGE, "blocked")))
                            .setChanges(List.of(FileChange.upsert("a.txt", "a".getBytes(UTF_8))))
                            .build()),
                    GIT_CONFLICT);

            WriteResult otherResult = fixture.writer.commitFiles(CommitRequest.builder(
                            "default",
                            session(Map.of(GitSessionProperties.BRANCH, "other", GitSessionProperties.COMMIT_MESSAGE, "allowed")))
                    .setChanges(List.of(FileChange.upsert("b.txt", "b".getBytes(UTF_8))))
                    .build());
            assertThat(otherResult.pushed()).isFalse();
        }
    }

    private static GitConfig baseRemoteConfig(Path bareOrigin, Path cacheDir)
    {
        return new GitConfig()
                .setUrl(bareOrigin.toUri())
                .setAllowedSchemes(Set.of("file"))
                .setCacheDirectory(cacheDir.toFile());
    }

    private static ConnectorSession session(Map<String, Object> values)
    {
        return TestingConnectorSession.builder()
                .setPropertyMetadata(SESSION_PROPERTIES.getSessionProperties())
                .setPropertyValues(values)
                .build();
    }

    private static Path createBareOrigin(Path path)
            throws Exception
    {
        try (Git git = Git.init().setBare(true).setInitialBranch("main").setDirectory(path.toFile()).call()) {
            Repository repo = git.getRepository();
            ObjectId initialCommit;
            try (ObjectInserter inserter = repo.newObjectInserter()) {
                ObjectId readmeBlob = inserter.insert(OBJ_BLOB, "initial\n".getBytes(UTF_8));
                ObjectId oldBlob = inserter.insert(OBJ_BLOB, "old\n".getBytes(UTF_8));

                TreeFormatter dirTree = new TreeFormatter();
                dirTree.append("old.txt", FileMode.REGULAR_FILE, oldBlob);
                ObjectId dirTreeId = inserter.insert(dirTree);

                TreeFormatter rootTree = new TreeFormatter();
                rootTree.append("README.md", FileMode.REGULAR_FILE, readmeBlob);
                rootTree.append("dir", FileMode.TREE, dirTreeId);
                ObjectId rootTreeId = inserter.insert(rootTree);

                PersonIdent ident = new PersonIdent("Init", "init@example.com", Instant.parse("2026-01-01T00:00:00Z"), ZoneOffset.UTC);
                CommitBuilder commit = new CommitBuilder();
                commit.setTreeId(rootTreeId);
                commit.setAuthor(ident);
                commit.setCommitter(ident);
                commit.setMessage("Initial commit\n");
                initialCommit = inserter.insert(commit);
                inserter.flush();
            }

            updateRefUnchecked(repo, "refs/heads/main", initialCommit);
            updateRefUnchecked(repo, "refs/heads/feature", initialCommit);
        }
        return path;
    }

    private static ObjectId commitDirectlyToBare(Path bareOrigin, String fullRefName, String fileName, String content)
            throws IOException
    {
        try (Repository repo = openBare(bareOrigin);
                ObjectInserter inserter = repo.newObjectInserter()) {
            Ref existing = repo.exactRef(fullRefName);
            ObjectId parentId = existing == null ? null : existing.getObjectId();
            ObjectId blobId = inserter.insert(OBJ_BLOB, content.getBytes(UTF_8));
            TreeFormatter tree = new TreeFormatter();
            tree.append(fileName, FileMode.REGULAR_FILE, blobId);
            ObjectId treeId = inserter.insert(tree);

            PersonIdent ident = new PersonIdent("External", "ext@example.com", Instant.parse("2026-02-01T00:00:00Z"), ZoneOffset.UTC);
            CommitBuilder commit = new CommitBuilder();
            commit.setTreeId(treeId);
            if (parentId != null) {
                commit.setParentId(parentId);
            }
            commit.setAuthor(ident);
            commit.setCommitter(ident);
            commit.setMessage("External commit\n");
            ObjectId commitId = inserter.insert(commit);
            inserter.flush();

            updateRefUnchecked(repo, fullRefName, commitId);
            return commitId;
        }
    }

    private static void updateRefUnchecked(Repository repo, String fullRefName, ObjectId target)
            throws IOException
    {
        RefUpdate update = repo.updateRef(fullRefName, true);
        update.setNewObjectId(target);
        update.setForceUpdate(true);
        RefUpdate.Result result = update.update();
        assertThat(result).isIn(RefUpdate.Result.NEW, RefUpdate.Result.FAST_FORWARD, RefUpdate.Result.FORCED);
    }

    private static ObjectId localRefInManager(GitRepositoryManager manager, String schemaName, String fullRefName)
    {
        return manager.executeWrite(schemaName, false, context -> {
            Ref ref = context.repository().exactRef(fullRefName);
            return ref == null || ref.getObjectId() == null ? ObjectId.zeroId() : ref.getObjectId();
        });
    }

    private static Repository openBare(Path bareOrigin)
            throws IOException
    {
        return new FileRepositoryBuilder()
                .setGitDir(bareOrigin.toFile())
                .setMustExist(true)
                .build();
    }

    private static FileMode readFileMode(Repository repo, RevCommit commit, String path)
            throws IOException
    {
        try (TreeWalk walk = TreeWalk.forPath(repo, path, commit.getTree())) {
            assertThat(walk).as("path %s", path).isNotNull();
            return walk.getFileMode(0);
        }
    }

    private static String readFileText(Repository repo, RevCommit commit, String path)
            throws IOException
    {
        try (TreeWalk walk = TreeWalk.forPath(repo, path, commit.getTree())) {
            assertThat(walk).as("path %s", path).isNotNull();
            return new String(repo.open(walk.getObjectId(0)).getBytes(), UTF_8);
        }
    }

    private static boolean hasPath(Repository repo, RevCommit commit, String path)
            throws IOException
    {
        try (TreeWalk walk = TreeWalk.forPath(repo, path, commit.getTree())) {
            return walk != null;
        }
    }

    private static void assertNoSecretInChain(Throwable error, String secret)
    {
        Throwable current = error;
        while (current != null) {
            if (current.getMessage() != null) {
                assertThat(current.getMessage()).doesNotContain(secret);
            }
            for (Throwable suppressed : current.getSuppressed()) {
                assertNoSecretInChain(suppressed, secret);
            }
            current = current.getCause();
        }
    }

    private static void assertTrinoError(Runnable action, ErrorCodeSupplier expected)
    {
        assertThatThrownBy(action::run)
                .isInstanceOf(TrinoException.class)
                .extracting(t -> ((TrinoException) t).getErrorCode())
                .isEqualTo(expected.toErrorCode());
    }

    private static final class WriterFixture
            implements AutoCloseable
    {
        private final GitRepositoryManager manager;
        private final RefreshGenerations refreshGenerations;
        private final GitWriter writer;

        private WriterFixture(GitConfig config)
        {
            this.manager = new GitRepositoryManager(config);
            this.refreshGenerations = new RefreshGenerations(config);
            this.writer = new GitWriter(manager, refreshGenerations, new GitWriteGuard(config));
        }

        @Override
        public void close()
        {
            manager.close();
        }
    }
}
