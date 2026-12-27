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
import io.trino.spi.ErrorCodeSupplier;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.RetryMode;
import io.trino.spi.type.TimeZoneKey;
import io.trino.testing.TestingConnectorSession;
import org.eclipse.jgit.api.Git;
import org.eclipse.jgit.lib.FileMode;
import org.eclipse.jgit.lib.PersonIdent;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;

import static io.airlift.units.DataSize.Unit.KILOBYTE;
import static io.trino.spi.StandardErrorCode.INVALID_ARGUMENTS;
import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static pl.net.was.trino.git.GitErrorCode.GIT_CONFLICT;
import static pl.net.was.trino.git.GitErrorCode.GIT_INVALID_PATH;
import static pl.net.was.trino.git.GitErrorCode.GIT_INVALID_REF;
import static pl.net.was.trino.git.GitErrorCode.GIT_NON_FAST_FORWARD;
import static pl.net.was.trino.git.GitErrorCode.GIT_PROTECTED_BRANCH;
import static pl.net.was.trino.git.GitErrorCode.GIT_WRITE_DISABLED;

public class TestGitWriteGuard
{
    private static final URI REPO_URI = URI.create("https://example.com/repo.git");

    @Test
    public void testRequireWritableEnforcesCatalogAndRepoFlags()
    {
        RepositorySpec readOnlyRepo = RepositorySpec.builder("ro", REPO_URI).setWritable(false).build();
        RepositorySpec writableRepo = RepositorySpec.builder("rw", REPO_URI).setWritable(true).build();
        RepositorySpec partialRepo = RepositorySpec.builder("partial", REPO_URI)
                .setMode(RepositoryMode.PARTIAL_CLONE)
                .setFilter(Optional.of("blob:none"))
                .setWritable(true)
                .build();
        RepositorySpec shallowRepo = RepositorySpec.builder("shallow", REPO_URI)
                .setMode(RepositoryMode.PARTIAL_CLONE)
                .setCloneDepth(OptionalInt.of(1))
                .setWritable(true)
                .build();

        GitWriteGuard defaultGuard = new GitWriteGuard(new GitConfig());
        assertTrinoError(() -> defaultGuard.requireWritable(readOnlyRepo), GIT_WRITE_DISABLED);
        assertTrinoError(() -> defaultGuard.requireWritable(writableRepo), GIT_WRITE_DISABLED);

        GitWriteGuard writeEnabledGuard = new GitWriteGuard(new GitConfig().setAllowWrites(true));
        assertTrinoError(() -> writeEnabledGuard.requireWritable(readOnlyRepo), GIT_WRITE_DISABLED);
        assertThatCode(() -> writeEnabledGuard.requireWritable(writableRepo)).doesNotThrowAnyException();
        assertTrinoError(() -> writeEnabledGuard.requireWritable(partialRepo), NOT_SUPPORTED);
        assertTrinoError(() -> writeEnabledGuard.requireWritable(shallowRepo), NOT_SUPPORTED);
    }

    @Test
    public void testNonBareLocalDirectCheckedOutBranchAndLinkedWorktreesRejected(@TempDir Path tempDir)
            throws Exception
    {
        Path repoDir = tempDir.resolve("nonbare");
        try (Git git = Git.init().setInitialBranch("main").setDirectory(repoDir.toFile()).call()) {
            Files.writeString(repoDir.resolve("README.md"), "hello\n");
            git.add().addFilepattern("README.md").call();
            git.commit().setAuthor("Alice", "alice@example.com").setCommitter("Alice", "alice@example.com").setMessage("init").call();
            git.branchCreate().setName("linked").call();
            git.branchCreate().setName("other").call();

            // simulate a linked worktree checking out refs/heads/linked
            Path worktreeMeta = repoDir.resolve(".git/worktrees/wt1");
            Files.createDirectories(worktreeMeta);
            Files.writeString(worktreeMeta.resolve("HEAD"), "ref: refs/heads/linked\n");

            // chained symbolic ref: HEAD -> refs/heads/alias -> refs/heads/main
            git.getRepository().updateRef("refs/heads/alias").link("refs/heads/main");
            git.getRepository().updateRef("HEAD").link("refs/heads/alias");

            RepositorySpec spec = RepositorySpec.builder("local", repoDir.toUri())
                    .setMode(RepositoryMode.LOCAL_DIRECT)
                    .setWritable(true)
                    .setProtectedBranches(List.of())
                    .build();
            GitWriteGuard guard = new GitWriteGuard(new GitConfig().setAllowWrites(true));

            assertTrinoError(() -> guard.requireWritableRepository(spec, git.getRepository(), "refs/heads/main"), GIT_CONFLICT);
            assertTrinoError(() -> guard.requireWritableRepository(spec, git.getRepository(), "refs/heads/linked"), GIT_CONFLICT);
            assertThatCode(() -> guard.requireWritableRepository(spec, git.getRepository(), "refs/heads/other")).doesNotThrowAnyException();
            assertThatCode(() -> guard.requireWritableRepository(spec, git.getRepository(), "refs/tags/v1.0")).doesNotThrowAnyException();

            // malformed linked worktree HEAD fails closed
            Files.writeString(worktreeMeta.resolve("HEAD"), "not-a-ref-or-oid\n");
            assertTrinoError(() -> guard.requireWritableRepository(spec, git.getRepository(), "refs/heads/other"), GIT_CONFLICT);

            // valid detached OID in linked worktree allows writing other branches
            Files.writeString(worktreeMeta.resolve("HEAD"), "1111111111111111111111111111111111111111\n");
            assertThatCode(() -> guard.requireWritableRepository(spec, git.getRepository(), "refs/heads/other")).doesNotThrowAnyException();
        }
    }

    @Test
    public void testProtectedBranchGlobs()
    {
        RepositorySpec spec = RepositorySpec.builder("repo", REPO_URI)
                .setWritable(true)
                .setProtectedBranches(List.of("main", "master", "release/*", "refs/heads/prod/**"))
                .build();

        GitWriteGuard strictGuard = new GitWriteGuard(new GitConfig().setAllowWrites(true));
        assertTrinoError(() -> strictGuard.checkProtectedBranch(spec, "refs/heads/main", false, false), GIT_PROTECTED_BRANCH);
        assertTrinoError(() -> strictGuard.checkProtectedBranch(spec, "refs/heads/master", false, false), GIT_PROTECTED_BRANCH);
        assertTrinoError(() -> strictGuard.checkProtectedBranch(spec, "refs/heads/release/1.2", false, false), GIT_PROTECTED_BRANCH);
        assertTrinoError(() -> strictGuard.checkProtectedBranch(spec, "refs/heads/prod/eu/v1", false, false), GIT_PROTECTED_BRANCH);
        assertThatCode(() -> strictGuard.checkProtectedBranch(spec, "refs/heads/feature/x", false, false)).doesNotThrowAnyException();
        assertThatCode(() -> strictGuard.checkProtectedBranch(spec, "refs/heads/release/2026/1.0", false, false)).doesNotThrowAnyException();
        // tags are not affected by branch protection
        assertThatCode(() -> strictGuard.checkProtectedBranch(spec, "refs/tags/main", true, true)).doesNotThrowAnyException();

        GitWriteGuard allowFfGuard = new GitWriteGuard(new GitConfig()
                .setAllowWrites(true)
                .setAllowProtectedBranchWrites(true));
        // fast-forward write allowed when allow-protected-branch-writes=true, but delete and force still blocked
        assertThatCode(() -> allowFfGuard.checkProtectedBranch(spec, "refs/heads/main", false, false)).doesNotThrowAnyException();
        assertTrinoError(() -> allowFfGuard.checkProtectedBranch(spec, "refs/heads/main", true, false), GIT_PROTECTED_BRANCH);
        assertTrinoError(() -> allowFfGuard.checkProtectedBranch(spec, "refs/heads/release/1.0", false, true), GIT_PROTECTED_BRANCH);
    }

    @Test
    public void testForceUpdatePolicy()
    {
        GitWriteGuard noForce = new GitWriteGuard(new GitConfig().setAllowWrites(true).setAllowForcePush(false));
        assertThatCode(() -> noForce.checkForceUpdateAllowed(false, false)).doesNotThrowAnyException();
        assertTrinoError(() -> noForce.checkForceUpdateAllowed(true, true), GIT_NON_FAST_FORWARD);

        GitWriteGuard withForce = new GitWriteGuard(new GitConfig().setAllowWrites(true).setAllowForcePush(true));
        assertTrinoError(() -> withForce.checkForceUpdateAllowed(true, false), GIT_NON_FAST_FORWARD);
        assertThatCode(() -> withForce.checkForceUpdateAllowed(true, true)).doesNotThrowAnyException();
    }

    @Test
    public void testPathValidation()
    {
        assertThatCode(() -> GitWriteGuard.validatePath("README.md")).doesNotThrowAnyException();
        assertThatCode(() -> GitWriteGuard.validatePath("src/main/java/App.java")).doesNotThrowAnyException();
        assertThatCode(() -> GitWriteGuard.validatePath(".gitignore")).doesNotThrowAnyException();
        assertThatCode(() -> GitWriteGuard.validatePath(".gitattributes")).doesNotThrowAnyException();
        assertThatCode(() -> GitWriteGuard.validatePath(".github/workflows/ci.yml")).doesNotThrowAnyException();
        assertThatCode(() -> GitWriteGuard.validatePath("docs/v1.2..3/notes.txt")).doesNotThrowAnyException();

        List<String> invalidPaths = List.of(
                "",
                "/leading/slash",
                "trailing/slash/",
                "double//slash",
                ".",
                "..",
                "./file.txt",
                "dir/../secret.txt",
                "dir/.",
                "a\0b",
                ".git",
                ".GIT",
                ".git/config",
                "sub/.Git/hooks/pre-commit",
                "sub/.git./config",
                "sub/.git /config",
                "dir\\file.txt",
                "git~1/config",
                "sub/.g\u200cit/config",
                "a".repeat(GitWriteGuard.MAX_PATH_BYTES + 1));
        for (String badPath : invalidPaths) {
            assertTrinoError(() -> GitWriteGuard.validatePath(badPath), GIT_INVALID_PATH);
        }
        assertTrinoError(() -> GitWriteGuard.validatePath(null), GIT_INVALID_PATH);
    }

    @Test
    public void testRefAndBranchValidation()
    {
        assertThat(GitWriteGuard.resolveBranchRef("feature/foo")).isEqualTo("refs/heads/feature/foo");
        assertThat(GitWriteGuard.resolveBranchRef("refs/heads/main")).isEqualTo("refs/heads/main");
        assertThatCode(() -> GitWriteGuard.validateFullRefName("refs/tags/v1.0")).doesNotThrowAnyException();
        assertThatCode(() -> GitWriteGuard.validateFullRefName("refs/notes/commits")).doesNotThrowAnyException();

        for (String badBranch : List.of("", "  ", "HEAD", "refs/heads/HEAD", "-dash", "refs/heads/-dash", "refs/tags/v1", "a..b", "bad ref", "bad~1", "bad^1", "foo.lock/bar", " leading", "trailing ", "a\nb")) {
            assertTrinoError(() -> GitWriteGuard.resolveBranchRef(badBranch), GIT_INVALID_REF);
        }
        for (String badRef : List.of("", "HEAD", "main", "refs/heads/HEAD", "refs/heads/-dash", "refs/heads/a..b", "refs/heads/a b", "refs/heads/x.lock", "refs/heads/x.lock/y", "refs/trino-pending/refs/heads/main")) {
            assertTrinoError(() -> GitWriteGuard.validateFullRefName(badRef), GIT_INVALID_REF);
        }
    }

    @Test
    public void testFileModeRetryModeAndPayloadLimits()
    {
        assertThatCode(() -> GitWriteGuard.validateBlobFileMode(FileMode.REGULAR_FILE)).doesNotThrowAnyException();
        assertThatCode(() -> GitWriteGuard.validateBlobFileMode(FileMode.EXECUTABLE_FILE)).doesNotThrowAnyException();
        assertThatCode(() -> GitWriteGuard.validateBlobFileMode(FileMode.SYMLINK)).doesNotThrowAnyException();
        assertTrinoError(() -> GitWriteGuard.validateBlobFileMode(FileMode.TREE), INVALID_ARGUMENTS);
        assertTrinoError(() -> GitWriteGuard.validateBlobFileMode(FileMode.GITLINK), INVALID_ARGUMENTS);
        assertTrinoError(() -> GitWriteGuard.validateBlobFileMode(null), INVALID_ARGUMENTS);

        GitWriteGuard guard = new GitWriteGuard(new GitConfig().setMaxWritePayloadBytes(DataSize.of(4, KILOBYTE)));
        assertThatCode(() -> guard.validateRetryMode(RetryMode.NO_RETRIES)).doesNotThrowAnyException();
        assertTrinoError(() -> guard.validateRetryMode(RetryMode.RETRIES_ENABLED), NOT_SUPPORTED);
        assertThatCode(() -> guard.validatePayloadBytes(4096)).doesNotThrowAnyException();
        assertTrinoError(() -> guard.validatePayloadBytes(4097), INVALID_ARGUMENTS);
        assertTrinoError(() -> guard.validatePayloadBytes(-1), INVALID_ARGUMENTS);
    }

    @Test
    public void testPushResolutionIdentityAndCommitMessageFormatting()
    {
        GitWriteGuard guard = new GitWriteGuard(new GitConfig()
                .setAuthorEmailTemplate("${user}@corp.example")
                .setAllowAutoCommitMessage(false)
                .setIncludeQueryIdTrailer(true));
        GitSessionProperties sessionProperties = new GitSessionProperties();
        ConnectorSession defaultSession = TestingConnectorSession.builder()
                .setPropertyMetadata(sessionProperties.getSessionProperties())
                .setTimeZoneKey(TimeZoneKey.getTimeZoneKey("America/New_York"))
                .build();

        RepositorySpec remoteSpec = RepositorySpec.builder("remote", REPO_URI).setMode(RepositoryMode.REMOTE_CLONE).build();
        RepositorySpec localSpec = RepositorySpec.builder("local", URI.create("file:///tmp/repo")).setMode(RepositoryMode.LOCAL_DIRECT).build();
        assertThat(guard.resolvePush(defaultSession, remoteSpec)).isTrue();
        assertThat(guard.resolvePush(defaultSession, localSpec)).isFalse();

        ConnectorSession explicitPushTrue = TestingConnectorSession.builder()
                .setPropertyMetadata(sessionProperties.getSessionProperties())
                .setPropertyValues(Map.of(GitSessionProperties.PUSH, true))
                .build();
        assertTrinoError(() -> guard.resolvePush(explicitPushTrue, localSpec), INVALID_ARGUMENTS);

        ConnectorSession explicitPushFalse = TestingConnectorSession.builder()
                .setPropertyMetadata(sessionProperties.getSessionProperties())
                .setPropertyValues(Map.of(GitSessionProperties.PUSH, false))
                .build();
        assertThat(guard.resolvePush(explicitPushFalse, remoteSpec)).isFalse();

        Instant now = Instant.parse("2026-06-01T12:00:00Z");
        PersonIdent author = guard.resolveAuthor(defaultSession, Optional.empty(), Optional.empty(), now);
        assertThat(author.getName()).isEqualTo(defaultSession.getUser());
        assertThat(author.getEmailAddress()).isEqualTo(defaultSession.getUser() + "@corp.example");
        assertThat(author.getZoneOffset().getTotalSeconds()).isEqualTo(-4 * 3600);

        PersonIdent customAuthor = guard.resolveAuthor(defaultSession, Optional.of("Jane Doe"), Optional.of("jane@example.org"), now);
        assertThat(customAuthor.getName()).isEqualTo("Jane Doe");
        assertThat(customAuthor.getEmailAddress()).isEqualTo("jane@example.org");

        // missing commit message rejected when allow-auto-commit-message=false
        assertTrinoError(() -> guard.formatCommitMessage(Optional.empty(), defaultSession, "auto"), INVALID_ARGUMENTS);

        String formatted = guard.formatCommitMessage(Optional.of("Add config file"), defaultSession, "auto");
        assertThat(formatted).isEqualTo("Add config file\n\nTrino-Query-Id: " + defaultSession.getQueryId() + "\n");

        // existing trailer paragraph appends without an extra blank line
        String withExistingTrailer = guard.formatCommitMessage(
                Optional.of("Add config file\n\nSigned-off-by: Alice <alice@example.com>"),
                defaultSession,
                "auto");
        assertThat(withExistingTrailer).isEqualTo(
                "Add config file\n\nSigned-off-by: Alice <alice@example.com>\nTrino-Query-Id: " + defaultSession.getQueryId() + "\n");

        // matching query-id trailer in footer is not duplicated, while conflicting footer value is rejected
        String matchingTrailer = guard.formatCommitMessage(
                Optional.of("Add config file\n\nTrino-Query-Id: " + defaultSession.getQueryId()),
                defaultSession,
                "auto");
        assertThat(matchingTrailer).isEqualTo("Add config file\n\nTrino-Query-Id: " + defaultSession.getQueryId() + "\n");
        assertTrinoError(
                () -> guard.formatCommitMessage(
                        Optional.of("Add config file\n\nTrino-Query-Id: forged_query_id"),
                        defaultSession,
                        "auto"),
                INVALID_ARGUMENTS);
        // body mention outside trailer paragraph still gets an authoritative footer trailer
        String bodyMention = guard.formatCommitMessage(
                Optional.of("References Trino-Query-Id: " + defaultSession.getQueryId() + "\n\nMore details"),
                defaultSession,
                "auto");
        assertThat(bodyMention).endsWith("\n\nTrino-Query-Id: " + defaultSession.getQueryId() + "\n");

        // compact footer value without space and continuation lines follow JGit FooterLine semantics
        assertTrinoError(
                () -> guard.formatCommitMessage(
                        Optional.of("Add config file\n\nTrino-Query-Id:forged_compact_id"),
                        defaultSession,
                        "auto"),
                INVALID_ARGUMENTS);
        String withCompactAndMultilineFooter = guard.formatCommitMessage(
                Optional.of("Add config file\n\nSigned-off-by:Alice\nReviewed-by: Bob\n  and Carol"),
                defaultSession,
                "auto");
        assertThat(withCompactAndMultilineFooter).isEqualTo(
                "Add config file\n\nSigned-off-by:Alice\nReviewed-by: Bob\n  and Carol\nTrino-Query-Id: " + defaultSession.getQueryId() + "\n");

        // oversized commit message rejected
        assertTrinoError(
                () -> guard.formatCommitMessage(
                        Optional.of("x".repeat(GitWriteGuard.MAX_COMMIT_MESSAGE_BYTES + 1)),
                        defaultSession,
                        "auto"),
                INVALID_ARGUMENTS);

        // auto commit message allowed when configured
        GitWriteGuard autoGuard = new GitWriteGuard(new GitConfig()
                .setAllowAutoCommitMessage(true)
                .setIncludeQueryIdTrailer(false));
        assertThat(autoGuard.formatCommitMessage(Optional.empty(), defaultSession, "Update 2 files"))
                .isEqualTo("Update 2 files\n");
    }

    @Test
    public void testFetchRefspecCoverageRules()
    {
        RepositorySpec defaultMirror = RepositorySpec.builder("default", REPO_URI).build();
        assertThat(GitWriteGuard.isCoveredByFetchRefspecs(defaultMirror, "refs/heads/feature", false, false)).isTrue();
        assertThat(GitWriteGuard.isCoveredByFetchRefspecs(defaultMirror, "refs/heads/feature", true, false)).isTrue();
        assertThat(GitWriteGuard.isCoveredByFetchRefspecs(defaultMirror, "refs/heads/feature", false, true)).isTrue();
        assertThat(GitWriteGuard.isCoveredByFetchRefspecs(defaultMirror, "refs/notes/commits", false, false)).isFalse();

        // explicit non-wildcard refspec allows updates but rejects deletes (which would break FetchProcess.expandSingle)
        RepositorySpec explicitBranch = RepositorySpec.builder("explicit", REPO_URI)
                .setFetchRefspecs(List.of("+refs/heads/feature:refs/heads/feature"))
                .build();
        assertThat(GitWriteGuard.isCoveredByFetchRefspecs(explicitBranch, "refs/heads/feature", false, false)).isTrue();
        assertThat(GitWriteGuard.isCoveredByFetchRefspecs(explicitBranch, "refs/heads/feature", true, false)).isFalse();
        assertThat(GitWriteGuard.isCoveredByFetchRefspecs(explicitBranch, "refs/heads/other", false, false)).isFalse();

        // wildcard followed by an explicit refspec still forbids deleting the explicit source
        RepositorySpec wildcardThenExplicit = RepositorySpec.builder("mixed", REPO_URI)
                .setFetchRefspecs(List.of("+refs/heads/*:refs/heads/*", "+refs/heads/feature:refs/heads/feature"))
                .build();
        assertThat(GitWriteGuard.isCoveredByFetchRefspecs(wildcardThenExplicit, "refs/heads/feature", false, false)).isTrue();
        assertThat(GitWriteGuard.isCoveredByFetchRefspecs(wildcardThenExplicit, "refs/heads/feature", true, false)).isFalse();
        assertThat(GitWriteGuard.isCoveredByFetchRefspecs(wildcardThenExplicit, "refs/heads/other", true, false)).isTrue();

        // non-force refspec rejects force updates because existing workers would fail to fetch non-FF updates
        RepositorySpec nonForce = RepositorySpec.builder("nonforce", REPO_URI)
                .setFetchRefspecs(List.of("refs/heads/*:refs/heads/*"))
                .build();
        assertThat(GitWriteGuard.isCoveredByFetchRefspecs(nonForce, "refs/heads/feature", false, false)).isTrue();
        assertThat(GitWriteGuard.isCoveredByFetchRefspecs(nonForce, "refs/heads/feature", false, true)).isFalse();

        // earlier remapping shadows a later identity mapping
        RepositorySpec shadowed = RepositorySpec.builder("shadowed", REPO_URI)
                .setFetchRefspecs(List.of("+refs/heads/*:refs/remotes/origin/*", "+refs/heads/*:refs/heads/*"))
                .build();
        assertThat(GitWriteGuard.isCoveredByFetchRefspecs(shadowed, "refs/heads/feature", false, false)).isFalse();
    }

    private static void assertTrinoError(Runnable action, ErrorCodeSupplier expected)
    {
        assertThatThrownBy(action::run)
                .isInstanceOf(TrinoException.class)
                .extracting(t -> ((TrinoException) t).getErrorCode())
                .isEqualTo(expected.toErrorCode());
    }
}
