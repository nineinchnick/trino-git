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

import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanBuilder;
import io.opentelemetry.api.trace.SpanContext;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.api.trace.StatusCode;
import io.opentelemetry.api.trace.Tracer;
import io.opentelemetry.context.Context;
import io.trino.Session;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.DynamicFilter;
import io.trino.spi.connector.MemoryContext;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.security.AccessDeniedException;
import io.trino.spi.security.ConnectorIdentity;
import io.trino.spi.security.Identity;
import io.trino.spi.type.VarcharType;
import io.trino.testing.DistributedQueryRunner;
import io.trino.testing.TestingConnectorSession;
import org.eclipse.jgit.api.Git;
import org.eclipse.jgit.lib.CommitBuilder;
import org.eclipse.jgit.lib.FileMode;
import org.eclipse.jgit.lib.GpgSignature;
import org.eclipse.jgit.lib.ObjectId;
import org.eclipse.jgit.lib.ObjectInserter;
import org.eclipse.jgit.lib.PersonIdent;
import org.eclipse.jgit.lib.Repository;
import org.eclipse.jgit.revwalk.RevCommit;
import org.eclipse.jgit.revwalk.RevWalk;
import org.eclipse.jgit.storage.file.FileRepositoryBuilder;
import org.eclipse.jgit.transport.RefSpec;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import pl.net.was.trino.git.GitSigningService.SigningFormat;
import pl.net.was.trino.git.GitSigningService.VerificationSummary;
import pl.net.was.trino.git.GitWriter.CommitRequest;
import pl.net.was.trino.git.GitWriter.FileChange;
import pl.net.was.trino.git.GitWriter.GcRequest;
import pl.net.was.trino.git.GitWriter.TagCreateRequest;
import pl.net.was.trino.git.GitWriter.WriteResult;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

import static com.google.common.io.MoreFiles.deleteRecursively;
import static com.google.common.io.RecursiveDeleteOption.ALLOW_INSECURE;
import static io.airlift.configuration.testing.ConfigAssertions.assertFullMapping;
import static io.airlift.configuration.testing.ConfigAssertions.assertRecordedDefaults;
import static io.airlift.configuration.testing.ConfigAssertions.recordDefaults;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static pl.net.was.trino.git.GitErrorCode.GIT_READ_ERROR;

public class TestGitGovernance
{
    @Test
    public void testSecurityConfigDefaultsAndMappings()
    {
        assertRecordedDefaults(recordDefaults(GitSecurityConfig.class)
                .setSecuritySystem(GitSecurityConfig.GitSecurity.SYSTEM));
        assertFullMapping(
                Map.of("git.security", "file"),
                new GitSecurityConfig().setSecuritySystem(GitSecurityConfig.GitSecurity.FILE));
    }

    @Test
    public void testBranchAccessControlRulesAndEmptyPrivilegesRejection(@TempDir Path tempDir)
            throws Exception
    {
        Path emptyPrivilegesFile = tempDir.resolve("empty-privileges.json");
        Files.writeString(emptyPrivilegesFile,
                """
                {
                  "rules": [
                    { "user": "alice", "branch": "main", "privileges": [], "allow": true }
                  ]
                }
                """);
        assertThatThrownBy(() -> GitBranchAccessControl.fromFile(emptyPrivilegesFile))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("must not be empty");

        Path policyFile = tempDir.resolve("branch-acl.json");
        Files.writeString(policyFile,
                """
                {
                  "rules": [
                    {
                      "user": "alice",
                      "schema": ".*",
                      "branch": "release/*",
                      "privileges": ["write"],
                      "allow": true
                    },
                    {
                      "group": "devs",
                      "schema": "app_.*",
                      "branch": "feature/*",
                      "privileges": ["write", "delete"],
                      "allow": true
                    },
                    {
                      "user": ".*",
                      "branch": "main",
                      "allow": false
                    }
                  ]
                }
                """);
        GitBranchAccessControl acl = GitBranchAccessControl.fromFile(policyFile);
        ConnectorSession alice = sessionFor("alice", Set.of("release"));
        ConnectorSession bob = sessionFor("bob", Set.of("devs"));

        // alice can write to release/*, cannot delete or force-push release/*, cannot write to main
        acl.checkCanMutateBranch(alice, "app_one", "refs/heads/release/1.0", false, false);
        assertThatThrownBy(() -> acl.checkCanMutateBranch(alice, "app_one", "refs/heads/release/1.0", true, false))
                .isInstanceOf(AccessDeniedException.class)
                .hasMessageNotContaining("Access Denied: Access Denied:");
        assertThatThrownBy(() -> acl.checkCanMutateBranch(alice, "app_one", "refs/heads/release/1.0", false, true))
                .isInstanceOf(AccessDeniedException.class);
        assertThatThrownBy(() -> acl.checkCanMutateBranch(alice, "app_one", "refs/heads/main", false, false))
                .isInstanceOf(AccessDeniedException.class);

        // bob in group devs can write/delete feature/* in app_*, denied in other schemas
        acl.checkCanMutateBranch(bob, "app_one", "refs/heads/feature/x", false, false);
        acl.checkCanMutateBranch(bob, "app_one", "refs/heads/feature/x", true, false);
        assertThatThrownBy(() -> acl.checkCanMutateBranch(bob, "other_repo", "refs/heads/feature/x", false, false))
                .isInstanceOf(AccessDeniedException.class);
    }

    @Test
    public void testPerSchemaProcedureAccessControlAndEndToEndBranchAcl(@TempDir Path tempDir)
            throws Exception
    {
        Path repoA = createBareRemote(tempDir.resolve("repo-a.git"));
        Path repoB = createBareRemote(tempDir.resolve("repo-b.git"));
        Path reposFile = tempDir.resolve("repos.json");
        Files.writeString(reposFile,
                """
                {
                  "repositories": {
                    "repo_a": { "url": "%s", "writable": true },
                    "repo_b": { "url": "%s", "writable": true }
                  }
                }
                """.formatted(repoA.toUri(), repoB.toUri()));

        Path securityRules = tempDir.resolve("security-rules.json");
        Files.writeString(securityRules,
                """
                {
                  "procedures": [
                    { "user": ".*", "schema": "system", "procedure": ".*", "privileges": ["EXECUTE"] }
                  ],
                  "tables": [
                    { "user": "alice", "schema": "repo_a", "table": ".*", "privileges": ["SELECT", "INSERT", "UPDATE", "DELETE", "OWNERSHIP"] },
                    { "user": "alice", "schema": "repo_b", "table": ".*", "privileges": ["SELECT"] }
                  ]
                }
                """);

        Path branchAcl = tempDir.resolve("branch-acl.json");
        Files.writeString(branchAcl,
                """
                {
                  "rules": [
                    { "user": "alice", "schema": "repo_a", "branch": "feature/*", "privileges": ["write", "delete"], "allow": true },
                    { "user": "alice", "schema": "repo_a", "branch": "main", "allow": false }
                  ]
                }
                """);

        Session aliceSession = testSessionBuilder()
                .setIdentity(Identity.ofUser("alice"))
                .setCatalog("git_acl")
                .setSchema("repo_a")
                .build();
        try (DistributedQueryRunner runner = DistributedQueryRunner.builder(aliceSession).setWorkerCount(0).build()) {
            runner.installPlugin(new GitPlugin());
            runner.createCatalog("git_acl", "git", Map.of(
                    "git.repositories-file", reposFile.toString(),
                    "git.allowed-schemes", "file",
                    "git.allow-writes", "true",
                    "git.allow-protected-branch-writes", "true",
                    "git.protected-branches", "release/*",
                    "git.security", "file",
                    "security.config-file", securityRules.toString(),
                    "git.branch-access-control-file", branchAcl.toString(),
                    "git.cache-directory", tempDir.resolve("acl-cache").toString()));

            // Procedures succeed on repo_a (where alice has table write + branch ACL privileges)
            runner.execute("CALL git_acl.system.create_branch(schema => 'repo_a', branch => 'feature/ok', from_ref => 'main', push => false)");
            runner.execute("CALL git_acl.system.commit_file(schema => 'repo_a', branch => 'feature/ok', path => 'f.txt', content => 'ok\n', message => 'Add f', push => false)");
            runner.execute("CALL git_acl.system.push(schema => 'repo_a', ref => 'feature/ok')");
            runner.execute("CALL git_acl.system.create_tag(schema => 'repo_a', tag => 'v1', target_ref => 'feature/ok', message => 'Tag')");
            runner.execute("CALL git_acl.system.gc(schema => 'repo_a', prune_now => false)");

            // Branch ACL blocks alice from writing to main via BOTH procedures and SQL DML
            assertThatThrownBy(() -> runner.execute("CALL git_acl.system.commit_file('repo_a', 'main', 'blocked.txt', 'no\n', 'Blocked')"))
                    .hasMessageContaining("Access Denied");
            assertThatThrownBy(() -> runner.execute(
                    Session.builder(aliceSession)
                            .setCatalogSessionProperty("git_acl", "branch", "main")
                            .setCatalogSessionProperty("git_acl", "commit_message", "Blocked DML")
                            .build(),
                    "INSERT INTO git_acl.repo_a.files (path, text) VALUES ('blocked.txt', 'no\n')"))
                    .hasMessageContaining("Access Denied");

            // Per-schema table permissions block alice from calling write procedures on repo_b
            assertThatThrownBy(() -> runner.execute("CALL git_acl.system.commit_file('repo_b', 'main', 'x.txt', 'no\n', 'Denied')"))
                    .hasMessageContaining("Access Denied");
            assertThatThrownBy(() -> runner.execute("CALL git_acl.system.create_tag('repo_b', 'v-denied', 'main', 'Denied')"))
                    .hasMessageContaining("Access Denied");
            assertThatThrownBy(() -> runner.execute("CALL git_acl.system.push('repo_b')"))
                    .hasMessageContaining("Access Denied");
            assertThatThrownBy(() -> runner.execute("CALL git_acl.system.gc('repo_b')"))
                    .hasMessageContaining("Access Denied");
        }
    }

    @Test
    public void testEncryptedSshSigningRevocationMalformedSignatureAndTracing(@TempDir Path tempDir)
            throws Exception
    {
        Path encryptedKeyFile = tempDir.resolve("signing_ed25519_enc");
        generateSshKey(encryptedKeyFile, "passphrase-123");

        String pubKey = Files.readString(Path.of(encryptedKeyFile + ".pub")).strip();
        Path allowedSigners = tempDir.resolve("allowed_signers");
        Files.writeString(allowedSigners, "signer@example.com " + pubKey + "\n");
        Path emptyRevoked = tempDir.resolve("empty.krl");
        generateKrl(emptyRevoked, List.of());

        Path remote = createBareRemote(tempDir.resolve("remote.git"));
        GitConfig config = new GitConfig()
                .setUrl(remote.toUri())
                .setAllowedSchemes(Set.of("file"))
                .setAllowWrites(true)
                .setWritable(true)
                .setAllowProtectedBranchWrites(true)
                .setSigningFormat(SigningFormat.SSH)
                .setSigningKeyPath(encryptedKeyFile.toFile())
                .setSigningKeyPassphrase("passphrase-123")
                .setSignCommits(true)
                .setSignTags(true)
                .setAllowedSignersFile(allowedSigners.toFile())
                .setRevokedSignersFile(emptyRevoked.toFile())
                .setCacheDirectory(tempDir.resolve("cache").toFile());

        RecordingTracer tracer = new RecordingTracer();
        GitTracing tracing = new GitTracing(tracer);
        GitSigningService signingService = new GitSigningService(config);
        RepositoryRegistry registry = new RepositoryRegistry(config);
        GitRepositoryManager manager = new GitRepositoryManager(config, registry, tracing);
        try {
            GitWriter writer = new GitWriter(manager, new RefreshGenerations(registry), new GitWriteGuard(config), signingService, tracing);
            ConnectorSession session = sessionFor("alice", Set.of());

            // 1. Encrypted SSH signing succeeds with correct passphrase for commits and annotated tags
            WriteResult signedCommit = writer.commitFiles(CommitRequest.builder("default", session)
                    .setBranch("main")
                    .setMessage("Signed commit with encrypted key")
                    .setChanges(List.of(FileChange.upsert("signed.txt", FileMode.REGULAR_FILE, "verified\n".getBytes(UTF_8))))
                    .build());

            WriteResult signedTag = writer.createTag(TagCreateRequest.builder("default", session, "v1-signed")
                    .setTargetRef("main")
                    .setMessage(Optional.of("Signed release tag"))
                    .build());

            writer.gc(GcRequest.builder("default", session).setPruneNow(false).build());

            // 2. Wrong and missing passphrases fail cleanly when signing
            GitSigningService wrongPassService = new GitSigningService(new GitConfig()
                    .setUrl(remote.toUri())
                    .setAllowedSchemes(Set.of("file"))
                    .setSigningFormat(SigningFormat.SSH)
                    .setSigningKeyPath(encryptedKeyFile.toFile())
                    .setSigningKeyPassphrase("wrong-passphrase")
                    .setSignCommits(true)
                    .setSignTags(true));
            GitWriter wrongPassWriter = new GitWriter(manager, new RefreshGenerations(registry), new GitWriteGuard(config), wrongPassService, tracing);
            assertThatThrownBy(() -> wrongPassWriter.commitFiles(CommitRequest.builder("default", session)
                    .setBranch("main")
                    .setMessage("Should fail signing")
                    .setChanges(List.of(FileChange.upsert("fail.txt", FileMode.REGULAR_FILE, "x\n".getBytes(UTF_8))))
                    .build()))
                    .isInstanceOf(TrinoException.class)
                    .hasMessageContaining("Failed to sign commit");

            GitSigningService missingPassService = new GitSigningService(new GitConfig()
                    .setUrl(remote.toUri())
                    .setAllowedSchemes(Set.of("file"))
                    .setSigningFormat(SigningFormat.SSH)
                    .setSigningKeyPath(encryptedKeyFile.toFile())
                    .setSignCommits(true)
                    .setSignTags(true));
            GitWriter missingPassWriter = new GitWriter(manager, new RefreshGenerations(registry), new GitWriteGuard(config), missingPassService, tracing);
            assertThatThrownBy(() -> missingPassWriter.createTag(TagCreateRequest.builder("default", session, "v-fail")
                    .setTargetRef("main")
                    .setMessage(Optional.of("Fail tag"))
                    .build()))
                    .isInstanceOf(TrinoException.class)
                    .hasMessageContaining("Failed to sign tag");

            try (Repository remoteRepo = new FileRepositoryBuilder().setGitDir(remote.toFile()).setMustExist(true).build()) {
                VerificationSummary commitVerify = signingService.verifyObject(remoteRepo, signedCommit.newOid());
                assertThat(commitVerify.verified()).isTrue();
                assertThat(commitVerify.status()).isEqualTo("good");
                assertThat(commitVerify.format()).contains("ssh");

                VerificationSummary tagVerify = signingService.verifyObject(remoteRepo, signedTag.newOid());
                assertThat(tagVerify.verified()).isTrue();
                assertThat(tagVerify.status()).isEqualTo("good");

                // original initial commit is unsigned
                VerificationSummary initialVerify = signingService.verifyObject(remoteRepo, signedCommit.oldOid());
                assertThat(initialVerify.verified()).isFalse();
                assertThat(initialVerify.status()).isEqualTo("unsigned");

                // 3. Revoked key in git.revoked-signers-file fails verification as 'bad'
                Path revokedFile = tempDir.resolve("revoked.krl");
                generateKrl(revokedFile, List.of(Path.of(encryptedKeyFile + ".pub")));
                GitSigningService revokedService = new GitSigningService(new GitConfig()
                        .setUrl(remote.toUri())
                        .setAllowedSchemes(Set.of("file"))
                        .setAllowedSignersFile(allowedSigners.toFile())
                        .setRevokedSignersFile(revokedFile.toFile()));
                VerificationSummary revokedResult = revokedService.verifyObject(remoteRepo, signedCommit.newOid());
                assertThat(revokedResult.verified()).isFalse();
                assertThat(revokedResult.status()).isEqualTo("bad");

                // 3b. Expired signer entry in allowed_signers returns status 'expired'
                Path expiredSigners = tempDir.resolve("expired_allowed_signers");
                Files.writeString(expiredSigners, "signer@example.com valid-before=\"19990101\" " + pubKey + "\n");
                GitSigningService expiredService = new GitSigningService(new GitConfig()
                        .setUrl(remote.toUri())
                        .setAllowedSchemes(Set.of("file"))
                        .setAllowedSignersFile(expiredSigners.toFile()));
                VerificationSummary expiredResult = expiredService.verifyObject(remoteRepo, signedCommit.newOid());
                assertThat(expiredResult.verified()).isFalse();
                assertThat(expiredResult.status()).isEqualTo("expired");

                // 4. Deleting a configured revocation file after startup fails closed with GIT_READ_ERROR
                Files.delete(revokedFile);
                assertThatThrownBy(() -> revokedService.verifyObject(remoteRepo, signedCommit.newOid()))
                        .isInstanceOf(TrinoException.class)
                        .extracting(e -> ((TrinoException) e).getErrorCode())
                        .isEqualTo(GIT_READ_ERROR.toErrorCode());

                // 5. Malformed SSH signature returns status 'bad' instead of crashing the query
                ObjectId malformedCommitId = insertMalformedSignedCommit(remoteRepo, signedCommit.newOid());
                VerificationSummary malformedVerify = signingService.verifyObject(remoteRepo, malformedCommitId);
                assertThat(malformedVerify.verified()).isFalse();
                assertThat(malformedVerify.status()).isEqualTo("bad");
            }

            // 6. Verify git.walk and git.diff async spans are ended after page/split consumption
            GitClient client = new GitClient(config, registry, TESTING_TYPE_MANAGER);
            GitPageSourceProvider pageSourceProvider = new GitPageSourceProvider(manager, client, new GitFunctionProvider(manager, new PinnedSnapshots(manager, new RefreshGenerations(registry)), registry, signingService), tracing);
            GitTableHandle diffsTable = new GitTableHandle("default", "diffs", TupleDomain.all());
            GitSplit diffSplit = GitSplit.builder(new SchemaTableName("default", "diffs"), Snapshot.latest(0))
                    .setCommitIds(Optional.of(List.of(signedCommit.newOid().getName())))
                    .build();
            try (var pageSource = pageSourceProvider.createPageSource(
                    new GitTransactionHandle(UUID.randomUUID()),
                    session,
                    diffSplit,
                    diffsTable,
                    Optional.empty(),
                    List.of(new GitColumnHandle("commit_id", VarcharType.VARCHAR, 0)),
                    DynamicFilter.EMPTY,
                    MemoryContext.NO_LIMIT)) {
                while (!pageSource.isFinished()) {
                    pageSource.getNextSourcePage();
                }
            }

            // 7. Verify tracing emitted clone, fetch, push, gc, and diff spans
            assertThat(tracer.endedSpans).contains("git.clone", "git.fetch", "git.push", "git.gc", "git.diff");
        }
        finally {
            manager.close();
        }

        // 8. Verify failed clone records ERROR status on git.clone span
        RecordingTracer errorTracer = new RecordingTracer();
        GitConfig missingRemoteConfig = new GitConfig()
                .setUrl(tempDir.resolve("does-not-exist.git").toUri())
                .setAllowedSchemes(Set.of("file"))
                .setCacheDirectory(tempDir.resolve("err-cache").toFile());
        GitRepositoryManager errorManager = new GitRepositoryManager(missingRemoteConfig, new RepositoryRegistry(missingRemoteConfig), new GitTracing(errorTracer));
        try {
            assertThatThrownBy(() -> errorManager.getRepository("default", Snapshot.latest(0)))
                    .isInstanceOf(TrinoException.class);
            assertThat(errorTracer.erroredSpans).contains("git.clone");
        }
        finally {
            errorManager.close();
        }

        // 9. Verify SQL verify_signature() and git.security=read-only in a live Trino query runner
        Session session = testSessionBuilder()
                .setCatalog("git_signed")
                .setSchema("default")
                .build();
        try (DistributedQueryRunner runner = DistributedQueryRunner.builder(session).setWorkerCount(0).build()) {
            runner.installPlugin(new GitPlugin());
            runner.createCatalog("git_signed", "git", Map.of(
                    "git.url", remote.toUri().toString(),
                    "git.allowed-schemes", "file",
                    "git.security", "read-only",
                    "git.allowed-signers-file", allowedSigners.toString(),
                    "git.revoked-signers-file", emptyRevoked.toString(),
                    "git.cache-directory", tempDir.resolve("trino-cache").toString()));

            String commitStatus = (String) runner.execute("SELECT git_signed.system.verify_signature('default', 'main')")
                    .getOnlyValue();
            assertThat(commitStatus).isEqualTo("good");

            String tagStatus = (String) runner.execute("SELECT git_signed.system.verify_signature('default', 'refs/tags/v1-signed')")
                    .getOnlyValue();
            assertThat(tagStatus).isEqualTo("good");

            String unsignedStatus = (String) runner.execute("SELECT git_signed.system.verify_signature('default', 'main~1')")
                    .getOnlyValue();
            assertThat(unsignedStatus).isEqualTo("unsigned");

            // read-only catalog access control rejects DDL even before connector write checks
            assertThatThrownBy(() -> runner.execute("CREATE SCHEMA git_signed.blocked"))
                    .hasMessageContaining("Access Denied");
        }
    }

    private static void generateKrl(Path krlFile, List<Path> revokedPubKeys)
            throws Exception
    {
        List<String> command = new ArrayList<>();
        command.add("ssh-keygen");
        command.add("-q");
        command.add("-k");
        command.add("-f");
        command.add(krlFile.toString());
        for (Path pubKey : revokedPubKeys) {
            command.add(pubKey.toString());
        }
        Process process = new ProcessBuilder(command)
                .redirectErrorStream(true)
                .start();
        String output = new String(process.getInputStream().readAllBytes(), UTF_8);
        assertThat(process.waitFor()).as("ssh-keygen -k output: %s", output).isZero();
    }

    private static void generateSshKey(Path keyFile, String passphrase)
            throws Exception
    {
        Process keygen = new ProcessBuilder(
                "ssh-keygen",
                "-t",
                "ed25519",
                "-N",
                passphrase,
                "-C",
                "signer@example.com",
                "-f",
                keyFile.toString())
                .redirectErrorStream(true)
                .start();
        String keygenOutput = new String(keygen.getInputStream().readAllBytes(), UTF_8);
        assertThat(keygen.waitFor()).as("ssh-keygen output: %s", keygenOutput).isZero();
    }

    private static ObjectId insertMalformedSignedCommit(Repository repository, ObjectId baseCommitId)
            throws Exception
    {
        try (RevWalk walk = new RevWalk(repository);
                ObjectInserter inserter = repository.newObjectInserter()) {
            RevCommit base = walk.parseCommit(baseCommitId);
            CommitBuilder builder = new CommitBuilder();
            builder.setTreeId(base.getTree().getId());
            builder.setParentId(base.getId());
            PersonIdent ident = new PersonIdent("Test", "test@example.com", Instant.ofEpochSecond(1_700_000_000L), ZoneOffset.UTC);
            builder.setAuthor(ident);
            builder.setCommitter(ident);
            builder.setMessage("Malformed signed commit\n");
            builder.setGpgSignature(new GpgSignature(
                    """
                    -----BEGIN SSH SIGNATURE-----
                    bm90LWEtdmFsaWQtc3NoLXNpZ25hdHVyZS1ibG9i
                    -----END SSH SIGNATURE-----
                    """.getBytes(UTF_8)));
            ObjectId id = inserter.insert(builder);
            inserter.flush();
            return id;
        }
    }

    private static ConnectorSession sessionFor(String user, Set<String> groups)
    {
        return TestingConnectorSession.builder()
                .setIdentity(ConnectorIdentity.forUser(user).withGroups(groups).build())
                .setPropertyMetadata(new GitSessionProperties().getSessionProperties())
                .build();
    }

    private static Path createBareRemote(Path barePath)
            throws Exception
    {
        Path workDir = Files.createTempDirectory("trino-git-gov-work-");
        try (Git _ = Git.init().setBare(true).setInitialBranch("main").setDirectory(barePath.toFile()).call();
                Git work = Git.init().setInitialBranch("main").setDirectory(workDir.toFile()).call()) {
            Files.writeString(workDir.resolve("README.md"), "gov\n");
            work.add().addFilepattern("README.md").call();
            work.commit().setAuthor("Init", "init@example.com").setCommitter("Init", "init@example.com").setMessage("Init").call();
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

    private static final class RecordingTracer
            implements Tracer
    {
        private final List<String> endedSpans = new CopyOnWriteArrayList<>();
        private final List<String> erroredSpans = new CopyOnWriteArrayList<>();

        @Override
        public SpanBuilder spanBuilder(String spanName)
        {
            return new SpanBuilder()
            {
                @Override
                public SpanBuilder setParent(Context context)
                {
                    return this;
                }

                @Override
                public SpanBuilder setNoParent()
                {
                    return this;
                }

                @Override
                public SpanBuilder addLink(SpanContext spanContext)
                {
                    return this;
                }

                @Override
                public SpanBuilder addLink(SpanContext spanContext, Attributes attributes)
                {
                    return this;
                }

                @Override
                public SpanBuilder setAttribute(String key, String value)
                {
                    return this;
                }

                @Override
                public SpanBuilder setAttribute(String key, long value)
                {
                    return this;
                }

                @Override
                public SpanBuilder setAttribute(String key, double value)
                {
                    return this;
                }

                @Override
                public SpanBuilder setAttribute(String key, boolean value)
                {
                    return this;
                }

                @Override
                public <T> SpanBuilder setAttribute(AttributeKey<T> key, T value)
                {
                    return this;
                }

                @Override
                public SpanBuilder setSpanKind(SpanKind spanKind)
                {
                    return this;
                }

                @Override
                public SpanBuilder setStartTimestamp(long startTimestamp, TimeUnit unit)
                {
                    return this;
                }

                @Override
                public Span startSpan()
                {
                    return new RecordingSpan(spanName, endedSpans, erroredSpans);
                }
            };
        }
    }

    private static final class RecordingSpan
            implements Span
    {
        private final String name;
        private final List<String> endedSpans;
        private final List<String> erroredSpans;

        private RecordingSpan(String name, List<String> endedSpans, List<String> erroredSpans)
        {
            this.name = name;
            this.endedSpans = endedSpans;
            this.erroredSpans = erroredSpans;
        }

        @Override
        public <T> Span setAttribute(AttributeKey<T> key, T value)
        {
            return this;
        }

        @Override
        public Span addEvent(String name, Attributes attributes)
        {
            return this;
        }

        @Override
        public Span addEvent(String name, Attributes attributes, long timestamp, TimeUnit unit)
        {
            return this;
        }

        @Override
        public Span setStatus(StatusCode statusCode, String description)
        {
            if (statusCode == StatusCode.ERROR) {
                erroredSpans.add(name);
            }
            return this;
        }

        @Override
        public Span recordException(Throwable exception, Attributes additionalAttributes)
        {
            return this;
        }

        @Override
        public Span updateName(String name)
        {
            return this;
        }

        @Override
        public void end()
        {
            endedSpans.add(name);
        }

        @Override
        public void end(long timestamp, TimeUnit unit)
        {
            endedSpans.add(name);
        }

        @Override
        public SpanContext getSpanContext()
        {
            return SpanContext.getInvalid();
        }

        @Override
        public boolean isRecording()
        {
            return true;
        }
    }
}
