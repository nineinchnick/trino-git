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
import io.trino.spi.TrinoException;
import io.trino.spi.catalog.CatalogName;
import io.trino.spi.connector.ConnectorSession;
import io.trino.testing.TestingConnectorSession;
import org.eclipse.jgit.api.Git;
import org.eclipse.jgit.lib.FileMode;
import org.eclipse.jgit.transport.RefSpec;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import pl.net.was.trino.git.GitWriter.CommitRequest;
import pl.net.was.trino.git.GitWriter.FileChange;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.net.URI;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static io.trino.spi.StandardErrorCode.ALREADY_EXISTS;
import static io.trino.spi.StandardErrorCode.INVALID_ARGUMENTS;
import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static io.trino.spi.StandardErrorCode.SCHEMA_NOT_EMPTY;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.nio.file.StandardOpenOption.CREATE;
import static java.nio.file.StandardOpenOption.READ;
import static java.nio.file.StandardOpenOption.WRITE;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static pl.net.was.trino.git.GitErrorCode.GIT_CONFLICT;
import static pl.net.was.trino.git.GitErrorCode.GIT_WRITE_DISABLED;

public class TestRepositoryRegistry
{
    @Test
    public void testManagedBareRepoLifecyclePersistenceAndExactIntervals(@TempDir Path tempDir)
            throws Exception
    {
        Path cacheDir = tempDir.resolve("cache");
        GitConfig config = new GitConfig()
                .setAllowWrites(true)
                .setCacheDirectory(cacheDir.toFile());

        RepositoryRegistry registry = new RepositoryRegistry(new CatalogName("git"), config);
        RepositorySpec created = registry.createSchema("sandbox", Map.of(
                GitSchemaProperties.DEFAULT_BRANCH, "trunk",
                GitSchemaProperties.FETCH_INTERVAL, "1500ms",
                GitSchemaProperties.PROTECTED_BRANCHES, List.of("trunk")));
        assertThat(created.managed()).isTrue();
        assertThat(created.writable()).isTrue();
        assertThat(created.mode()).isEqualTo(RepositoryMode.LOCAL_DIRECT);
        assertThat(created.protectedBranches()).containsExactly("trunk");
        assertThat(created.fetchInterval()).isEqualTo(new Duration(1500, MILLISECONDS));
        assertThat(created.registrationId()).startsWith("dyn:");
        assertThat(registry.isDynamicSchema("sandbox")).isTrue();
        assertThat(registry.hasSchema("sandbox")).isTrue();

        Path managedDir = Path.of(created.url());
        assertThat(Files.isDirectory(managedDir)).isTrue();
        assertThat(Files.readString(managedDir.resolve("HEAD"))).isEqualTo("ref: refs/heads/trunk\n");

        // verify exact persistence (including fractional fetchIntervalMillis) across restart
        RepositoryRegistry reloaded = new RepositoryRegistry(new CatalogName("git"), config);
        assertThat(reloaded.hasSchema("sandbox")).isTrue();
        assertThat(reloaded.getSpec("sandbox")).isEqualTo(created);
        assertThat(reloaded.getSpec("sandbox").fetchInterval().toMillis()).isEqualTo(1500L);
        assertThat(reloaded.getSchemaProperties("sandbox"))
                .containsEntry(GitSchemaProperties.WRITABLE, true)
                .containsEntry(GitSchemaProperties.CLONE_MODE, "local_direct")
                .containsEntry(GitSchemaProperties.DEFAULT_BRANCH, "trunk")
                .doesNotContainKey(GitSchemaProperties.URL);

        // duplicate create fails with ALREADY_EXISTS
        assertThatThrownBy(() -> reloaded.createSchema("sandbox", Map.of()))
                .isInstanceOf(TrinoException.class)
                .extracting(e -> ((TrinoException) e).getErrorCode())
                .isEqualTo(ALREADY_EXISTS.toErrorCode());

        // drop without cascade fails
        assertThatThrownBy(() -> reloaded.dropSchemaUnderManagerLock("sandbox", false, _ -> false))
                .isInstanceOf(TrinoException.class)
                .extracting(e -> ((TrinoException) e).getErrorCode())
                .isEqualTo(SCHEMA_NOT_EMPTY.toErrorCode());

        // drop with pending writes fails
        assertThatThrownBy(() -> reloaded.dropSchemaUnderManagerLock("sandbox", true, _ -> true))
                .isInstanceOf(TrinoException.class)
                .extracting(e -> ((TrinoException) e).getErrorCode())
                .isEqualTo(GIT_CONFLICT.toErrorCode());

        // active reader lease keeps repository open across drop and defers physical deletion until lease closes
        GitRepositoryManager manager = new GitRepositoryManager(config, reloaded, GitTracing.noop());
        try {
            try (GitRepositoryManager.RepositoryLease lease = manager.openRepositoryLease("sandbox", Snapshot.latest(0), Optional.empty())) {
                manager.dropDynamicSchema("sandbox", true);
                assertThat(reloaded.hasSchema("sandbox")).isFalse();
                // managed directory stays intact while active reader holds its lease
                assertThat(Files.isDirectory(managedDir)).isTrue();
                assertThat(lease.repository().exactRef("HEAD")).isNotNull();

                // recreating the same schema name immediately succeeds with a distinct registration & directory
                RepositorySpec recreated = reloaded.createSchema("sandbox", Map.of());
                assertThat(recreated.registrationId()).isNotEqualTo(created.registrationId());
                assertThat(Path.of(recreated.url())).isNotEqualTo(managedDir);

                // dropping another schema while lease on the first dropped schema is still open MUST NOT sweep the active directory
                RepositorySpec other = reloaded.createSchema("other_managed", Map.of());
                Path otherDir = Path.of(other.url());
                manager.dropDynamicSchema("other_managed", true);
                assertThat(Files.exists(otherDir)).isFalse();
                assertThat(Files.isDirectory(managedDir)).isTrue();
                assertThat(lease.repository().exactRef("HEAD")).isNotNull();
            }
            // once the last lease closes, the old managed directory is deleted
            assertThat(Files.exists(managedDir)).isFalse();
            manager.dropDynamicSchema("sandbox", true);
        }
        finally {
            manager.close();
        }

        // unrecorded directories in managed/ are NOT deleted on startup (protects live concurrent creations on shared storage)
        Path unrecordedDir = managedDir.getParent().resolve("unrecorded-live.git");
        Files.createDirectories(unrecordedDir);
        Files.writeString(unrecordedDir.resolve("HEAD"), "ref: refs/heads/main\n");
        RepositoryRegistry afterRestart = new RepositoryRegistry(new CatalogName("git"), config);
        assertThat(afterRestart.hasSchema("sandbox")).isFalse();
        assertThat(Files.isDirectory(unrecordedDir)).isTrue();
    }

    @Test
    public void testDropDefersDeletionWithoutCachedHandleAndAcrossProcessSharedReadLock(@TempDir Path tempDir)
            throws Exception
    {
        Path sharedCache = tempDir.resolve("shared-cache");
        GitConfig config = new GitConfig()
                .setAllowWrites(true)
                .setSharedManagedStorage(true)
                .setCacheDirectory(sharedCache.toFile());

        RepositoryRegistry coordinatorRegistry = new RepositoryRegistry(new CatalogName("git"), config);
        RepositoryRegistry workerRegistry = new RepositoryRegistry(new CatalogName("git"), config);
        GitRepositoryManager coordinatorManager = new GitRepositoryManager(config, coordinatorRegistry, GitTracing.noop());
        GitRepositoryManager workerManager = new GitRepositoryManager(config, workerRegistry, GitTracing.noop());
        try {
            // 1. Worker holds a lease while coordinator has NO cached handle in openRepositories
            RepositorySpec created = coordinatorRegistry.createSchema("uncached_drop", Map.of());
            Path managedDir = Path.of(created.url());
            RepositorySpec workerSpec = workerRegistry.resolveWorkerSpec(created.toDynamicSplitSpec());
            try (GitRepositoryManager.RepositoryLease lease = workerManager.openRepositoryLease(
                    workerSpec,
                    Snapshot.latest(0),
                    Optional.empty())) {
                coordinatorManager.dropDynamicSchema("uncached_drop", true);
                assertThat(coordinatorRegistry.hasSchema("uncached_drop")).isFalse();
                // directory survives DROP because lease is tracked independently of coordinator's cache
                assertThat(Files.isDirectory(managedDir)).isTrue();
                assertThat(lease.repository().exactRef("HEAD")).isNotNull();
            }
            assertThat(Files.exists(managedDir)).isFalse();

            // 2. Cross-process shared OS .readlock defers deletion across DROP and is swept on startup after unlock
            RepositorySpec crossProcess = coordinatorRegistry.createSchema("remote_locked", Map.of());
            Path crossProcessDir = Path.of(crossProcess.url());
            Path readLockFile = RepositoryRegistry.managedReadLockFile(crossProcessDir);
            String javaBin = ProcessHandle.current().info().command()
                    .orElse(Path.of(System.getProperty("java.home"), "bin", "java").toString());
            Process holder = new ProcessBuilder(
                    javaBin,
                    "-cp",
                    System.getProperty("java.class.path"),
                    SharedReadLockHolder.class.getName(),
                    readLockFile.toString())
                    .redirectErrorStream(true)
                    .start();
            try {
                try (BufferedReader reader = new BufferedReader(new InputStreamReader(holder.getInputStream(), UTF_8))) {
                    assertThat(reader.readLine()).isEqualTo("LOCKED");
                    coordinatorManager.dropDynamicSchema("remote_locked", true);
                    assertThat(coordinatorRegistry.hasSchema("remote_locked")).isFalse();
                    // remote process holds shared lock so directory remains intact and recorded in pendingManagedDeletes
                    assertThat(Files.isDirectory(crossProcessDir)).isTrue();

                    // release remote shared lock by closing stdin
                    holder.getOutputStream().close();
                    assertThat(holder.waitFor(10, TimeUnit.SECONDS)).isTrue();
                    assertThat(holder.exitValue()).isZero();
                }
            }
            finally {
                holder.destroyForcibly();
            }

            // startup sweeps explicitly recorded pendingManagedDeletes under the registry file lock
            RepositoryRegistry restarted = new RepositoryRegistry(new CatalogName("git"), config);
            assertThat(restarted.hasSchema("remote_locked")).isFalse();
            assertThat(Files.exists(crossProcessDir)).isFalse();
        }
        finally {
            workerManager.close();
            coordinatorManager.close();
        }
    }

    public static final class SharedReadLockHolder
    {
        private SharedReadLockHolder() {}

        public static void main(String[] args)
                throws Exception
        {
            Path lockFile = Path.of(args[0]);
            Files.createDirectories(lockFile.getParent());
            try (FileChannel channel = FileChannel.open(lockFile, CREATE, READ, WRITE);
                    FileLock _ = channel.lock(0L, Long.MAX_VALUE, true)) {
                System.out.println("LOCKED");
                System.out.flush();
                while (System.in.read() != -1) {
                    // wait until parent closes stdin
                }
            }
        }
    }

    @Test
    public void testCatalogDefaultRegistriesAreIsolated(@TempDir Path tempDir)
    {
        Path sharedCache = tempDir.resolve("shared-cache");
        GitConfig catalogAConfig = new GitConfig()
                .setAllowWrites(true)
                .setCacheDirectory(sharedCache.toFile());
        GitConfig catalogBConfig = new GitConfig()
                .setAllowWrites(false)
                .setUrl(URI.create("https://example.com/b.git"))
                .setCacheDirectory(sharedCache.toFile());

        RepositoryRegistry registryA = new RepositoryRegistry(new CatalogName("git_a"), catalogAConfig);
        RepositoryRegistry registryB = new RepositoryRegistry(new CatalogName("git_b"), catalogBConfig);

        registryA.createSchema("alpha", Map.of());
        assertThat(registryA.hasSchema("alpha")).isTrue();
        assertThat(registryB.hasSchema("alpha")).isFalse();

        // reloading catalog B does not inherit catalog A's dynamic schemas
        RepositoryRegistry reloadedB = new RepositoryRegistry(new CatalogName("git_b"), catalogBConfig);
        assertThat(reloadedB.hasSchema("alpha")).isFalse();
        assertThat(reloadedB.hasSchema("default")).isTrue();
    }

    @Test
    public void testExternalLocalPathManagedOverlapAndStaticProtection(@TempDir Path tempDir)
            throws Exception
    {
        Path staticRepo = tempDir.resolve("static.git");
        Path externalRepo = tempDir.resolve("external.git");
        try (Git _ = Git.init().setBare(true).setDirectory(staticRepo.toFile()).call();
                Git _ = Git.init().setBare(true).setDirectory(externalRepo.toFile()).call()) {
            // initialized
        }

        GitConfig config = new GitConfig()
                .setAllowWrites(true)
                .setAllowedSchemes(Set.of("https", "ssh", "file"))
                .setUrl(staticRepo.toUri())
                .setCacheDirectory(tempDir.resolve("cache").toFile());

        RepositoryRegistry registry = new RepositoryRegistry(new CatalogName("git"), config);
        GitRepositoryManager manager = new GitRepositoryManager(config, registry, GitTracing.noop());
        try {
            RepositorySpec managed = registry.createSchema("managed_one", Map.of());
            // external schema cannot reference a path inside the catalog managed directory
            assertThatThrownBy(() -> registry.createSchema("alias_managed", Map.of(
                    GitSchemaProperties.LOCAL_PATH, Path.of(managed.url()).toString())))
                    .isInstanceOf(TrinoException.class)
                    .extracting(e -> ((TrinoException) e).getErrorCode())
                    .isEqualTo(INVALID_ARGUMENTS.toErrorCode());

            RepositorySpec ext = registry.createSchema("external_repo", Map.of(
                    GitSchemaProperties.LOCAL_PATH, externalRepo.toString(),
                    GitSchemaProperties.WRITABLE, true));
            assertThat(ext.managed()).isFalse();
            assertThat(ext.mode()).isEqualTo(RepositoryMode.LOCAL_DIRECT);

            // static schema cannot be dropped
            assertThatThrownBy(() -> manager.dropDynamicSchema("default", true))
                    .isInstanceOf(TrinoException.class)
                    .extracting(e -> ((TrinoException) e).getErrorCode())
                    .isEqualTo(NOT_SUPPORTED.toErrorCode());

            // dropping external repo does not delete user's directory on disk
            manager.dropDynamicSchema("external_repo", true);
            assertThat(Files.isDirectory(externalRepo)).isTrue();
            manager.dropDynamicSchema("managed_one", true);
        }
        finally {
            manager.close();
        }
    }

    @Test
    public void testSecurityValidationsCredentialPrefixesAndWorkerIsolation(@TempDir Path tempDir)
            throws Exception
    {
        Path reposFile = tempDir.resolve("repos.json");
        Files.writeString(reposFile,
                """
                {
                  "credentials": {
                    "corp": {
                      "username": "bot",
                      "password": "secret-token",
                      "allowedUrlPrefixes": ["https://corp.example/org/"]
                    },
                    "unscoped": {
                      "username": "bot2",
                      "password": "secret-token-2"
                    }
                  },
                  "repositories": {}
                }
                """);

        GitConfig readOnlyConfig = new GitConfig()
                .setAllowWrites(false)
                .setUrl(URI.create("https://example.com/static.git"))
                .setCacheDirectory(tempDir.resolve("cache-ro").toFile());
        RepositoryRegistry roRegistry = new RepositoryRegistry(new CatalogName("git"), readOnlyConfig);
        assertThatThrownBy(() -> roRegistry.createSchema("dyn", Map.of()))
                .isInstanceOf(TrinoException.class)
                .extracting(e -> ((TrinoException) e).getErrorCode())
                .isEqualTo(GIT_WRITE_DISABLED.toErrorCode());

        GitConfig config = new GitConfig()
                .setAllowWrites(true)
                .setAllowedSchemes(Set.of("https"))
                .setUsername("catalog-user")
                .setPassword("catalog-secret")
                .setRepositoriesFile(reposFile.toFile())
                .setCacheDirectory(tempDir.resolve("cache").toFile());
        RepositoryRegistry registry = new RepositoryRegistry(new CatalogName("git"), config);

        // omitting credential_profile defaults dynamic registrations to anonymous (never inherits catalog credentials)
        RepositorySpec anonymous = registry.createSchema("public_repo", Map.of(
                GitSchemaProperties.URL, "https://public.example/repo.git"));
        assertThat(anonymous.credentialProfileName()).contains("none");
        assertThat(anonymous.credentials()).isEqualTo(RepositoryCredentials.EMPTY);

        // embedded credentials, query strings, and fragments in dynamic URLs are rejected
        assertThatThrownBy(() -> registry.createSchema("bad_creds", Map.of(
                GitSchemaProperties.URL, "https://user:pass@example.com/repo.git")))
                .isInstanceOf(TrinoException.class)
                .extracting(e -> ((TrinoException) e).getErrorCode())
                .isEqualTo(INVALID_ARGUMENTS.toErrorCode());
        assertThatThrownBy(() -> registry.createSchema("bad_query", Map.of(
                GitSchemaProperties.URL, "https://example.com/repo.git?private_key=abc")))
                .isInstanceOf(TrinoException.class)
                .extracting(e -> ((TrinoException) e).getErrorCode())
                .isEqualTo(INVALID_ARGUMENTS.toErrorCode());
        assertThatThrownBy(() -> registry.createSchema("bad_fragment", Map.of(
                GitSchemaProperties.URL, "https://example.com/repo.git#secret")))
                .isInstanceOf(TrinoException.class)
                .extracting(e -> ((TrinoException) e).getErrorCode())
                .isEqualTo(INVALID_ARGUMENTS.toErrorCode());

        // file:// URL rejected when file scheme not allowed
        assertThatThrownBy(() -> registry.createSchema("bad_scheme", Map.of(
                GitSchemaProperties.URL, "file:///tmp/repo.git")))
                .isInstanceOf(TrinoException.class)
                .extracting(e -> ((TrinoException) e).getErrorCode())
                .isEqualTo(INVALID_ARGUMENTS.toErrorCode());

        // unknown credential profile rejected
        assertThatThrownBy(() -> registry.createSchema("bad_profile", Map.of(
                GitSchemaProperties.URL, "https://corp.example/org/repo.git",
                GitSchemaProperties.CREDENTIAL_PROFILE, "nonexistent")))
                .isInstanceOf(TrinoException.class)
                .extracting(e -> ((TrinoException) e).getErrorCode())
                .isEqualTo(INVALID_ARGUMENTS.toErrorCode());

        // named profile without allowedUrlPrefixes rejected for dynamic registrations
        assertThatThrownBy(() -> registry.createSchema("unscoped_profile", Map.of(
                GitSchemaProperties.URL, "https://corp.example/org/repo.git",
                GitSchemaProperties.CREDENTIAL_PROFILE, "unscoped")))
                .isInstanceOf(TrinoException.class)
                .extracting(e -> ((TrinoException) e).getErrorCode())
                .isEqualTo(INVALID_ARGUMENTS.toErrorCode());

        // named profile used against unauthorized URL prefix rejected
        assertThatThrownBy(() -> registry.createSchema("wrong_host", Map.of(
                GitSchemaProperties.URL, "https://evil.example/org/repo.git",
                GitSchemaProperties.CREDENTIAL_PROFILE, "corp")))
                .isInstanceOf(TrinoException.class)
                .extracting(e -> ((TrinoException) e).getErrorCode())
                .isEqualTo(INVALID_ARGUMENTS.toErrorCode());

        // null array element in schema property decoder fails with clear error
        List<Object> listWithNull = new ArrayList<>();
        listWithNull.add("main");
        listWithNull.add(null);
        var protectedBranchesProp = GitSchemaProperties.getSchemaProperties().stream()
                .filter(prop -> GitSchemaProperties.PROTECTED_BRANCHES.equals(prop.getName()))
                .findFirst()
                .orElseThrow();
        assertThatThrownBy(() -> protectedBranchesProp.decode(listWithNull))
                .isInstanceOf(TrinoException.class)
                .hasMessageContaining("must not contain null");

        // authorized named credential profile resolved on coordinator and via worker split spec
        RepositorySpec withProfile = registry.createSchema("corp_repo", Map.of(
                GitSchemaProperties.URL, "https://corp.example/org/service.git",
                GitSchemaProperties.CREDENTIAL_PROFILE, "corp"));
        assertThat(withProfile.credentialProfileName()).contains("corp");
        assertThat(withProfile.credentials().username()).contains("bot");
        assertThat(withProfile.credentials().password()).contains("secret-token");

        DynamicRepositorySpec splitSpec = withProfile.toDynamicSplitSpec();
        assertThat(splitSpec.credentialProfileName()).contains("corp");
        assertThat(splitSpec.registrationId()).isEqualTo(withProfile.registrationId());

        // worker registry enforces allowedUrlPrefixes and keys cache by registrationId (no collision on schema name)
        GitConfig workerConfig = new GitConfig()
                .setAllowWrites(false)
                .setAllowedSchemes(Set.of("https"))
                .setUrl(URI.create("https://example.com/static.git"))
                .setRepositoriesFile(reposFile.toFile())
                .setCacheDirectory(tempDir.resolve("worker-cache").toFile());
        RepositoryRegistry workerRegistry = new RepositoryRegistry(new CatalogName("git"), workerConfig);
        RepositorySpec resolved = workerRegistry.resolveWorkerSpec(splitSpec);
        assertThat(resolved.credentials().username()).contains("bot");
        assertThat(resolved.credentials().password()).contains("secret-token");
        assertThat(resolved.writable()).isFalse();
        assertThat(workerRegistry.findSpecByRegistration(splitSpec.registrationId())).contains(resolved);

        // unauthorized split URL is rejected on the worker too
        DynamicRepositorySpec rogueSplit = DynamicRepositorySpec.builder("corp_repo", "https://attacker.example/repo.git", RepositoryMode.REMOTE_CLONE)
                .setRegistrationId("dyn:rogue")
                .setCredentialProfileName(Optional.of("corp"))
                .build();
        assertThatThrownBy(() -> workerRegistry.resolveWorkerSpec(rogueSplit))
                .isInstanceOf(TrinoException.class)
                .extracting(e -> ((TrinoException) e).getErrorCode())
                .isEqualTo(INVALID_ARGUMENTS.toErrorCode());

        // conflicting definitions reusing the same registrationId are rejected across all split fields
        List<DynamicRepositorySpec> conflictingSplits = List.of(
                DynamicRepositorySpec.builder("corp_repo", "https://corp.example/org/other.git", RepositoryMode.REMOTE_CLONE)
                        .setRegistrationId(splitSpec.registrationId())
                        .setCredentialProfileName(Optional.of("corp"))
                        .build(),
                DynamicRepositorySpec.builder("corp_repo", "https://corp.example/org/service.git", RepositoryMode.REMOTE_CLONE)
                        .setRegistrationId(splitSpec.registrationId())
                        .setCredentialProfileName(Optional.of("none"))
                        .build(),
                DynamicRepositorySpec.builder("corp_repo", "https://corp.example/org/service.git", RepositoryMode.REMOTE_CLONE)
                        .setRegistrationId(splitSpec.registrationId())
                        .setCredentialProfileName(Optional.of("corp"))
                        .setFetchRefspecs(List.of("+refs/heads/main:refs/heads/main"))
                        .build(),
                DynamicRepositorySpec.builder("corp_repo", "https://corp.example/org/service.git", RepositoryMode.REMOTE_CLONE)
                        .setRegistrationId(splitSpec.registrationId())
                        .setCredentialProfileName(Optional.of("corp"))
                        .setFetchIntervalMillis(splitSpec.fetchIntervalMillis() + 1000L)
                        .build(),
                DynamicRepositorySpec.builder("corp_repo", "https://corp.example/org/service.git", RepositoryMode.REMOTE_CLONE)
                        .setRegistrationId(splitSpec.registrationId())
                        .setCredentialProfileName(Optional.of("corp"))
                        .setCloneDepth(OptionalInt.of(1))
                        .build(),
                DynamicRepositorySpec.builder("corp_repo", "https://corp.example/org/service.git", RepositoryMode.REMOTE_CLONE)
                        .setRegistrationId(splitSpec.registrationId())
                        .setCredentialProfileName(Optional.of("corp"))
                        .setFilter(Optional.of("blob:none"))
                        .build());
        for (DynamicRepositorySpec conflictingSplit : conflictingSplits) {
            assertThatThrownBy(() -> workerRegistry.resolveWorkerSpec(conflictingSplit))
                    .isInstanceOf(TrinoException.class)
                    .extracting(e -> ((TrinoException) e).getErrorCode())
                    .isEqualTo(GIT_CONFLICT.toErrorCode());
            // coordinator's own dynamic registry match must also reject mismatched split specs
            assertThatThrownBy(() -> registry.resolveWorkerSpec(conflictingSplit))
                    .isInstanceOf(TrinoException.class)
                    .extracting(e -> ((TrinoException) e).getErrorCode())
                    .isEqualTo(GIT_CONFLICT.toErrorCode());
        }
    }

    @Test
    public void testConcurrentDropReadWriteHasNoDeadlockOrLostPendingWrites(@TempDir Path tempDir)
            throws Exception
    {
        Path remote = tempDir.resolve("remote.git");
        Path workDir = tempDir.resolve("work");
        try (Git _ = Git.init().setBare(true).setInitialBranch("main").setDirectory(remote.toFile()).call();
                Git work = Git.init().setInitialBranch("main").setDirectory(workDir.toFile()).call()) {
            Files.writeString(workDir.resolve("README.md"), "base\n");
            work.add().addFilepattern("README.md").call();
            work.commit().setAuthor("Init", "init@example.com").setCommitter("Init", "init@example.com").setMessage("Init").call();
            work.push().setRemote(remote.toUri().toString()).setRefSpecs(new RefSpec("refs/heads/main:refs/heads/main")).call();
        }

        GitConfig config = new GitConfig()
                .setAllowWrites(true)
                .setWritable(true)
                .setAllowProtectedBranchWrites(true)
                .setAllowedSchemes(Set.of("file"))
                .setCacheDirectory(tempDir.resolve("cache").toFile());
        RepositoryRegistry registry = new RepositoryRegistry(new CatalogName("git"), config);
        GitRepositoryManager manager = new GitRepositoryManager(config, registry, GitTracing.noop());
        GitWriter writer = new GitWriter(manager, new RefreshGenerations(registry), new GitWriteGuard(config));
        ConnectorSession session = TestingConnectorSession.builder()
                .setPropertyMetadata(new GitSessionProperties().getSessionProperties())
                .build();

        try (ExecutorService executor = Executors.newFixedThreadPool(3)) {
            for (int i = 0; i < 6; i++) {
                String schema = "race_" + i;
                registry.createSchema(schema, Map.of(
                        GitSchemaProperties.URL, remote.toUri().toString(),
                        GitSchemaProperties.CLONE_MODE, "remote_clone",
                        GitSchemaProperties.WRITABLE, true));

                CountDownLatch start = new CountDownLatch(1);
                Callable<Boolean> writerTask = () -> {
                    start.await();
                    try {
                        writer.commitFiles(CommitRequest.builder(schema, session)
                                .setBranch("main")
                                .setMessage("Staged write " + schema)
                                .setPush(false)
                                .setChanges(List.of(FileChange.upsert("f.txt", FileMode.REGULAR_FILE, ("v" + schema).getBytes(UTF_8))))
                                .build());
                        return true;
                    }
                    catch (RuntimeException _) {
                        return false;
                    }
                };
                Callable<Void> readerTask = () -> {
                    start.await();
                    try (GitRepositoryManager.RepositoryLease lease = manager.openRepositoryLease(schema, Snapshot.latest(0), Optional.empty())) {
                        lease.repository().getRefDatabase().getRefs();
                    }
                    catch (RuntimeException _) {
                        // drop may win first
                    }
                    return null;
                };
                Callable<Boolean> dropperTask = () -> {
                    start.await();
                    try {
                        manager.dropDynamicSchema(schema, true);
                        return true;
                    }
                    catch (TrinoException _) {
                        return false;
                    }
                };

                Future<Boolean> writeFuture = executor.submit(writerTask);
                Future<Void> readFuture = executor.submit(readerTask);
                Future<Boolean> dropFuture = executor.submit(dropperTask);
                start.countDown();

                boolean wrote = writeFuture.get(15, TimeUnit.SECONDS);
                readFuture.get(15, TimeUnit.SECONDS);
                boolean dropped = dropFuture.get(15, TimeUnit.SECONDS);

                // if the staged write succeeded, drop MUST NOT have dropped the schema
                if (wrote) {
                    assertThat(dropped).isFalse();
                    assertThat(registry.hasSchema(schema)).isTrue();
                    writer.pushPendingRefs(schema, session, Optional.empty(), false);
                    manager.dropDynamicSchema(schema, true);
                }
                else {
                    assertThat(dropped).isTrue();
                    assertThat(registry.hasSchema(schema)).isFalse();
                }
            }
        }
        finally {
            manager.close();
        }
    }
}
