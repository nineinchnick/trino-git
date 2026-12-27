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

import com.google.common.collect.ImmutableMap;
import io.airlift.units.DataSize;
import io.airlift.units.Duration;
import jakarta.validation.constraints.AssertTrue;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static io.airlift.configuration.testing.ConfigAssertions.assertDeprecatedEquivalence;
import static io.airlift.configuration.testing.ConfigAssertions.assertFullMapping;
import static io.airlift.configuration.testing.ConfigAssertions.assertRecordedDefaults;
import static io.airlift.configuration.testing.ConfigAssertions.recordDefaults;
import static io.airlift.testing.ValidationAssertions.assertFailsValidation;
import static io.airlift.testing.ValidationAssertions.assertValidates;
import static io.airlift.units.DataSize.Unit.KILOBYTE;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static java.util.concurrent.TimeUnit.MINUTES;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.entry;

public class TestGitConfig
{
    @Test
    public void testDefaults()
    {
        assertRecordedDefaults(recordDefaults(GitConfig.class)
                .setUrl(null)
                .setRepositories(List.of())
                .setRepositoriesFile(null)
                .setRegistryFile(null)
                .setSharedManagedStorage(false)
                .setBranchAccessControlFile(null)
                .setSigningFormat(GitSigningService.SigningFormat.NONE)
                .setSigningKeyPath(null)
                .setSigningKeyPassphrase(null)
                .setSignCommits(false)
                .setSignTags(false)
                .setAllowedSignersFile(null)
                .setRevokedSignersFile(null)
                .setAllowedSchemes(Set.of("https", "ssh"))
                .setUsername(null)
                .setPassword(null)
                .setSshPrivateKeyPath(null)
                .setSshPrivateKey(null)
                .setSshPassphrase(null)
                .setSshKnownHostsPath(null)
                .setSshStrictHostKeyChecking(true)
                .setHttpSslVerify(true)
                .setHttpSslTruststorePath(null)
                .setHttpSslTruststorePassword(null)
                .setHttpProxyHost(null)
                .setHttpProxyPort(null)
                .setHttpProxyUsername(null)
                .setHttpProxyPassword(null)
                .setCloneMode(RepositoryMode.REMOTE_CLONE)
                .setCloneDepth(null)
                .setFilter(null)
                .setFetchRefspecs(RepositorySpec.DEFAULT_FETCH_REFSPECS)
                .setAllowWrites(false)
                .setWritable(false)
                .setProtectedBranches(RepositorySpec.DEFAULT_PROTECTED_BRANCHES)
                .setAllowProtectedBranchWrites(false)
                .setAllowForcePush(false)
                .setAuthorEmailTemplate("${user}@trino.local")
                .setAllowAutoCommitMessage(false)
                .setIncludeQueryIdTrailer(true)
                .setMaxWritePayloadBytes(DataSize.of(64, MEGABYTE))
                .setCacheDirectory(Path.of(System.getProperty("java.io.tmpdir"), "trino-git").toFile())
                .setFetchInterval(new Duration(1, MINUTES))
                .setTimeout(new Duration(5, MINUTES))
                .setCommitsPerSplit(1000)
                .setSplitAffinity(true)
                .setPackCacheSize(DataSize.of(64, MEGABYTE))
                .setDeltaBaseCacheSize(DataSize.of(10, MEGABYTE))
                .setPackWindowSize(DataSize.of(64, KILOBYTE))
                .setMaxBlobSize(DataSize.of(10, MEGABYTE))
                .setMaxPatchBytes(DataSize.of(1, MEGABYTE)));
    }

    @Test
    public void testExplicitPropertyMappings(@TempDir Path tempDir)
            throws Exception
    {
        Path reposFile = tempDir.resolve("git-repos.json");
        Files.writeString(reposFile, "{\"repositories\": {}}");
        Path branchAclFile = tempDir.resolve("branch-acl.json");
        Files.writeString(branchAclFile, "{\"rules\": []}");
        Path allowedSignersFile = tempDir.resolve("allowed_signers");
        Files.writeString(allowedSignersFile, "");
        Path revokedSignersFile = tempDir.resolve("revoked_signers");
        Files.writeString(revokedSignersFile, "");

        ImmutableMap.Builder<String, String> common = ImmutableMap.<String, String>builder()
                .put("git.url", "https://example.com/repo.git")
                .put("git.repositories", "trino=https://github.com/trinodb/trino.git, airlift=https://github.com/airlift/airlift.git?a=b")
                .put("git.repositories-file", reposFile.toString())
                .put("git.registry-file", tempDir.resolve("registry.json").toString())
                .put("git.shared-managed-storage", "true")
                .put("git.branch-access-control-file", branchAclFile.toString())
                .put("git.signing-format", "ssh")
                .put("git.signing-key-path", "/etc/trino/signing_ed25519")
                .put("git.signing-key-passphrase", "signing-pass")
                .put("git.sign-commits", "true")
                .put("git.sign-tags", "true")
                .put("git.allowed-signers-file", allowedSignersFile.toString())
                .put("git.revoked-signers-file", revokedSignersFile.toString())
                .put("git.allowed-schemes", "https,file")
                .put("git.username", "user")
                .put("git.password", "secret")
                .put("git.ssh.passphrase", "key-passphrase")
                .put("git.ssh.known-hosts-path", "/etc/trino/known_hosts")
                .put("git.ssh.strict-host-key-checking", "false")
                .put("git.http.ssl-verify", "false")
                .put("git.http.ssl-truststore-path", "/etc/trino/truststore.p12")
                .put("git.http.ssl-truststore-password", "changeit")
                .put("git.http.proxy-host", "proxy.internal")
                .put("git.http.proxy-port", "8443")
                .put("git.http.proxy-username", "proxy-user")
                .put("git.http.proxy-password", "proxy-secret")
                .put("git.clone-mode", "partial_clone")
                .put("git.clone-depth", "25")
                .put("git.filter", "blob:none")
                .put("git.fetch-refspecs", "+refs/heads/*:refs/heads/*, +refs/notes/*:refs/notes/*")
                .put("git.allow-writes", "true")
                .put("git.writable", "true")
                .put("git.protected-branches", "refs/heads/main, refs/heads/release/*")
                .put("git.allow-protected-branch-writes", "true")
                .put("git.allow-force-push", "true")
                .put("git.author-email-template", "${user}@example.org")
                .put("git.allow-auto-commit-message", "true")
                .put("git.include-query-id-trailer", "false")
                .put("git.max-write-payload-bytes", "32MB")
                .put("git.cache-directory", "/var/cache/trino-git")
                .put("git.fetch-interval", "10m")
                .put("git.timeout", "30s")
                .put("git.commits-per-split", "50")
                .put("git.split-affinity", "false")
                .put("git.pack-cache-size", "256MB")
                .put("git.delta-base-cache-size", "128MB")
                .put("git.pack-window-size", "16kB")
                .put("git.max-blob-size", "20MB")
                .put("git.max-patch-bytes", "512kB");

        Map<String, String> withKeyPath = ImmutableMap.<String, String>builder()
                .putAll(common.buildOrThrow())
                .put("git.ssh.private-key-path", "/etc/trino/id_ed25519")
                .buildOrThrow();

        GitConfig expectedWithKeyPath = expectedCommonConfig(reposFile, tempDir.resolve("registry.json"), branchAclFile, allowedSignersFile, revokedSignersFile)
                .setSshPrivateKeyPath(Path.of("/etc/trino/id_ed25519").toFile());
        assertFullMapping(withKeyPath, expectedWithKeyPath, Set.of("git.ssh.private-key"));

        Map<String, String> withInlineKey = ImmutableMap.<String, String>builder()
                .putAll(common.buildOrThrow())
                .put("git.ssh.private-key", "inline-key-material")
                .buildOrThrow();

        GitConfig expectedWithInlineKey = expectedCommonConfig(reposFile, tempDir.resolve("registry.json"), branchAclFile, allowedSignersFile, revokedSignersFile)
                .setSshPrivateKey("inline-key-material");
        assertFullMapping(withInlineKey, expectedWithInlineKey, Set.of("git.ssh.private-key-path"));
    }

    @Test
    public void testLegacyPropertyMappings()
    {
        assertDeprecatedEquivalence(
                GitConfig.class,
                Map.of("git.url", "https://example.com/repo.git"),
                Map.of("metadata-uri", "https://example.com/repo.git"));
    }

    @Test
    public void testCredentialsInUrl()
    {
        assertFailsValidation(
                new GitConfig().setUrl(URI.create("https://user:secret@example.com/repo.git")),
                "urlWithoutCredentials",
                "git.url and git.repositories must not contain credentials, use git.username and git.password instead",
                AssertTrue.class);
        assertFailsValidation(
                new GitConfig().setUrl(URI.create("https://token@example.com/repo.git")),
                "urlWithoutCredentials",
                "git.url and git.repositories must not contain credentials, use git.username and git.password instead",
                AssertTrue.class);
        // registry-based authority with null host must be rejected instead of bypassing userinfo checks
        assertFailsValidation(
                new GitConfig().setUrl(URI.create("https://user:secret@bad_host/repo.git")),
                "urlWithoutCredentials",
                "git.url and git.repositories must not contain credentials, use git.username and git.password instead",
                AssertTrue.class);
        assertThat(GitConfig.sanitizeUrl(URI.create("https://user:secret@bad_host/repo.git?token=abc")))
                .doesNotContain("secret")
                .doesNotContain("token=abc");
        assertValidates(new GitConfig().setUrl(URI.create("ssh://git@example.com/repo.git")));
        assertValidates(new GitConfig().setUrl(URI.create("https://example.com/repo.git")));
        assertFailsValidation(
                new GitConfig().setUrl(URI.create("https://example.com/repo.git?access_token=secret")),
                "urlWithoutCredentials",
                "git.url and git.repositories must not contain credentials, use git.username and git.password instead",
                AssertTrue.class);
        assertFailsValidation(
                new GitConfig().setUrl(URI.create("ssh:user:secret@example.com/repo.git")),
                "urlWithoutCredentials",
                "git.url and git.repositories must not contain credentials, use git.username and git.password instead",
                AssertTrue.class);
        assertFailsValidation(
                new GitConfig().setUrl(URI.create("file:///tmp/repo")),
                "allowedUrlSchemes",
                "git.url and git.repositories must use a scheme listed in git.allowed-schemes",
                AssertTrue.class);
        assertFailsValidation(
                new GitConfig().setUrl(URI.create("file://remote-host/tmp/repo")).setAllowedSchemes(Set.of("file")),
                "urlWithoutCredentials",
                "git.url and git.repositories must not contain credentials, use git.username and git.password instead",
                AssertTrue.class);
        assertFailsValidation(
                new GitConfig().setUrl(URI.create("file://localhost/tmp/repo")).setAllowedSchemes(Set.of("file")),
                "urlWithoutCredentials",
                "git.url and git.repositories must not contain credentials, use git.username and git.password instead",
                AssertTrue.class);
        assertValidates(new GitConfig()
                .setUrl(URI.create("file:///tmp/repo"))
                .setAllowedSchemes(Set.of("file")));
        assertFailsValidation(
                new GitConfig().setUrl(URI.create("https://example.com/repo.git")).setPassword("secret"),
                "usernameSetWithPassword",
                "git.username must be set when git.password is set",
                AssertTrue.class);
        assertFailsValidation(
                new GitConfig()
                        .setUrl(URI.create("http://example.com/repo.git"))
                        .setAllowedSchemes(Set.of("http"))
                        .setUsername("user")
                        .setPassword("secret"),
                "passwordNotUsedWithPlaintextHttp",
                "git.password must not be used with plaintext http URLs",
                AssertTrue.class);
        assertValidates(new GitConfig()
                .setUrl(URI.create("http://localhost:8080/repo.git"))
                .setAllowedSchemes(Set.of("http"))
                .setUsername("user")
                .setPassword("secret"));
    }

    @Test
    public void testRepositories()
    {
        assertThat(new GitConfig()
                .setUrl(URI.create("https://example.com/repo.git"))
                .setRepositories(List.of("trino=https://github.com/trinodb/trino.git", "airlift=https://github.com/airlift/airlift.git?a=b"))
                .getAllRepositories())
                .containsExactly(
                        entry("default", URI.create("https://example.com/repo.git")),
                        entry("trino", URI.create("https://github.com/trinodb/trino.git")),
                        entry("airlift", URI.create("https://github.com/airlift/airlift.git?a=b")));
        assertThatThrownBy(() -> new GitConfig().setRepositories(List.of("https://github.com/trinodb/trino.git")))
                .hasMessage("Invalid repository, expected schema=url: https://github.com/trinodb/trino.git");
        assertThatThrownBy(() -> new GitConfig().setRepositories(List.of("https://user:secret@github.com/trinodb/trino.git")))
                .hasMessageNotContaining("secret");
        assertThatThrownBy(() -> new GitConfig().setRepositories(List.of("Trino=https://github.com/trinodb/trino.git")))
                .hasMessage("Invalid schema name, it can contain only lowercase letters, digits and underscores: Trino");
        assertThatThrownBy(() -> new GitConfig().setRepositories(List.of("information_schema=https://github.com/trinodb/trino.git")))
                .hasMessage("Reserved schema name cannot be used: information_schema");
        assertThatThrownBy(() -> new GitConfig().setRepositories(List.of("system=https://github.com/trinodb/trino.git")))
                .hasMessage("Reserved schema name cannot be used: system");
    }

    @Test
    public void testRepositoryRequired()
    {
        assertFailsValidation(new GitConfig(), "anyRepositoryConfigured", "git.url, git.repositories, or git.repositories-file must configure at least one repository", AssertTrue.class);
        assertValidates(new GitConfig().setRepositories(List.of("trino=https://github.com/trinodb/trino.git")));
        assertFailsValidation(
                new GitConfig().setUrl(URI.create("https://example.com/repo.git")).setRepositories(List.of("default=https://github.com/trinodb/trino.git")),
                "defaultSchemaUnique",
                "git.repositories can't contain the default schema when git.url is set",
                AssertTrue.class);
        assertFailsValidation(
                new GitConfig().setRepositories(List.of("trino=https://user:secret@github.com/trinodb/trino.git")),
                "urlWithoutCredentials",
                "git.url and git.repositories must not contain credentials, use git.username and git.password instead",
                AssertTrue.class);
    }

    @Test
    public void testWindowCacheValidation()
    {
        assertFailsValidation(
                new GitConfig()
                        .setUrl(URI.create("https://example.com/repo.git"))
                        .setPackWindowSize(DataSize.of(12, KILOBYTE)),
                "packWindowSizePowerOfTwo",
                "git.pack-window-size must be a power of 2",
                AssertTrue.class);
        assertFailsValidation(
                new GitConfig()
                        .setUrl(URI.create("https://example.com/repo.git"))
                        .setPackCacheSize(DataSize.of(1, MEGABYTE))
                        .setPackWindowSize(DataSize.of(2, MEGABYTE)),
                "packCacheSizeAtLeastWindowSize",
                "git.pack-cache-size must be at least git.pack-window-size",
                AssertTrue.class);
        assertValidates(new GitConfig()
                .setUrl(URI.create("https://example.com/repo.git"))
                .setPackCacheSize(DataSize.of(16, MEGABYTE))
                .setDeltaBaseCacheSize(DataSize.of(16, MEGABYTE))
                .setPackWindowSize(DataSize.of(16, KILOBYTE)));
    }

    @Test
    public void testRepositoriesFileAndPerRepoValidations(@TempDir Path tempDir)
            throws Exception
    {
        Path configFile = tempDir.resolve("repos.json");
        Files.writeString(configFile,
                """
                {
                  "credentials": {
                    "gh": {
                      "username": "x-access-token",
                      "password": "${ENV:TEST_GIT_TOKEN}"
                    },
                    "corp_ssh": {
                      "sshPrivateKeyPath": "/etc/trino/id_ed25519",
                      "sshKnownHostsPath": "/etc/trino/known_hosts",
                      "sshStrictHostKeyChecking": true
                    },
                    "proxy_a": {
                      "httpProxyHost": "proxy.internal",
                      "httpProxyPort": 8080,
                      "httpProxyUsername": "user",
                      "httpProxyPassword": "password-a"
                    },
                    "proxy_b": {
                      "httpProxyHost": "proxy.internal",
                      "httpProxyPort": 8080,
                      "httpProxyUsername": "user",
                      "httpProxyPassword": "password-b"
                    }
                  },
                  "repositories": {
                    "service_a": {
                      "url": "https://github.com/org/service-a.git",
                      "credentials": "gh",
                      "mode": "partial_clone",
                      "fetchInterval": "30s",
                      "cloneDepth": 10,
                      "filter": "blob:limit=1m",
                      "writable": true,
                      "protectedBranches": ["refs/heads/main"]
                    },
                    "service_b": {
                      "url": "ssh://git@corp.example/repo.git",
                      "credentials": "corp_ssh"
                    },
                    "anon_repo": {
                      "url": "https://github.com/org/public.git",
                      "credentials": "none"
                    },
                    "local_repo": {
                      "url": "file:///tmp/local-repo",
                      "mode": "local_direct"
                    },
                    "via_proxy_a": {
                      "url": "https://github.com/org/shared.git",
                      "credentials": "proxy_a"
                    },
                    "via_proxy_b": {
                      "url": "https://github.com/org/shared.git",
                      "credentials": "proxy_b"
                    }
                  }
                }
                """);

        GitConfig defaults = new GitConfig()
                .setUsername("default-user")
                .setPassword("default-pass")
                .setCloneMode(RepositoryMode.PARTIAL_CLONE)
                .setCloneDepth(5)
                .setFilter("blob:none");
        Map<String, RepositorySpec> specs = RepositoriesConfigFile.load(
                configFile,
                defaults,
                RepositoryCredentials.builder()
                        .setUsername(Optional.of("default-user"))
                        .setPassword(Optional.of("default-pass"))
                        .build(),
                name -> "TEST_GIT_TOKEN".equals(name) ? "env-secret-token" : null);

        assertThat(specs).containsOnlyKeys("service_a", "service_b", "anon_repo", "local_repo", "via_proxy_a", "via_proxy_b");
        RepositorySpec serviceA = specs.get("service_a");
        assertThat(serviceA.mode()).isEqualTo(RepositoryMode.PARTIAL_CLONE);
        assertThat(serviceA.cloneDepth()).hasValue(10);
        assertThat(serviceA.filter()).contains("blob:limit=1048576");
        assertThat(RepositorySpec.normalizeFilterSpec("blob:limit=1m")).isEqualTo("blob:limit=1048576");
        assertThat(RepositorySpec.normalizeFilterSpec("blob:limit=2k")).isEqualTo("blob:limit=2048");
        assertThat(serviceA.writable()).isTrue();
        assertThat(serviceA.protectedBranches()).containsExactly("refs/heads/main");
        assertThat(serviceA.credentials().username()).contains("x-access-token");
        assertThat(serviceA.credentials().password()).contains("env-secret-token");
        assertThat(serviceA.credentials().toString()).doesNotContain("env-secret-token");

        RepositorySpec serviceB = specs.get("service_b");
        assertThat(serviceB.credentials().username()).isEmpty();
        assertThat(serviceB.credentials().sshPrivateKeyPath()).contains(Path.of("/etc/trino/id_ed25519"));

        RepositorySpec anon = specs.get("anon_repo");
        assertThat(anon.credentials()).isEqualTo(RepositoryCredentials.EMPTY);

        // per-repository local_direct does not inherit catalog-level partial clone depth or filter
        RepositorySpec localRepo = specs.get("local_repo");
        assertThat(localRepo.mode()).isEqualTo(RepositoryMode.LOCAL_DIRECT);
        assertThat(localRepo.cloneDepth()).isEmpty();
        assertThat(localRepo.filter()).isEmpty();

        // credential profiles differing only in proxy password get distinct storage keys
        assertThat(specs.get("via_proxy_a").repositoryKey())
                .isNotEqualTo(specs.get("via_proxy_b").repositoryKey());

        // missing env var fails cleanly without leaking literal placeholder
        assertThatThrownBy(() -> RepositoriesConfigFile.load(configFile, defaults, RepositoryCredentials.EMPTY, _ -> null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("TEST_GIT_TOKEN");

        // unknown JSON property (for example a misspelled 'credentials' key) is rejected strictly
        Path unknownPropertyFile = tempDir.resolve("unknown-prop.json");
        Files.writeString(unknownPropertyFile,
                """
                {
                  "repositories": {
                    "repo": {
                      "url": "https://github.com/org/repo.git",
                      "credential": "none"
                    }
                  }
                }
                """);
        assertThatThrownBy(() -> RepositoriesConfigFile.load(unknownPropertyFile, new GitConfig(), RepositoryCredentials.EMPTY))
                .isInstanceOf(IllegalArgumentException.class);

        // duplicate JSON keys are rejected strictly
        Path duplicateKeyFile = tempDir.resolve("duplicate-key.json");
        Files.writeString(duplicateKeyFile,
                """
                {
                  "repositories": {
                    "repo": { "url": "https://github.com/org/first.git" },
                    "repo": { "url": "https://github.com/org/second.git" }
                  }
                }
                """);
        assertThatThrownBy(() -> RepositoriesConfigFile.load(duplicateKeyFile, new GitConfig(), RepositoryCredentials.EMPTY))
                .isInstanceOf(IllegalArgumentException.class);

        // file-based plaintext HTTP password is rejected by Bean Validation
        Path plaintextHttpFile = tempDir.resolve("plaintext-http.json");
        Files.writeString(plaintextHttpFile,
                """
                {
                  "credentials": {
                    "basic": { "username": "alice", "password": "secret" }
                  },
                  "repositories": {
                    "insecure": { "url": "http://example.com/repo.git", "credentials": "basic" }
                  }
                }
                """);
        assertFailsValidation(
                new GitConfig()
                        .setRepositoriesFile(plaintextHttpFile.toFile())
                        .setAllowedSchemes(Set.of("http")),
                "passwordNotUsedWithPlaintextHttp",
                "git.password must not be used with plaintext http URLs",
                AssertTrue.class);

        // single immutable snapshot: replacing the file after first read does not change parsed specs
        Path snapshotFile = tempDir.resolve("snapshot.json");
        Files.writeString(snapshotFile,
                """
                { "repositories": { "first": { "url": "https://github.com/org/first.git" } } }
                """);
        GitConfig snapshotConfig = new GitConfig().setRepositoriesFile(snapshotFile.toFile());
        assertValidates(snapshotConfig);
        Files.writeString(snapshotFile,
                """
                { "repositories": { "replaced": { "url": "https://github.com/org/replaced.git" } } }
                """);
        assertThat(snapshotConfig.getRepositorySpecs()).containsOnlyKeys("first");

        // storage mode and transport validations
        assertValidates(new GitConfig()
                .setUrl(URI.create("https://example.com/repo.git"))
                .setCloneMode(RepositoryMode.PARTIAL_CLONE)
                .setFilter("blob:limit=1m"));
        assertFailsValidation(
                new GitConfig()
                        .setUrl(URI.create("https://example.com/repo.git"))
                        .setCloneMode(RepositoryMode.LOCAL_DIRECT),
                "localDirectConfigValid",
                "local_direct repositories require a file:// URL and cannot specify clone-depth or filter",
                AssertTrue.class);
        assertFailsValidation(
                new GitConfig()
                        .setUrl(URI.create("https://example.com/repo.git"))
                        .setCloneMode(RepositoryMode.PARTIAL_CLONE),
                "partialCloneConfigured",
                "partial_clone repositories must set clone-depth or filter",
                AssertTrue.class);
        assertFailsValidation(
                new GitConfig()
                        .setUrl(URI.create("https://example.com/repo.git"))
                        .setCloneMode(RepositoryMode.REMOTE_CLONE)
                        .setCloneDepth(5),
                "remoteCloneConfigValid",
                "remote_clone repositories cannot specify clone-depth or filter; use partial_clone mode instead",
                AssertTrue.class);
        assertFailsValidation(
                new GitConfig()
                        .setUrl(URI.create("https://example.com/repo.git"))
                        .setCloneMode(RepositoryMode.PARTIAL_CLONE)
                        .setFilter("invalid:filter"),
                "filterSpecValid",
                "git.filter must be a valid Git partial clone filter spec (for example blob:none or blob:limit=1m)",
                AssertTrue.class);
        assertFailsValidation(
                new GitConfig()
                        .setUrl(URI.create("https://example.com/repo.git"))
                        .setFetchRefspecs(List.of("refs/heads/main")),
                "fetchRefspecsValid",
                "git.fetch-refspecs must contain valid refspecs with a local destination",
                AssertTrue.class);
        for (String overlappingRefspec : List.of(
                "+refs/*:refs/*",
                "+refs/trino-pending/*:refs/trino-pending/*",
                "+refs/trino-*:refs/trino-*",
                "+refs/*pending/*:refs/*pending/*")) {
            assertFailsValidation(
                    new GitConfig()
                            .setUrl(URI.create("https://example.com/repo.git"))
                            .setFetchRefspecs(List.of(overlappingRefspec)),
                    "fetchRefspecsValid",
                    "git.fetch-refspecs must contain valid refspecs with a local destination",
                    AssertTrue.class);
        }
        assertFailsValidation(
                new GitConfig()
                        .setUrl(URI.create("https://example.com/repo.git"))
                        .setHttpProxyHost("proxy.internal"),
                "httpProxyHostAndPortConsistent",
                "git.http.proxy-host and git.http.proxy-port must both be set or both omitted",
                AssertTrue.class);
        assertFailsValidation(
                new GitConfig()
                        .setUrl(URI.create("https://example.com/repo.git"))
                        .setSshPrivateKeyPath(Path.of("/tmp/key").toFile())
                        .setSshPrivateKey("inline"),
                "sshPrivateKeySingleSource",
                "git.ssh.private-key-path and git.ssh.private-key cannot both be set",
                AssertTrue.class);
        assertFailsValidation(
                new GitConfig()
                        .setUrl(URI.create("https://example.com/repo.git"))
                        .setProtectedBranches(List.of("release/[unclosed")),
                "protectedBranchesValid",
                "git.protected-branches must contain valid glob patterns",
                AssertTrue.class);
        assertFailsValidation(
                new GitConfig()
                        .setUrl(URI.create("https://example.com/repo.git"))
                        .setAuthorEmailTemplate("${user}@bad\n.local"),
                "authorEmailTemplateValid",
                "git.author-email-template must be non-blank and must not contain angle brackets or control characters",
                AssertTrue.class);
        assertFailsValidation(
                new GitConfig()
                        .setUrl(URI.create("https://example.com/repo.git"))
                        .setAuthorEmailTemplate("${user}<evil>@local"),
                "authorEmailTemplateValid",
                "git.author-email-template must be non-blank and must not contain angle brackets or control characters",
                AssertTrue.class);

        // missing allowed-signers-file and revoked-signers-file fail startup validation
        assertFailsValidation(
                new GitConfig()
                        .setUrl(URI.create("https://example.com/repo.git"))
                        .setAllowedSignersFile(tempDir.resolve("does-not-exist-allowed").toFile()),
                "allowedSignersFileValid",
                "git.allowed-signers-file must exist and be a readable regular file",
                AssertTrue.class);
        assertFailsValidation(
                new GitConfig()
                        .setUrl(URI.create("https://example.com/repo.git"))
                        .setRevokedSignersFile(tempDir.resolve("does-not-exist-revoked").toFile()),
                "revokedSignersFileValid",
                "git.revoked-signers-file must exist and be a readable regular file",
                AssertTrue.class);
        Path allowedSigners = tempDir.resolve("allowed_signers");
        Path revokedSigners = tempDir.resolve("revoked_signers");
        Files.writeString(allowedSigners, "");
        Files.writeString(revokedSigners, "");
        assertValidates(new GitConfig()
                .setUrl(URI.create("https://example.com/repo.git"))
                .setAllowedSignersFile(allowedSigners.toFile())
                .setRevokedSignersFile(revokedSigners.toFile()));
    }

    private static GitConfig expectedCommonConfig(
            Path reposFile,
            Path registryFile,
            Path branchAclFile,
            Path allowedSignersFile,
            Path revokedSignersFile)
    {
        return new GitConfig()
                .setUrl(URI.create("https://example.com/repo.git"))
                .setRepositories(List.of("trino=https://github.com/trinodb/trino.git", "airlift=https://github.com/airlift/airlift.git?a=b"))
                .setRepositoriesFile(reposFile.toFile())
                .setRegistryFile(registryFile.toFile())
                .setSharedManagedStorage(true)
                .setBranchAccessControlFile(branchAclFile.toFile())
                .setSigningFormat(GitSigningService.SigningFormat.SSH)
                .setSigningKeyPath(Path.of("/etc/trino/signing_ed25519").toFile())
                .setSigningKeyPassphrase("signing-pass")
                .setSignCommits(true)
                .setSignTags(true)
                .setAllowedSignersFile(allowedSignersFile.toFile())
                .setRevokedSignersFile(revokedSignersFile.toFile())
                .setAllowedSchemes(Set.of("https", "file"))
                .setUsername("user")
                .setPassword("secret")
                .setSshPassphrase("key-passphrase")
                .setSshKnownHostsPath(Path.of("/etc/trino/known_hosts").toFile())
                .setSshStrictHostKeyChecking(false)
                .setHttpSslVerify(false)
                .setHttpSslTruststorePath(Path.of("/etc/trino/truststore.p12").toFile())
                .setHttpSslTruststorePassword("changeit")
                .setHttpProxyHost("proxy.internal")
                .setHttpProxyPort(8443)
                .setHttpProxyUsername("proxy-user")
                .setHttpProxyPassword("proxy-secret")
                .setCloneMode(RepositoryMode.PARTIAL_CLONE)
                .setCloneDepth(25)
                .setFilter("blob:none")
                .setFetchRefspecs(List.of("+refs/heads/*:refs/heads/*", "+refs/notes/*:refs/notes/*"))
                .setAllowWrites(true)
                .setWritable(true)
                .setProtectedBranches(List.of("refs/heads/main", "refs/heads/release/*"))
                .setAllowProtectedBranchWrites(true)
                .setAllowForcePush(true)
                .setAuthorEmailTemplate("${user}@example.org")
                .setAllowAutoCommitMessage(true)
                .setIncludeQueryIdTrailer(false)
                .setMaxWritePayloadBytes(DataSize.of(32, MEGABYTE))
                .setCacheDirectory(Path.of("/var/cache/trino-git").toFile())
                .setFetchInterval(new Duration(10, MINUTES))
                .setTimeout(new Duration(30, SECONDS))
                .setCommitsPerSplit(50)
                .setSplitAffinity(false)
                .setPackCacheSize(DataSize.of(256, MEGABYTE))
                .setDeltaBaseCacheSize(DataSize.of(128, MEGABYTE))
                .setPackWindowSize(DataSize.of(16, KILOBYTE))
                .setMaxBlobSize(DataSize.of(20, MEGABYTE))
                .setMaxPatchBytes(DataSize.of(512, KILOBYTE));
    }
}
