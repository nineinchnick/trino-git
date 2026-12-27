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

import java.net.URI;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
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
                .setAllowedSchemes(Set.of("https", "ssh"))
                .setUsername(null)
                .setPassword(null)
                .setCacheDirectory(Path.of(System.getProperty("java.io.tmpdir"), "trino-git").toFile())
                .setFetchInterval(new Duration(1, MINUTES))
                .setTimeout(new Duration(5, MINUTES))
                .setCommitsPerSplit(1000)
                .setSplitAffinity(true)
                .setPackCacheSize(DataSize.of(64, MEGABYTE))
                .setDeltaBaseCacheSize(DataSize.of(10, MEGABYTE))
                .setPackWindowSize(DataSize.of(64, KILOBYTE)));
    }

    @Test
    public void testExplicitPropertyMappings()
    {
        Map<String, String> properties = ImmutableMap.<String, String>builder()
                .put("git.url", "https://example.com/repo.git")
                .put("git.repositories", "trino=https://github.com/trinodb/trino.git, airlift=https://github.com/airlift/airlift.git?a=b")
                .put("git.allowed-schemes", "https,file")
                .put("git.username", "user")
                .put("git.password", "secret")
                .put("git.cache-directory", "/var/cache/trino-git")
                .put("git.fetch-interval", "10m")
                .put("git.timeout", "30s")
                .put("git.commits-per-split", "50")
                .put("git.split-affinity", "false")
                .put("git.pack-cache-size", "256MB")
                .put("git.delta-base-cache-size", "128MB")
                .put("git.pack-window-size", "16kB")
                .buildOrThrow();

        GitConfig expected = new GitConfig()
                .setUrl(URI.create("https://example.com/repo.git"))
                .setRepositories(List.of("trino=https://github.com/trinodb/trino.git", "airlift=https://github.com/airlift/airlift.git?a=b"))
                .setAllowedSchemes(Set.of("https", "file"))
                .setUsername("user")
                .setPassword("secret")
                .setCacheDirectory(Path.of("/var/cache/trino-git").toFile())
                .setFetchInterval(new Duration(10, MINUTES))
                .setTimeout(new Duration(30, SECONDS))
                .setCommitsPerSplit(50)
                .setSplitAffinity(false)
                .setPackCacheSize(DataSize.of(256, MEGABYTE))
                .setDeltaBaseCacheSize(DataSize.of(128, MEGABYTE))
                .setPackWindowSize(DataSize.of(16, KILOBYTE));

        assertFullMapping(properties, expected);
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
        assertFailsValidation(new GitConfig(), "anyRepositoryConfigured", "git.url or git.repositories must be set", AssertTrue.class);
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
}
