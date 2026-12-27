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

import com.google.common.base.Splitter;
import com.google.common.collect.ImmutableMap;
import io.airlift.configuration.Config;
import io.airlift.configuration.ConfigDescription;
import io.airlift.configuration.ConfigSecuritySensitive;
import io.airlift.configuration.LegacyConfig;
import io.airlift.units.DataSize;
import io.airlift.units.Duration;
import io.airlift.units.MaxDataSize;
import io.airlift.units.MinDataSize;
import io.airlift.units.MinDuration;
import jakarta.validation.constraints.AssertTrue;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;

import java.io.File;
import java.net.URI;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.regex.Pattern;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.airlift.units.DataSize.Unit.KILOBYTE;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static java.util.Locale.ENGLISH;
import static java.util.concurrent.TimeUnit.MINUTES;

public class GitConfig
{
    public static final String DEFAULT_SCHEMA = "default";

    private static final Pattern SCHEMA_NAME = Pattern.compile("[a-z0-9_]+");
    private static final Set<String> RESERVED_SCHEMA_NAMES = Set.of("information_schema", "system");
    private static final Set<String> DEFAULT_ALLOWED_SCHEMES = Set.of("https", "ssh");
    private static final Set<String> SENSITIVE_QUERY_KEYS = Set.of(
            "token",
            "access_token",
            "password",
            "passwd",
            "secret",
            "key",
            "api_key",
            "apikey",
            "auth",
            "oauth_token",
            "private_token");
    private static final Set<String> LOOPBACK_HOSTS = Set.of("localhost", "127.0.0.1", "::1", "[::1]");

    private URI url;
    private Map<String, URI> repositories = ImmutableMap.of();
    private Set<String> allowedSchemes = DEFAULT_ALLOWED_SCHEMES;
    private String username;
    private String password;
    private File cacheDirectory = Path.of(System.getProperty("java.io.tmpdir"), "trino-git").toFile();
    private Duration fetchInterval = new Duration(1, MINUTES);
    private Duration timeout = new Duration(5, MINUTES);
    private int commitsPerSplit = 1000;
    private boolean splitAffinity = true;
    private DataSize packCacheSize = DataSize.of(64, MEGABYTE);
    private DataSize deltaBaseCacheSize = DataSize.of(10, MEGABYTE);
    private DataSize packWindowSize = DataSize.of(64, KILOBYTE);

    public URI getUrl()
    {
        return url;
    }

    @Config("git.url")
    @LegacyConfig("metadata-uri")
    @ConfigDescription("URL of the git repository, available as the default schema")
    public GitConfig setUrl(URI url)
    {
        this.url = url;
        return this;
    }

    public Map<String, URI> getRepositories()
    {
        return repositories;
    }

    @Config("git.repositories")
    @ConfigDescription("Comma separated schema=url pairs, for every git repository available as a schema")
    public GitConfig setRepositories(List<String> repositories)
    {
        ImmutableMap.Builder<String, URI> builder = ImmutableMap.builder();
        for (String entry : repositories) {
            // URLs can contain = too, so only the first one separates the schema name
            int separator = entry.indexOf('=');
            checkArgument(separator > 0, "Invalid repository, expected schema=url: %s", redactEntry(entry));
            String schemaName = entry.substring(0, separator).strip();
            checkArgument(SCHEMA_NAME.matcher(schemaName).matches(), "Invalid schema name, it can contain only lowercase letters, digits and underscores: %s", schemaName);
            checkArgument(!RESERVED_SCHEMA_NAMES.contains(schemaName), "Reserved schema name cannot be used: %s", schemaName);
            builder.put(schemaName, URI.create(entry.substring(separator + 1).strip()));
        }
        this.repositories = builder.buildOrThrow();
        return this;
    }

    @NotNull
    public Set<String> getAllowedSchemes()
    {
        return allowedSchemes;
    }

    @Config("git.allowed-schemes")
    @ConfigDescription("Allowed URL schemes for git repositories")
    public GitConfig setAllowedSchemes(Set<String> allowedSchemes)
    {
        this.allowedSchemes = allowedSchemes == null
                ? null
                : allowedSchemes.stream()
                  .map(scheme -> scheme.strip().toLowerCase(ENGLISH))
                  .filter(scheme -> !scheme.isEmpty())
                  .collect(toImmutableSet());
        return this;
    }

    /**
     * Repositories by the name of the schema they are available as.
     */
    public Map<String, URI> getAllRepositories()
    {
        if (url == null) {
            return repositories;
        }
        return ImmutableMap.<String, URI>builder()
                .put(DEFAULT_SCHEMA, url)
                .putAll(repositories)
                .buildKeepingLast();
    }

    @AssertTrue(message = "git.url or git.repositories must be set")
    public boolean isAnyRepositoryConfigured()
    {
        return url != null || !repositories.isEmpty();
    }

    @AssertTrue(message = "git.repositories can't contain the default schema when git.url is set")
    public boolean isDefaultSchemaUnique()
    {
        return url == null || !repositories.containsKey(DEFAULT_SCHEMA);
    }

    @AssertTrue(message = "git.url and git.repositories must not contain credentials, use git.username and git.password instead")
    public boolean isUrlWithoutCredentials()
    {
        return getAllRepositories().values().stream().allMatch(GitConfig::isWithoutCredentials);
    }

    @AssertTrue(message = "git.url and git.repositories must use a scheme listed in git.allowed-schemes")
    public boolean isAllowedUrlSchemes()
    {
        if (allowedSchemes == null) {
            return true;
        }
        return getAllRepositories().values().stream().allMatch(uri ->
                !uri.isOpaque()
                        && uri.getScheme() != null
                        && allowedSchemes.contains(uri.getScheme().toLowerCase(ENGLISH)));
    }

    @AssertTrue(message = "git.username must be set when git.password is set")
    public boolean isUsernameSetWithPassword()
    {
        return password == null || (username != null && !username.isEmpty());
    }

    @AssertTrue(message = "git.password must not be used with plaintext http URLs")
    public boolean isPasswordNotUsedWithPlaintextHttp()
    {
        if (password == null) {
            return true;
        }
        return getAllRepositories().values().stream().noneMatch(uri ->
                "http".equalsIgnoreCase(uri.getScheme()) && !isLoopback(uri.getHost()));
    }

    @AssertTrue(message = "git.pack-window-size must be a power of 2")
    public boolean isPackWindowSizePowerOfTwo()
    {
        if (packWindowSize == null) {
            return true;
        }
        long bytes = packWindowSize.toBytes();
        return bytes > 0 && (bytes & (bytes - 1)) == 0;
    }

    @AssertTrue(message = "git.pack-cache-size must be at least git.pack-window-size")
    public boolean isPackCacheSizeAtLeastWindowSize()
    {
        if (packCacheSize == null || packWindowSize == null) {
            return true;
        }
        return packCacheSize.toBytes() >= packWindowSize.toBytes();
    }

    public Optional<String> getUsername()
    {
        return Optional.ofNullable(username);
    }

    @Config("git.username")
    @ConfigDescription("Username used to authenticate to the git repository")
    public GitConfig setUsername(String username)
    {
        this.username = username;
        return this;
    }

    public Optional<String> getPassword()
    {
        return Optional.ofNullable(password);
    }

    @Config("git.password")
    @ConfigSecuritySensitive
    @ConfigDescription("Password or access token used to authenticate to the git repository")
    public GitConfig setPassword(String password)
    {
        this.password = password;
        return this;
    }

    @NotNull
    public File getCacheDirectory()
    {
        return cacheDirectory;
    }

    @Config("git.cache-directory")
    @ConfigDescription("Directory where repositories are cloned, accessible only by the user running Trino")
    public GitConfig setCacheDirectory(File cacheDirectory)
    {
        this.cacheDirectory = cacheDirectory;
        return this;
    }

    @NotNull
    public Duration getFetchInterval()
    {
        return fetchInterval;
    }

    @Config("git.fetch-interval")
    @ConfigDescription("Minimum time between fetching new commits from a repository, on every node")
    public GitConfig setFetchInterval(Duration fetchInterval)
    {
        this.fetchInterval = fetchInterval;
        return this;
    }

    @NotNull
    @MinDuration("1s")
    public Duration getTimeout()
    {
        return timeout;
    }

    @Config("git.timeout")
    @ConfigDescription("Timeout for network operations when cloning or fetching a repository")
    public GitConfig setTimeout(Duration timeout)
    {
        this.timeout = timeout;
        return this;
    }

    @Min(1)
    public int getCommitsPerSplit()
    {
        return commitsPerSplit;
    }

    @Config("git.commits-per-split")
    @ConfigDescription("Maximum number of commits or selected objects read by one split")
    public GitConfig setCommitsPerSplit(int commitsPerSplit)
    {
        this.commitsPerSplit = commitsPerSplit;
        return this;
    }

    public boolean isSplitAffinity()
    {
        return splitAffinity;
    }

    @Config("git.split-affinity")
    @ConfigDescription("Hint the scheduler to prefer the same worker for splits of a repository to reuse its local clone")
    public GitConfig setSplitAffinity(boolean splitAffinity)
    {
        this.splitAffinity = splitAffinity;
        return this;
    }

    @NotNull
    @MinDataSize("1MB")
    public DataSize getPackCacheSize()
    {
        return packCacheSize;
    }

    @Config("git.pack-cache-size")
    @ConfigDescription("Total JVM-wide size of the JGit pack window cache")
    public GitConfig setPackCacheSize(DataSize packCacheSize)
    {
        this.packCacheSize = packCacheSize;
        return this;
    }

    @NotNull
    @MinDataSize("1MB")
    @MaxDataSize("1GB")
    public DataSize getDeltaBaseCacheSize()
    {
        return deltaBaseCacheSize;
    }

    @Config("git.delta-base-cache-size")
    @ConfigDescription("Maximum size of each JGit WindowCursor delta base cache")
    public GitConfig setDeltaBaseCacheSize(DataSize deltaBaseCacheSize)
    {
        this.deltaBaseCacheSize = deltaBaseCacheSize;
        return this;
    }

    @NotNull
    @MinDataSize("4kB")
    @MaxDataSize("16MB")
    public DataSize getPackWindowSize()
    {
        return packWindowSize;
    }

    @Config("git.pack-window-size")
    @ConfigDescription("Window size for JGit packfile reads, must be a power of 2")
    public GitConfig setPackWindowSize(DataSize packWindowSize)
    {
        this.packWindowSize = packWindowSize;
        return this;
    }

    static String sanitizeUrl(URI url)
    {
        if (url.getRawUserInfo() == null && url.getRawQuery() == null && url.getRawFragment() == null) {
            return url.toString();
        }
        try {
            return new URI(url.getScheme(), null, url.getHost(), url.getPort(), url.getPath(), null, null).toString();
        }
        catch (Exception _) {
            return redactEntry(url.toString());
        }
    }

    private static String redactEntry(String entry)
    {
        int queryIndex = entry.indexOf('?');
        String withoutQuery = queryIndex >= 0 ? entry.substring(0, queryIndex) : entry;
        int schemeEnd = withoutQuery.indexOf("://");
        if (schemeEnd < 0) {
            return withoutQuery;
        }
        int authorityStart = schemeEnd + 3;
        int pathStart = withoutQuery.indexOf('/', authorityStart);
        int atIndex = withoutQuery.indexOf('@', authorityStart);
        if (atIndex >= 0 && (pathStart < 0 || atIndex < pathStart)) {
            return withoutQuery.substring(0, authorityStart) + "***@" + withoutQuery.substring(atIndex + 1);
        }
        return withoutQuery;
    }

    private static boolean isLoopback(String host)
    {
        return host != null && LOOPBACK_HOSTS.contains(host.toLowerCase(ENGLISH));
    }

    private static boolean isWithoutCredentials(URI url)
    {
        if (url.isOpaque()) {
            return false;
        }
        if (hasSensitiveQueryParameter(url.getRawQuery())) {
            return false;
        }
        if (url.getUserInfo() == null) {
            return true;
        }
        // usernames in SSH URLs, like ssh://git@example.com/repo.git, are not secret
        return "ssh".equalsIgnoreCase(url.getScheme()) && !url.getUserInfo().contains(":");
    }

    private static boolean hasSensitiveQueryParameter(String rawQuery)
    {
        if (rawQuery == null || rawQuery.isEmpty()) {
            return false;
        }
        for (String param : Splitter.on('&').split(rawQuery)) {
            int eq = param.indexOf('=');
            String key = (eq >= 0 ? param.substring(0, eq) : param).toLowerCase(ENGLISH);
            if (SENSITIVE_QUERY_KEYS.contains(key)) {
                return true;
            }
        }
        return false;
    }
}
