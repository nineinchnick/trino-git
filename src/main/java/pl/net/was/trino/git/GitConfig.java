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
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;
import org.eclipse.jgit.errors.PackProtocolException;
import org.eclipse.jgit.transport.FilterSpec;
import org.eclipse.jgit.transport.RefSpec;

import java.io.File;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.regex.Pattern;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.airlift.units.DataSize.Unit.KILOBYTE;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static java.util.Locale.ENGLISH;
import static java.util.concurrent.TimeUnit.MINUTES;
import static pl.net.was.trino.git.RepositorySpec.DEFAULT_FETCH_REFSPECS;
import static pl.net.was.trino.git.RepositorySpec.DEFAULT_PROTECTED_BRANCHES;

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
    private File repositoriesFile;
    private File registryFile;
    private boolean sharedManagedStorage;
    private File branchAccessControlFile;
    private GitSigningService.SigningFormat signingFormat = GitSigningService.SigningFormat.NONE;
    private File signingKeyPath;
    private String signingKeyPassphrase;
    private boolean signCommits;
    private boolean signTags;
    private File allowedSignersFile;
    private File revokedSignersFile;
    private Set<String> allowedSchemes = DEFAULT_ALLOWED_SCHEMES;
    private String username;
    private String password;
    private File sshPrivateKeyPath;
    private String sshPrivateKey;
    private String sshPassphrase;
    private File sshKnownHostsPath;
    private boolean sshStrictHostKeyChecking = true;
    private boolean httpSslVerify = true;
    private File httpSslTruststorePath;
    private String httpSslTruststorePassword;
    private String httpProxyHost;
    private Integer httpProxyPort;
    private String httpProxyUsername;
    private String httpProxyPassword;
    private RepositoryMode cloneMode = RepositoryMode.REMOTE_CLONE;
    private Integer cloneDepth;
    private String filter;
    private List<String> fetchRefspecs = DEFAULT_FETCH_REFSPECS;
    private boolean allowWrites;
    private boolean writable;
    private List<String> protectedBranches = DEFAULT_PROTECTED_BRANCHES;
    private boolean allowProtectedBranchWrites;
    private boolean allowForcePush;
    private String authorEmailTemplate = "${user}@trino.local";
    private boolean allowAutoCommitMessage;
    private boolean includeQueryIdTrailer = true;
    private DataSize maxWritePayloadBytes = DataSize.of(64, MEGABYTE);
    private File cacheDirectory = Path.of(System.getProperty("java.io.tmpdir"), "trino-git").toFile();
    private Duration fetchInterval = new Duration(1, MINUTES);
    private Duration timeout = new Duration(5, MINUTES);
    private int commitsPerSplit = 1000;
    private boolean splitAffinity = true;
    private DataSize packCacheSize = DataSize.of(64, MEGABYTE);
    private DataSize deltaBaseCacheSize = DataSize.of(10, MEGABYTE);
    private DataSize packWindowSize = DataSize.of(64, KILOBYTE);
    private DataSize maxBlobSize = DataSize.of(10, MEGABYTE);
    private DataSize maxPatchBytes = DataSize.of(1, MEGABYTE);

    // cached immutable snapshot so validation and every Guice consumer observe the same parsed file contents
    private volatile SnapshotResult cachedSpecs;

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
        invalidateCache();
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
            validateSchemaName(schemaName);
            builder.put(schemaName, URI.create(entry.substring(separator + 1).strip()));
        }
        this.repositories = builder.buildOrThrow();
        invalidateCache();
        return this;
    }

    public File getRepositoriesFile()
    {
        return repositoriesFile;
    }

    @Config("git.repositories-file")
    @ConfigDescription("Path to a JSON file defining per-repository settings and named credential profiles")
    public GitConfig setRepositoriesFile(File repositoriesFile)
    {
        this.repositoriesFile = repositoriesFile;
        invalidateCache();
        return this;
    }

    public File getRegistryFile()
    {
        return registryFile;
    }

    @Config("git.registry-file")
    @ConfigDescription("Path to a JSON file persisting dynamically created schemas (defaults to <git.cache-directory>/catalogs/<catalog>/.trino-repositories.json)")
    public GitConfig setRegistryFile(File registryFile)
    {
        this.registryFile = registryFile;
        return this;
    }

    public boolean isSharedManagedStorage()
    {
        return sharedManagedStorage;
    }

    @Config("git.shared-managed-storage")
    @ConfigDescription("Set true only when git.cache-directory is on shared storage accessible by all workers so managed bare repositories can be scheduled on remote workers")
    public GitConfig setSharedManagedStorage(boolean sharedManagedStorage)
    {
        this.sharedManagedStorage = sharedManagedStorage;
        return this;
    }

    public File getBranchAccessControlFile()
    {
        return branchAccessControlFile;
    }

    @Config("git.branch-access-control-file")
    @ConfigDescription("Path to a JSON file defining per-branch write, force-push, and delete authorization rules")
    public GitConfig setBranchAccessControlFile(File branchAccessControlFile)
    {
        this.branchAccessControlFile = branchAccessControlFile;
        return this;
    }

    @NotNull
    public GitSigningService.SigningFormat getSigningFormat()
    {
        return signingFormat;
    }

    @Config("git.signing-format")
    @ConfigDescription("Commit and tag signing format: none or ssh")
    public GitConfig setSigningFormat(GitSigningService.SigningFormat signingFormat)
    {
        this.signingFormat = signingFormat;
        return this;
    }

    public File getSigningKeyPath()
    {
        return signingKeyPath;
    }

    @Config("git.signing-key-path")
    @ConfigDescription("Path to the SSH private key file used to sign commits and tags when git.signing-format=ssh")
    public GitConfig setSigningKeyPath(File signingKeyPath)
    {
        this.signingKeyPath = signingKeyPath;
        return this;
    }

    public String getSigningKeyPassphrase()
    {
        return signingKeyPassphrase;
    }

    @Config("git.signing-key-passphrase")
    @ConfigSecuritySensitive
    @ConfigDescription("Optional passphrase for git.signing-key-path")
    public GitConfig setSigningKeyPassphrase(String signingKeyPassphrase)
    {
        this.signingKeyPassphrase = signingKeyPassphrase;
        return this;
    }

    public boolean isSignCommits()
    {
        return signCommits;
    }

    @Config("git.sign-commits")
    @ConfigDescription("Sign commits created by the connector using git.signing-format and git.signing-key-path")
    public GitConfig setSignCommits(boolean signCommits)
    {
        this.signCommits = signCommits;
        return this;
    }

    public boolean isSignTags()
    {
        return signTags;
    }

    @Config("git.sign-tags")
    @ConfigDescription("Sign annotated tags created by the connector using git.signing-format and git.signing-key-path")
    public GitConfig setSignTags(boolean signTags)
    {
        this.signTags = signTags;
        return this;
    }

    public File getAllowedSignersFile()
    {
        return allowedSignersFile;
    }

    @Config("git.allowed-signers-file")
    @ConfigDescription("Path to an OpenSSH allowed_signers file for SSH commit and tag signature verification")
    public GitConfig setAllowedSignersFile(File allowedSignersFile)
    {
        this.allowedSignersFile = allowedSignersFile;
        return this;
    }

    public File getRevokedSignersFile()
    {
        return revokedSignersFile;
    }

    @Config("git.revoked-signers-file")
    @ConfigDescription("Optional path to an OpenSSH KRL revocation file for SSH signature verification")
    public GitConfig setRevokedSignersFile(File revokedSignersFile)
    {
        this.revokedSignersFile = revokedSignersFile;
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
        invalidateCache();
        return this;
    }

    /**
     * Repositories by the name of the schema they are available as.
     */
    public Map<String, URI> getAllRepositories()
    {
        ImmutableMap.Builder<String, URI> builder = ImmutableMap.builder();
        for (Map.Entry<String, RepositorySpec> entry : getRepositorySpecs().entrySet()) {
            builder.put(entry.getKey(), entry.getValue().url());
        }
        return builder.buildKeepingLast();
    }

    public Map<String, RepositorySpec> getRepositorySpecs()
    {
        SnapshotResult result = loadSnapshot();
        if (result.error() != null) {
            throw result.error();
        }
        return result.specs();
    }

    public Map<String, RepositoryCredentials> getCredentialProfiles()
    {
        SnapshotResult result = loadSnapshot();
        if (result.error() != null) {
            throw result.error();
        }
        return result.profiles();
    }

    public Map<String, List<String>> getCredentialProfileAllowedUrlPrefixes()
    {
        SnapshotResult result = loadSnapshot();
        if (result.error() != null) {
            throw result.error();
        }
        return result.profileAllowedUrlPrefixes();
    }

    public RepositoryCredentials getDefaultCredentials()
    {
        SnapshotResult result = loadSnapshot();
        if (result.error() != null) {
            throw result.error();
        }
        return result.defaultCredentials();
    }

    void validateDynamicSpec(RepositorySpec spec)
    {
        validateSchemaName(spec.schemaName());
        URI specUrl = spec.url();
        checkArgument(isValidAndWithoutCredentials(specUrl),
                "Repository URL must be valid and must not contain embedded credentials: %s",
                sanitizeUrl(specUrl));
        checkArgument(specUrl.getRawQuery() == null && specUrl.getRawFragment() == null,
                "Dynamic repository URL must not contain query parameters or fragments: %s",
                sanitizeUrl(specUrl));
        if (!spec.managed()) {
            String scheme = specUrl.getScheme().toLowerCase(ENGLISH);
            checkArgument(allowedSchemes != null && allowedSchemes.contains(scheme),
                    "Repository URL scheme '%s' is not allowed by git.allowed-schemes (%s)",
                    scheme,
                    allowedSchemes);
        }
        if (spec.credentialProfileName().isPresent()
                && !"none".equalsIgnoreCase(spec.credentialProfileName().orElseThrow())) {
            String profileName = spec.credentialProfileName().orElseThrow();
            List<String> allowedPrefixes = getCredentialProfileAllowedUrlPrefixes().getOrDefault(profileName, List.of());
            checkArgument(!allowedPrefixes.isEmpty(),
                    "Credential profile '%s' must define non-empty allowedUrlPrefixes in git.repositories-file before use by dynamic schemas",
                    profileName);
            String urlString = specUrl.toString();
            boolean prefixMatched = allowedPrefixes.stream().anyMatch(urlString::startsWith);
            checkArgument(
                    prefixMatched,
                    "Repository URL '%s' is not authorized for credential profile '%s'",
                    sanitizeUrl(specUrl),
                    profileName);
        }
        checkArgument(!(spec.credentials().password().isPresent()
                        && "http".equalsIgnoreCase(specUrl.getScheme())
                        && !isLoopback(specUrl.getHost())),
                "Password credentials must not be used with plaintext http URLs");
        switch (spec.mode()) {
            case LOCAL_DIRECT -> checkArgument(
                    "file".equalsIgnoreCase(specUrl.getScheme())
                            && spec.cloneDepth().isEmpty()
                            && spec.filter().isEmpty(),
                    "local_direct repositories require a file:// URL and cannot specify clone_depth or filter");
            case REMOTE_CLONE -> checkArgument(
                    spec.cloneDepth().isEmpty() && spec.filter().isEmpty(),
                    "remote_clone repositories cannot specify clone_depth or filter; use partial_clone mode instead");
            case PARTIAL_CLONE -> {
                checkArgument(
                        spec.cloneDepth().isPresent() || spec.filter().isPresent(),
                        "partial_clone repositories must set clone_depth or filter");
                if (spec.filter().isPresent()) {
                    checkArgument(
                            isValidFilterSpec(spec.filter().orElseThrow()),
                            "Invalid partial clone filter spec: %s",
                            spec.filter().orElseThrow());
                }
            }
        }
        for (String refspec : spec.fetchRefspecs()) {
            checkArgument(isValidRefSpec(refspec), "Invalid fetch refspec: %s", refspec);
        }
        for (String pattern : spec.protectedBranches()) {
            checkArgument(isValidGlobPattern(pattern), "Invalid protected branch glob pattern: %s", pattern);
        }
    }

    @AssertTrue(message = "git.repositories-file must be readable and valid")
    public boolean isRepositoriesFileValid()
    {
        if (repositoriesFile == null) {
            return true;
        }
        if (!isCatalogCredentialsStructurallyValid()) {
            return true;
        }
        return loadSnapshot().error() == null;
    }

    @AssertTrue(message = "git.url, git.repositories, or git.repositories-file must configure at least one repository")
    public boolean isAnyRepositoryConfigured()
    {
        if (allowWrites) {
            return true;
        }
        Optional<Map<String, RepositorySpec>> specs = tryLoadSpecs();
        return specs.isEmpty() || !specs.orElseThrow().isEmpty();
    }

    @AssertTrue(message = "git.repositories can't contain the default schema when git.url is set")
    public boolean isDefaultSchemaUnique()
    {
        return url == null || !repositories.containsKey(DEFAULT_SCHEMA);
    }

    @AssertTrue(message = "git.url and git.repositories must not contain credentials, use git.username and git.password instead")
    public boolean isUrlWithoutCredentials()
    {
        Optional<Map<String, RepositorySpec>> specs = tryLoadSpecs();
        if (specs.isEmpty()) {
            return true;
        }
        return specs.orElseThrow().values().stream()
                .map(RepositorySpec::url)
                .allMatch(GitConfig::isValidAndWithoutCredentials);
    }

    @AssertTrue(message = "git.url and git.repositories must use a scheme listed in git.allowed-schemes")
    public boolean isAllowedUrlSchemes()
    {
        if (allowedSchemes == null) {
            return true;
        }
        Optional<Map<String, RepositorySpec>> specs = tryLoadSpecs();
        if (specs.isEmpty()) {
            return true;
        }
        return specs.orElseThrow().values().stream()
                .map(RepositorySpec::url)
                .allMatch(uri -> !uri.isOpaque()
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
        Optional<Map<String, RepositorySpec>> specs = tryLoadSpecs();
        if (specs.isEmpty()) {
            return true;
        }
        return specs.orElseThrow().values().stream().noneMatch(spec ->
                spec.credentials().password().isPresent()
                        && "http".equalsIgnoreCase(spec.url().getScheme())
                        && !isLoopback(spec.url().getHost()));
    }

    @AssertTrue(message = "git.ssh.private-key-path and git.ssh.private-key cannot both be set")
    public boolean isSshPrivateKeySingleSource()
    {
        return sshPrivateKeyPath == null || sshPrivateKey == null || sshPrivateKey.isEmpty();
    }

    @AssertTrue(message = "git.http.proxy-host and git.http.proxy-port must both be set or both omitted")
    public boolean isHttpProxyHostAndPortConsistent()
    {
        boolean hasHost = httpProxyHost != null && !httpProxyHost.isEmpty();
        boolean hasPort = httpProxyPort != null;
        return hasHost == hasPort;
    }

    @AssertTrue(message = "git.http.proxy-username must be set when git.http.proxy-password is set, and requires git.http.proxy-host")
    public boolean isHttpProxyCredentialsValid()
    {
        boolean hasHost = httpProxyHost != null && !httpProxyHost.isEmpty();
        boolean hasUser = httpProxyUsername != null && !httpProxyUsername.isEmpty();
        boolean hasPassword = httpProxyPassword != null && !httpProxyPassword.isEmpty();
        if (hasPassword && !hasUser) {
            return false;
        }
        return !hasUser || hasHost;
    }

    @AssertTrue(message = "git.http.ssl-truststore-path must be set when git.http.ssl-truststore-password is set")
    public boolean isHttpTruststorePasswordValid()
    {
        return httpSslTruststorePassword == null || httpSslTruststorePassword.isEmpty() || httpSslTruststorePath != null;
    }

    @AssertTrue(message = "local_direct repositories require a file:// URL and cannot specify clone-depth or filter")
    public boolean isLocalDirectConfigValid()
    {
        Optional<Map<String, RepositorySpec>> specs = tryLoadSpecs();
        if (specs.isEmpty()) {
            return true;
        }
        return specs.orElseThrow().values().stream()
                .filter(spec -> spec.mode() == RepositoryMode.LOCAL_DIRECT)
                .allMatch(spec -> "file".equalsIgnoreCase(spec.url().getScheme())
                        && spec.cloneDepth().isEmpty()
                        && spec.filter().isEmpty());
    }

    @AssertTrue(message = "remote_clone repositories cannot specify clone-depth or filter; use partial_clone mode instead")
    public boolean isRemoteCloneConfigValid()
    {
        Optional<Map<String, RepositorySpec>> specs = tryLoadSpecs();
        if (specs.isEmpty()) {
            return true;
        }
        return specs.orElseThrow().values().stream()
                .filter(spec -> spec.mode() == RepositoryMode.REMOTE_CLONE)
                .allMatch(spec -> spec.cloneDepth().isEmpty() && spec.filter().isEmpty());
    }

    @AssertTrue(message = "partial_clone repositories must set clone-depth or filter")
    public boolean isPartialCloneConfigured()
    {
        Optional<Map<String, RepositorySpec>> specs = tryLoadSpecs();
        if (specs.isEmpty()) {
            return true;
        }
        return specs.orElseThrow().values().stream()
                .filter(spec -> spec.mode() == RepositoryMode.PARTIAL_CLONE)
                .allMatch(spec -> spec.cloneDepth().isPresent() || spec.filter().isPresent());
    }

    @AssertTrue(message = "git.filter must be a valid Git partial clone filter spec (for example blob:none or blob:limit=1m)")
    public boolean isFilterSpecValid()
    {
        Optional<Map<String, RepositorySpec>> specs = tryLoadSpecs();
        if (specs.isEmpty()) {
            return true;
        }
        for (RepositorySpec spec : specs.orElseThrow().values()) {
            if (spec.filter().isPresent() && !isValidFilterSpec(spec.filter().orElseThrow())) {
                return false;
            }
        }
        return true;
    }

    @AssertTrue(message = "git.fetch-refspecs must contain valid refspecs with a local destination")
    public boolean isFetchRefspecsValid()
    {
        if (fetchRefspecs == null || fetchRefspecs.isEmpty()) {
            return false;
        }
        Optional<Map<String, RepositorySpec>> specs = tryLoadSpecs();
        if (specs.isEmpty()) {
            return true;
        }
        for (RepositorySpec spec : specs.orElseThrow().values()) {
            for (String refspec : spec.fetchRefspecs()) {
                if (!isValidRefSpec(refspec)) {
                    return false;
                }
            }
        }
        return true;
    }

    @AssertTrue(message = "git.protected-branches must contain valid glob patterns")
    public boolean isProtectedBranchesValid()
    {
        if (protectedBranches != null) {
            for (String pattern : protectedBranches) {
                if (!isValidGlobPattern(pattern)) {
                    return false;
                }
            }
        }
        Optional<Map<String, RepositorySpec>> specs = tryLoadSpecs();
        if (specs.isEmpty()) {
            return true;
        }
        for (RepositorySpec spec : specs.orElseThrow().values()) {
            for (String pattern : spec.protectedBranches()) {
                if (!isValidGlobPattern(pattern)) {
                    return false;
                }
            }
        }
        return true;
    }

    @AssertTrue(message = "git.author-email-template must be non-blank and must not contain angle brackets or control characters")
    public boolean isAuthorEmailTemplateValid()
    {
        if (authorEmailTemplate == null) {
            return true;
        }
        return GitWriteGuard.isValidIdentityValue(authorEmailTemplate);
    }

    @AssertTrue(message = "git.branch-access-control-file must be readable and valid")
    public boolean isBranchAccessControlFileValid()
    {
        if (branchAccessControlFile == null) {
            return true;
        }
        try {
            GitBranchAccessControl.loadRules(branchAccessControlFile.toPath());
            return true;
        }
        catch (RuntimeException _) {
            return false;
        }
    }

    @AssertTrue(message = "git.sign-commits and git.sign-tags require git.signing-format=ssh and git.signing-key-path")
    public boolean isSigningConfigurationValid()
    {
        if (!signCommits && !signTags) {
            return true;
        }
        return signingFormat == GitSigningService.SigningFormat.SSH && signingKeyPath != null;
    }

    @AssertTrue(message = "git.signing-key-passphrase requires git.signing-key-path")
    public boolean isSigningPassphraseValid()
    {
        return signingKeyPassphrase == null || signingKeyPassphrase.isEmpty() || signingKeyPath != null;
    }

    @AssertTrue(message = "git.allowed-signers-file must exist and be a readable regular file")
    public boolean isAllowedSignersFileValid()
    {
        if (allowedSignersFile == null) {
            return true;
        }
        Path path = allowedSignersFile.toPath();
        return Files.isRegularFile(path) && Files.isReadable(path);
    }

    @AssertTrue(message = "git.revoked-signers-file must exist and be a readable regular file")
    public boolean isRevokedSignersFileValid()
    {
        if (revokedSignersFile == null) {
            return true;
        }
        Path path = revokedSignersFile.toPath();
        return Files.isRegularFile(path) && Files.isReadable(path);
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
        invalidateCache();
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
        invalidateCache();
        return this;
    }

    public Optional<File> getSshPrivateKeyPath()
    {
        return Optional.ofNullable(sshPrivateKeyPath);
    }

    @Config("git.ssh.private-key-path")
    @ConfigDescription("Path to an SSH private key file used for ssh:// repositories")
    public GitConfig setSshPrivateKeyPath(File sshPrivateKeyPath)
    {
        this.sshPrivateKeyPath = sshPrivateKeyPath;
        invalidateCache();
        return this;
    }

    public Optional<String> getSshPrivateKey()
    {
        return Optional.ofNullable(sshPrivateKey);
    }

    @Config("git.ssh.private-key")
    @ConfigSecuritySensitive
    @ConfigDescription("Inline PEM/OpenSSH private key content used for ssh:// repositories")
    public GitConfig setSshPrivateKey(String sshPrivateKey)
    {
        this.sshPrivateKey = sshPrivateKey;
        invalidateCache();
        return this;
    }

    public Optional<String> getSshPassphrase()
    {
        return Optional.ofNullable(sshPassphrase);
    }

    @Config("git.ssh.passphrase")
    @ConfigSecuritySensitive
    @ConfigDescription("Passphrase for an encrypted SSH private key")
    public GitConfig setSshPassphrase(String sshPassphrase)
    {
        this.sshPassphrase = sshPassphrase;
        invalidateCache();
        return this;
    }

    public Optional<File> getSshKnownHostsPath()
    {
        return Optional.ofNullable(sshKnownHostsPath);
    }

    @Config("git.ssh.known-hosts-path")
    @ConfigDescription("Path to an OpenSSH known_hosts file for verifying SSH server host keys")
    public GitConfig setSshKnownHostsPath(File sshKnownHostsPath)
    {
        this.sshKnownHostsPath = sshKnownHostsPath;
        invalidateCache();
        return this;
    }

    public boolean isSshStrictHostKeyChecking()
    {
        return sshStrictHostKeyChecking;
    }

    @Config("git.ssh.strict-host-key-checking")
    @ConfigDescription("Reject SSH connections whose server host key is not in git.ssh.known-hosts-path")
    public GitConfig setSshStrictHostKeyChecking(boolean sshStrictHostKeyChecking)
    {
        this.sshStrictHostKeyChecking = sshStrictHostKeyChecking;
        invalidateCache();
        return this;
    }

    public boolean isHttpSslVerify()
    {
        return httpSslVerify;
    }

    @Config("git.http.ssl-verify")
    @ConfigDescription("Verify TLS certificates when connecting to https:// repositories")
    public GitConfig setHttpSslVerify(boolean httpSslVerify)
    {
        this.httpSslVerify = httpSslVerify;
        invalidateCache();
        return this;
    }

    public Optional<File> getHttpSslTruststorePath()
    {
        return Optional.ofNullable(httpSslTruststorePath);
    }

    @Config("git.http.ssl-truststore-path")
    @ConfigDescription("Path to a JKS or PKCS12 truststore file containing custom TLS CA certificates")
    public GitConfig setHttpSslTruststorePath(File httpSslTruststorePath)
    {
        this.httpSslTruststorePath = httpSslTruststorePath;
        invalidateCache();
        return this;
    }

    public Optional<String> getHttpSslTruststorePassword()
    {
        return Optional.ofNullable(httpSslTruststorePassword);
    }

    @Config("git.http.ssl-truststore-password")
    @ConfigSecuritySensitive
    @ConfigDescription("Password for git.http.ssl-truststore-path")
    public GitConfig setHttpSslTruststorePassword(String httpSslTruststorePassword)
    {
        this.httpSslTruststorePassword = httpSslTruststorePassword;
        invalidateCache();
        return this;
    }

    public Optional<String> getHttpProxyHost()
    {
        return Optional.ofNullable(httpProxyHost);
    }

    @Config("git.http.proxy-host")
    @ConfigDescription("Hostname of an HTTP proxy for http:// and https:// repositories")
    public GitConfig setHttpProxyHost(String httpProxyHost)
    {
        this.httpProxyHost = httpProxyHost;
        invalidateCache();
        return this;
    }

    public Optional<@Min(1) @Max(65535) Integer> getHttpProxyPort()
    {
        return Optional.ofNullable(httpProxyPort);
    }

    @Config("git.http.proxy-port")
    @ConfigDescription("Port of the HTTP proxy specified by git.http.proxy-host")
    public GitConfig setHttpProxyPort(Integer httpProxyPort)
    {
        this.httpProxyPort = httpProxyPort;
        invalidateCache();
        return this;
    }

    public Optional<String> getHttpProxyUsername()
    {
        return Optional.ofNullable(httpProxyUsername);
    }

    @Config("git.http.proxy-username")
    @ConfigDescription("Username for authenticating with the HTTP proxy")
    public GitConfig setHttpProxyUsername(String httpProxyUsername)
    {
        this.httpProxyUsername = httpProxyUsername;
        invalidateCache();
        return this;
    }

    public Optional<String> getHttpProxyPassword()
    {
        return Optional.ofNullable(httpProxyPassword);
    }

    @Config("git.http.proxy-password")
    @ConfigSecuritySensitive
    @ConfigDescription("Password for authenticating with the HTTP proxy")
    public GitConfig setHttpProxyPassword(String httpProxyPassword)
    {
        this.httpProxyPassword = httpProxyPassword;
        invalidateCache();
        return this;
    }

    @NotNull
    public RepositoryMode getCloneMode()
    {
        return cloneMode;
    }

    @Config("git.clone-mode")
    @ConfigDescription("Repository storage mode: remote_clone, local_direct, or partial_clone")
    public GitConfig setCloneMode(RepositoryMode cloneMode)
    {
        this.cloneMode = cloneMode;
        invalidateCache();
        return this;
    }

    public Optional<@Min(1) Integer> getCloneDepth()
    {
        return Optional.ofNullable(cloneDepth);
    }

    @Config("git.clone-depth")
    @ConfigDescription("Maximum commit depth for shallow fetches")
    public GitConfig setCloneDepth(Integer cloneDepth)
    {
        this.cloneDepth = cloneDepth;
        invalidateCache();
        return this;
    }

    public Optional<String> getFilter()
    {
        return Optional.ofNullable(filter);
    }

    @Config("git.filter")
    @ConfigDescription("Git partial clone filter specification, such as blob:none or blob:limit=1m")
    public GitConfig setFilter(String filter)
    {
        this.filter = filter == null || filter.isBlank() ? null : filter.strip();
        invalidateCache();
        return this;
    }

    @NotNull
    public List<String> getFetchRefspecs()
    {
        return fetchRefspecs;
    }

    @Config("git.fetch-refspecs")
    @ConfigDescription("Comma separated Git refspecs fetched into cached bare clones")
    public GitConfig setFetchRefspecs(List<String> fetchRefspecs)
    {
        this.fetchRefspecs = fetchRefspecs == null
                ? null
                : fetchRefspecs.stream()
                  .map(String::strip)
                  .filter(spec -> !spec.isEmpty())
                  .collect(toImmutableList());
        invalidateCache();
        return this;
    }

    public boolean isAllowWrites()
    {
        return allowWrites;
    }

    @Config("git.allow-writes")
    @ConfigDescription("Master catalog switch enabling write operations on repositories marked writable")
    public GitConfig setAllowWrites(boolean allowWrites)
    {
        this.allowWrites = allowWrites;
        return this;
    }

    public boolean isWritable()
    {
        return writable;
    }

    @Config("git.writable")
    @ConfigDescription("Mark configured repositories writable (writes also require git.allow-writes=true)")
    public GitConfig setWritable(boolean writable)
    {
        this.writable = writable;
        invalidateCache();
        return this;
    }

    @NotNull
    public List<String> getProtectedBranches()
    {
        return protectedBranches;
    }

    @Config("git.protected-branches")
    @ConfigDescription("Comma separated branch glob patterns protected from writes and destructive updates")
    public GitConfig setProtectedBranches(List<String> protectedBranches)
    {
        this.protectedBranches = protectedBranches == null
                ? null
                : protectedBranches.stream()
                  .map(String::strip)
                  .filter(branch -> !branch.isEmpty())
                  .collect(toImmutableList());
        invalidateCache();
        return this;
    }

    public boolean isAllowProtectedBranchWrites()
    {
        return allowProtectedBranchWrites;
    }

    @Config("git.allow-protected-branch-writes")
    @ConfigDescription("Allow non-destructive fast-forward writes to branches matching git.protected-branches")
    public GitConfig setAllowProtectedBranchWrites(boolean allowProtectedBranchWrites)
    {
        this.allowProtectedBranchWrites = allowProtectedBranchWrites;
        return this;
    }

    public boolean isAllowForcePush()
    {
        return allowForcePush;
    }

    @Config("git.allow-force-push")
    @ConfigDescription("Allow non-fast-forward ref updates and force-with-lease pushes when session allow_force_update=true")
    public GitConfig setAllowForcePush(boolean allowForcePush)
    {
        this.allowForcePush = allowForcePush;
        return this;
    }

    @NotNull
    public String getAuthorEmailTemplate()
    {
        return authorEmailTemplate;
    }

    @Config("git.author-email-template")
    @ConfigDescription("Template for default commit author and committer email addresses, supporting ${user}")
    public GitConfig setAuthorEmailTemplate(String authorEmailTemplate)
    {
        this.authorEmailTemplate = authorEmailTemplate;
        return this;
    }

    public boolean isAllowAutoCommitMessage()
    {
        return allowAutoCommitMessage;
    }

    @Config("git.allow-auto-commit-message")
    @ConfigDescription("Generate a default commit message when commit_message session property is not set")
    public GitConfig setAllowAutoCommitMessage(boolean allowAutoCommitMessage)
    {
        this.allowAutoCommitMessage = allowAutoCommitMessage;
        return this;
    }

    public boolean isIncludeQueryIdTrailer()
    {
        return includeQueryIdTrailer;
    }

    @Config("git.include-query-id-trailer")
    @ConfigDescription("Append a Trino-Query-Id trailer to commits created by the connector")
    public GitConfig setIncludeQueryIdTrailer(boolean includeQueryIdTrailer)
    {
        this.includeQueryIdTrailer = includeQueryIdTrailer;
        return this;
    }

    @NotNull
    @MinDataSize("1kB")
    @MaxDataSize("1GB")
    public DataSize getMaxWritePayloadBytes()
    {
        return maxWritePayloadBytes;
    }

    @Config("git.max-write-payload-bytes")
    @ConfigDescription("Maximum total file-content payload size in bytes accepted by a single write operation")
    public GitConfig setMaxWritePayloadBytes(DataSize maxWritePayloadBytes)
    {
        this.maxWritePayloadBytes = maxWritePayloadBytes;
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
        invalidateCache();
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

    @NotNull
    @MinDataSize("1B")
    @MaxDataSize("1GB")
    public DataSize getMaxBlobSize()
    {
        return maxBlobSize;
    }

    @Config("git.max-blob-size")
    @ConfigDescription("Maximum blob size decoded into text columns (objects.text, files.contents/text, notes.contents)")
    public GitConfig setMaxBlobSize(DataSize maxBlobSize)
    {
        this.maxBlobSize = maxBlobSize;
        return this;
    }

    @NotNull
    @MinDataSize("1kB")
    @MaxDataSize("64MB")
    public DataSize getMaxPatchBytes()
    {
        return maxPatchBytes;
    }

    @Config("git.max-patch-bytes")
    @ConfigDescription("Maximum unified diff patch size in bytes for diffs.patch before truncation")
    public GitConfig setMaxPatchBytes(DataSize maxPatchBytes)
    {
        this.maxPatchBytes = maxPatchBytes;
        return this;
    }

    static void validateSchemaName(String schemaName)
    {
        checkArgument(SCHEMA_NAME.matcher(schemaName).matches(),
                "Invalid schema name, it can contain only lowercase letters, digits and underscores: %s",
                schemaName);
        checkArgument(!RESERVED_SCHEMA_NAMES.contains(schemaName),
                "Reserved schema name cannot be used: %s",
                schemaName);
    }

    static String sanitizeUrl(URI url)
    {
        if ("file".equalsIgnoreCase(url.getScheme())) {
            if (url.getRawUserInfo() == null && url.getRawQuery() == null && url.getRawFragment() == null) {
                return url.toString();
            }
            return redactEntry(url.toString());
        }
        if (url.getHost() == null) {
            return redactEntry(url.toString());
        }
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

    private void invalidateCache()
    {
        this.cachedSpecs = null;
    }

    private SnapshotResult loadSnapshot()
    {
        SnapshotResult existing = cachedSpecs;
        if (existing != null) {
            return existing;
        }
        synchronized (this) {
            if (cachedSpecs != null) {
                return cachedSpecs;
            }
            try {
                RepositoryCredentials defaultCredentials = buildCatalogCredentials();
                Map<String, RepositorySpec> result = new LinkedHashMap<>();
                Map<String, RepositoryCredentials> profiles = ImmutableMap.of();
                Map<String, List<String>> profileAllowedPrefixes = ImmutableMap.of();
                if (url != null) {
                    result.put(DEFAULT_SCHEMA, buildInlineSpec(DEFAULT_SCHEMA, url, defaultCredentials));
                }
                for (Map.Entry<String, URI> entry : repositories.entrySet()) {
                    result.put(entry.getKey(), buildInlineSpec(entry.getKey(), entry.getValue(), defaultCredentials));
                }
                if (repositoriesFile != null) {
                    RepositoriesConfigFile.LoadedConfig loaded = RepositoriesConfigFile.loadWithProfiles(
                            repositoriesFile.toPath(),
                            this,
                            defaultCredentials);
                    profiles = loaded.profiles();
                    profileAllowedPrefixes = loaded.profileAllowedUrlPrefixes();
                    for (Map.Entry<String, RepositorySpec> entry : loaded.specs().entrySet()) {
                        checkArgument(!result.containsKey(entry.getKey()),
                                "Duplicate schema '%s' defined in git.repositories-file and git.url/git.repositories",
                                entry.getKey());
                        result.put(entry.getKey(), entry.getValue());
                    }
                }
                cachedSpecs = new SnapshotResult(
                        ImmutableMap.copyOf(result),
                        ImmutableMap.copyOf(profiles),
                        ImmutableMap.copyOf(profileAllowedPrefixes),
                        defaultCredentials,
                        null);
            }
            catch (RuntimeException e) {
                cachedSpecs = new SnapshotResult(null, ImmutableMap.of(), ImmutableMap.of(), RepositoryCredentials.EMPTY, e);
            }
            return cachedSpecs;
        }
    }

    private Optional<Map<String, RepositorySpec>> tryLoadSpecs()
    {
        SnapshotResult result = loadSnapshot();
        return Optional.ofNullable(result.specs());
    }

    private boolean isCatalogCredentialsStructurallyValid()
    {
        return isUsernameSetWithPassword()
                && isSshPrivateKeySingleSource()
                && isHttpProxyHostAndPortConsistent()
                && isHttpProxyCredentialsValid()
                && isHttpTruststorePasswordValid();
    }

    private RepositorySpec buildInlineSpec(String schemaName, URI repositoryUrl, RepositoryCredentials defaultCredentials)
    {
        return RepositorySpec.builder(schemaName, repositoryUrl)
                .setMode(cloneMode == null ? RepositoryMode.REMOTE_CLONE : cloneMode)
                .setFetchInterval(fetchInterval == null ? new Duration(1, MINUTES) : fetchInterval)
                .setFetchRefspecs(fetchRefspecs == null || fetchRefspecs.isEmpty() ? DEFAULT_FETCH_REFSPECS : fetchRefspecs)
                .setCloneDepth(cloneDepth == null ? OptionalInt.empty() : OptionalInt.of(cloneDepth))
                .setFilter(Optional.ofNullable(filter))
                .setWritable(writable)
                .setProtectedBranches(protectedBranches == null ? List.of() : protectedBranches)
                .setCredentials(defaultCredentials)
                .build();
    }

    private RepositoryCredentials buildCatalogCredentials()
    {
        return RepositoryCredentials.builder()
                .setUsername(Optional.ofNullable(username).filter(value -> !value.isEmpty()))
                .setPassword(Optional.ofNullable(password).filter(value -> !value.isEmpty()))
                .setSshPrivateKeyPath(Optional.ofNullable(sshPrivateKeyPath).map(File::toPath))
                .setSshPrivateKey(Optional.ofNullable(sshPrivateKey).filter(value -> !value.isEmpty()))
                .setSshPassphrase(Optional.ofNullable(sshPassphrase).filter(value -> !value.isEmpty()))
                .setSshKnownHostsPath(Optional.ofNullable(sshKnownHostsPath).map(File::toPath))
                .setSshStrictHostKeyChecking(sshStrictHostKeyChecking)
                .setHttpSslVerify(httpSslVerify)
                .setHttpSslTruststorePath(Optional.ofNullable(httpSslTruststorePath).map(File::toPath))
                .setHttpSslTruststorePassword(Optional.ofNullable(httpSslTruststorePassword).filter(value -> !value.isEmpty()))
                .setHttpProxyHost(Optional.ofNullable(httpProxyHost).filter(value -> !value.isEmpty()))
                .setHttpProxyPort(httpProxyPort == null ? OptionalInt.empty() : OptionalInt.of(httpProxyPort))
                .setHttpProxyUsername(Optional.ofNullable(httpProxyUsername).filter(value -> !value.isEmpty()))
                .setHttpProxyPassword(Optional.ofNullable(httpProxyPassword).filter(value -> !value.isEmpty()))
                .build();
    }

    private static boolean isValidGlobPattern(String pattern)
    {
        if (pattern == null || pattern.isBlank()) {
            return false;
        }
        try {
            GlobMatcher.compile(pattern);
            return true;
        }
        catch (RuntimeException _) {
            return false;
        }
    }

    private static boolean isValidFilterSpec(String filterSpec)
    {
        try {
            FilterSpec.fromFilterLine(RepositorySpec.normalizeFilterSpec(filterSpec));
            return true;
        }
        catch (PackProtocolException | IllegalArgumentException _) {
            return false;
        }
    }

    private static boolean isValidRefSpec(String refSpecString)
    {
        try {
            RefSpec refSpec = new RefSpec(refSpecString);
            String destination = refSpec.getDestination();
            if (refSpec.getSource() == null || destination == null) {
                return false;
            }
            return !overlapsPendingNamespace(refSpec, destination);
        }
        catch (IllegalArgumentException _) {
            return false;
        }
    }

    private static boolean overlapsPendingNamespace(RefSpec refSpec, String destination)
    {
        if (destination.startsWith(GitWriteGuard.PENDING_REF_PREFIX) || destination.equals("refs/trino-pending")) {
            return true;
        }
        if (!refSpec.isWildcard()) {
            return false;
        }
        if (refSpec.matchDestination(GitWriteGuard.PENDING_REF_PREFIX + "refs/heads/main")
                || refSpec.matchDestination("refs/trino-pending")) {
            return true;
        }
        int star = destination.indexOf('*');
        if (star < 0) {
            return false;
        }
        String prefix = destination.substring(0, star);
        return GitWriteGuard.PENDING_REF_PREFIX.startsWith(prefix) || prefix.startsWith(GitWriteGuard.PENDING_REF_PREFIX);
    }

    static String redactEntry(String entry)
    {
        int fragmentIndex = entry.indexOf('#');
        String withoutFragment = fragmentIndex >= 0 ? entry.substring(0, fragmentIndex) : entry;
        int queryIndex = withoutFragment.indexOf('?');
        String withoutQuery = queryIndex >= 0 ? withoutFragment.substring(0, queryIndex) : withoutFragment;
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

    private static boolean isValidAndWithoutCredentials(URI url)
    {
        if (url.isOpaque() || url.getScheme() == null) {
            return false;
        }
        if (hasSensitiveQueryParameter(url.getRawQuery())) {
            return false;
        }
        if ("file".equalsIgnoreCase(url.getScheme())) {
            String authority = url.getRawAuthority();
            return url.getRawUserInfo() == null
                    && url.getRawQuery() == null
                    && url.getRawFragment() == null
                    && (authority == null || authority.isEmpty());
        }
        // network URIs must have a valid server-based authority (non-null host) so registry-based URIs cannot hide userinfo
        if (url.getHost() == null || url.getHost().isEmpty()) {
            return false;
        }
        String rawAuthority = url.getRawAuthority();
        if (url.getRawUserInfo() == null) {
            return rawAuthority == null || !rawAuthority.contains("@");
        }
        // usernames in SSH URLs, like ssh://git@example.com/repo.git, are not secret
        return "ssh".equalsIgnoreCase(url.getScheme()) && !url.getRawUserInfo().contains(":");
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

    private record SnapshotResult(
            Map<String, RepositorySpec> specs,
            Map<String, RepositoryCredentials> profiles,
            Map<String, List<String>> profileAllowedUrlPrefixes,
            RepositoryCredentials defaultCredentials,
            RuntimeException error) {}
}
