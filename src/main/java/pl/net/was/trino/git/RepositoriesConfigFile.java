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

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.core.StreamReadFeature;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.google.common.collect.ImmutableMap;
import io.airlift.json.JsonMapperProvider;
import io.airlift.units.Duration;

import java.io.IOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.function.Function;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static com.google.common.base.Preconditions.checkArgument;
import static java.util.Objects.requireNonNullElse;

final class RepositoriesConfigFile
{
    private static final JsonMapper STRICT_MAPPER = new JsonMapperProvider().get().rebuild()
            .enable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
            .enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
            .build();
    private static final Pattern ENV_PLACEHOLDER = Pattern.compile("\\$\\{ENV:([A-Za-z_][A-Za-z0-9_]*)\\}");
    private static final String ANONYMOUS_PROFILE = "none";

    private RepositoriesConfigFile() {}

    record LoadedConfig(
            Map<String, RepositorySpec> specs,
            Map<String, RepositoryCredentials> profiles,
            Map<String, List<String>> profileAllowedUrlPrefixes) {}

    static Map<String, RepositorySpec> load(
            Path file,
            GitConfig defaults,
            RepositoryCredentials defaultCredentials)
    {
        return loadWithProfiles(file, defaults, defaultCredentials, System::getenv).specs();
    }

    static Map<String, RepositorySpec> load(
            Path file,
            GitConfig defaults,
            RepositoryCredentials defaultCredentials,
            Function<String, String> envLookup)
    {
        return loadWithProfiles(file, defaults, defaultCredentials, envLookup).specs();
    }

    static LoadedConfig loadWithProfiles(
            Path file,
            GitConfig defaults,
            RepositoryCredentials defaultCredentials)
    {
        return loadWithProfiles(file, defaults, defaultCredentials, System::getenv);
    }

    static LoadedConfig loadWithProfiles(
            Path file,
            GitConfig defaults,
            RepositoryCredentials defaultCredentials,
            Function<String, String> envLookup)
    {
        String json;
        try {
            json = Files.readString(file);
        }
        catch (IOException e) {
            throw new IllegalArgumentException("Failed to read git.repositories-file: " + file, e);
        }
        ConfigDocument document;
        try {
            document = STRICT_MAPPER.readValue(json, ConfigDocument.class);
        }
        catch (IOException e) {
            throw new IllegalArgumentException("Invalid JSON in git.repositories-file " + file + ": " + e.getMessage(), e);
        }
        checkArgument(document != null, "git.repositories-file must contain a JSON object: %s", file);

        ImmutableMap.Builder<String, RepositoryCredentials> profilesBuilder = ImmutableMap.builder();
        ImmutableMap.Builder<String, List<String>> allowedPrefixesBuilder = ImmutableMap.builder();
        for (Map.Entry<String, CredentialProfile> entry : document.credentials().entrySet()) {
            String profileName = entry.getKey();
            checkArgument(!profileName.isBlank() && !ANONYMOUS_PROFILE.equalsIgnoreCase(profileName),
                    "Invalid credential profile name: %s",
                    profileName);
            CredentialProfile profile = entry.getValue();
            profilesBuilder.put(profileName, toCredentials(profile, envLookup));
            List<String> prefixes = profile.allowedUrlPrefixes();
            if (prefixes != null) {
                for (String prefix : prefixes) {
                    checkArgument(prefix != null && !prefix.isBlank(),
                            "Credential profile '%s' allowedUrlPrefixes must not contain null or blank entries",
                            profileName);
                }
                allowedPrefixesBuilder.put(profileName, prefixes.stream()
                        .map(prefix -> resolveEnv(prefix, envLookup).strip())
                        .toList());
            }
            else {
                allowedPrefixesBuilder.put(profileName, List.of());
            }
        }
        Map<String, RepositoryCredentials> profiles = profilesBuilder.buildOrThrow();
        Map<String, List<String>> allowedPrefixes = allowedPrefixesBuilder.buildOrThrow();

        ImmutableMap.Builder<String, RepositorySpec> specs = ImmutableMap.builder();
        for (Map.Entry<String, RepositoryEntry> entry : document.repositories().entrySet()) {
            String schemaName = entry.getKey();
            GitConfig.validateSchemaName(schemaName);
            RepositoryEntry repo = entry.getValue();
            checkArgument(repo != null && repo.url() != null && !repo.url().isBlank(),
                    "Repository %s must specify url",
                    schemaName);

            URI url = URI.create(resolveEnv(repo.url(), envLookup).strip());
            RepositoryMode mode = repo.mode() == null
                    ? defaults.getCloneMode()
                    : RepositoryMode.fromConfigValue(repo.mode());
            Duration fetchInterval = repo.fetchInterval() == null
                    ? defaults.getFetchInterval()
                    : Duration.valueOf(repo.fetchInterval());
            List<String> fetchRefspecs = repo.fetchRefspecs() == null
                    ? defaults.getFetchRefspecs()
                    : repo.fetchRefspecs();
            // only partial_clone entries inherit catalog-level cloneDepth/filter defaults
            OptionalInt cloneDepth;
            if (repo.cloneDepth() != null) {
                cloneDepth = OptionalInt.of(repo.cloneDepth());
            }
            else if (mode == RepositoryMode.PARTIAL_CLONE) {
                cloneDepth = defaults.getCloneDepth().map(OptionalInt::of).orElse(OptionalInt.empty());
            }
            else {
                cloneDepth = OptionalInt.empty();
            }
            Optional<String> filter;
            if (repo.filter() != null) {
                filter = Optional.of(repo.filter().strip()).filter(value -> !value.isEmpty());
            }
            else if (mode == RepositoryMode.PARTIAL_CLONE) {
                filter = defaults.getFilter();
            }
            else {
                filter = Optional.empty();
            }
            boolean writable = repo.writable() == null ? defaults.isWritable() : repo.writable();
            List<String> protectedBranches;
            if (repo.protectedBranches() == null) {
                protectedBranches = defaults.getProtectedBranches();
            }
            else {
                for (String pattern : repo.protectedBranches()) {
                    checkArgument(pattern != null && !pattern.isBlank(),
                            "Repository %s protectedBranches must not contain null or blank patterns",
                            schemaName);
                }
                protectedBranches = repo.protectedBranches().stream()
                        .map(String::strip)
                        .toList();
            }

            RepositoryCredentials credentials;
            Optional<String> credentialProfileName;
            if (repo.credentials() == null) {
                credentials = defaultCredentials;
                credentialProfileName = Optional.empty();
            }
            else if (ANONYMOUS_PROFILE.equalsIgnoreCase(repo.credentials())) {
                credentials = RepositoryCredentials.EMPTY;
                credentialProfileName = Optional.of(ANONYMOUS_PROFILE);
            }
            else {
                credentials = profiles.get(repo.credentials());
                checkArgument(credentials != null, "Unknown credentials profile '%s' referenced by repository '%s'", repo.credentials(), schemaName);
                credentialProfileName = Optional.of(repo.credentials());
            }

            specs.put(schemaName, RepositorySpec.builder(schemaName, url)
                    .setMode(mode)
                    .setFetchInterval(fetchInterval)
                    .setFetchRefspecs(fetchRefspecs)
                    .setCloneDepth(cloneDepth)
                    .setFilter(filter)
                    .setWritable(writable)
                    .setProtectedBranches(protectedBranches)
                    .setCredentials(credentials)
                    .setCredentialProfileName(credentialProfileName)
                    .build());
        }
        return new LoadedConfig(specs.buildOrThrow(), profiles, allowedPrefixes);
    }

    private static RepositoryCredentials toCredentials(CredentialProfile profile, Function<String, String> envLookup)
    {
        checkArgument(profile != null, "Credential profile must not be null");
        return RepositoryCredentials.builder()
                .setUsername(optionalString(profile.username(), envLookup))
                .setPassword(optionalString(profile.password(), envLookup))
                .setSshPrivateKeyPath(optionalPath(profile.sshPrivateKeyPath(), envLookup))
                .setSshPrivateKey(optionalString(profile.sshPrivateKey(), envLookup))
                .setSshPassphrase(optionalString(profile.sshPassphrase(), envLookup))
                .setSshKnownHostsPath(optionalPath(profile.sshKnownHostsPath(), envLookup))
                .setSshStrictHostKeyChecking(requireNonNullElse(profile.sshStrictHostKeyChecking(), true))
                .setHttpSslVerify(requireNonNullElse(profile.httpSslVerify(), true))
                .setHttpSslTruststorePath(optionalPath(profile.httpSslTruststorePath(), envLookup))
                .setHttpSslTruststorePassword(optionalString(profile.httpSslTruststorePassword(), envLookup))
                .setHttpProxyHost(optionalString(profile.httpProxyHost(), envLookup))
                .setHttpProxyPort(profile.httpProxyPort() == null ? OptionalInt.empty() : OptionalInt.of(profile.httpProxyPort()))
                .setHttpProxyUsername(optionalString(profile.httpProxyUsername(), envLookup))
                .setHttpProxyPassword(optionalString(profile.httpProxyPassword(), envLookup))
                .build();
    }

    private static Optional<String> optionalString(String raw, Function<String, String> envLookup)
    {
        if (raw == null) {
            return Optional.empty();
        }
        String resolved = resolveEnv(raw, envLookup);
        return resolved.isEmpty() ? Optional.empty() : Optional.of(resolved);
    }

    private static Optional<Path> optionalPath(String raw, Function<String, String> envLookup)
    {
        return optionalString(raw, envLookup).map(Path::of);
    }

    static String resolveEnv(String value, Function<String, String> envLookup)
    {
        Matcher matcher = ENV_PLACEHOLDER.matcher(value);
        if (!matcher.find()) {
            return value;
        }
        StringBuilder result = new StringBuilder();
        do {
            String variable = matcher.group(1);
            String replacement = envLookup.apply(variable);
            checkArgument(replacement != null, "Environment variable '%s' referenced in git.repositories-file is not set", variable);
            matcher.appendReplacement(result, Matcher.quoteReplacement(replacement));
        }
        while (matcher.find());
        matcher.appendTail(result);
        return result.toString();
    }

    static final class ConfigDocument
    {
        private final Map<String, CredentialProfile> credentials;
        private final Map<String, RepositoryEntry> repositories;

        @JsonCreator
        ConfigDocument(
                @JsonProperty("credentials") Map<String, CredentialProfile> credentials,
                @JsonProperty("repositories") Map<String, RepositoryEntry> repositories)
        {
            this.credentials = credentials == null ? Map.of() : credentials;
            this.repositories = repositories == null ? Map.of() : repositories;
        }

        public Map<String, CredentialProfile> credentials()
        {
            return credentials;
        }

        public Map<String, RepositoryEntry> repositories()
        {
            return repositories;
        }
    }

    static final class CredentialProfile
    {
        private final String username;
        private final String password;
        private final String sshPrivateKeyPath;
        private final String sshPrivateKey;
        private final String sshPassphrase;
        private final String sshKnownHostsPath;
        private final Boolean sshStrictHostKeyChecking;
        private final Boolean httpSslVerify;
        private final String httpSslTruststorePath;
        private final String httpSslTruststorePassword;
        private final String httpProxyHost;
        private final Integer httpProxyPort;
        private final String httpProxyUsername;
        private final String httpProxyPassword;
        private final List<String> allowedUrlPrefixes;

        @JsonCreator
        CredentialProfile(
                @JsonProperty("username") String username,
                @JsonProperty("password") String password,
                @JsonProperty("sshPrivateKeyPath") String sshPrivateKeyPath,
                @JsonProperty("sshPrivateKey") String sshPrivateKey,
                @JsonProperty("sshPassphrase") String sshPassphrase,
                @JsonProperty("sshKnownHostsPath") String sshKnownHostsPath,
                @JsonProperty("sshStrictHostKeyChecking") Boolean sshStrictHostKeyChecking,
                @JsonProperty("httpSslVerify") Boolean httpSslVerify,
                @JsonProperty("httpSslTruststorePath") String httpSslTruststorePath,
                @JsonProperty("httpSslTruststorePassword") String httpSslTruststorePassword,
                @JsonProperty("httpProxyHost") String httpProxyHost,
                @JsonProperty("httpProxyPort") Integer httpProxyPort,
                @JsonProperty("httpProxyUsername") String httpProxyUsername,
                @JsonProperty("httpProxyPassword") String httpProxyPassword,
                @JsonProperty("allowedUrlPrefixes") List<String> allowedUrlPrefixes)
        {
            this.username = username;
            this.password = password;
            this.sshPrivateKeyPath = sshPrivateKeyPath;
            this.sshPrivateKey = sshPrivateKey;
            this.sshPassphrase = sshPassphrase;
            this.sshKnownHostsPath = sshKnownHostsPath;
            this.sshStrictHostKeyChecking = sshStrictHostKeyChecking;
            this.httpSslVerify = httpSslVerify;
            this.httpSslTruststorePath = httpSslTruststorePath;
            this.httpSslTruststorePassword = httpSslTruststorePassword;
            this.httpProxyHost = httpProxyHost;
            this.httpProxyPort = httpProxyPort;
            this.httpProxyUsername = httpProxyUsername;
            this.httpProxyPassword = httpProxyPassword;
            this.allowedUrlPrefixes = allowedUrlPrefixes;
        }

        public String username()
        {
            return username;
        }

        public String password()
        {
            return password;
        }

        public String sshPrivateKeyPath()
        {
            return sshPrivateKeyPath;
        }

        public String sshPrivateKey()
        {
            return sshPrivateKey;
        }

        public String sshPassphrase()
        {
            return sshPassphrase;
        }

        public String sshKnownHostsPath()
        {
            return sshKnownHostsPath;
        }

        public Boolean sshStrictHostKeyChecking()
        {
            return sshStrictHostKeyChecking;
        }

        public Boolean httpSslVerify()
        {
            return httpSslVerify;
        }

        public String httpSslTruststorePath()
        {
            return httpSslTruststorePath;
        }

        public String httpSslTruststorePassword()
        {
            return httpSslTruststorePassword;
        }

        public String httpProxyHost()
        {
            return httpProxyHost;
        }

        public Integer httpProxyPort()
        {
            return httpProxyPort;
        }

        public String httpProxyUsername()
        {
            return httpProxyUsername;
        }

        public String httpProxyPassword()
        {
            return httpProxyPassword;
        }

        public List<String> allowedUrlPrefixes()
        {
            return allowedUrlPrefixes;
        }
    }

    static final class RepositoryEntry
    {
        private final String url;
        private final String credentials;
        private final String mode;
        private final String fetchInterval;
        private final List<String> fetchRefspecs;
        private final Integer cloneDepth;
        private final String filter;
        private final Boolean writable;
        private final List<String> protectedBranches;

        @JsonCreator
        RepositoryEntry(
                @JsonProperty("url") String url,
                @JsonProperty("credentials") String credentials,
                @JsonProperty("mode") String mode,
                @JsonProperty("fetchInterval") String fetchInterval,
                @JsonProperty("fetchRefspecs") List<String> fetchRefspecs,
                @JsonProperty("cloneDepth") Integer cloneDepth,
                @JsonProperty("filter") String filter,
                @JsonProperty("writable") Boolean writable,
                @JsonProperty("protectedBranches") List<String> protectedBranches)
        {
            this.url = url;
            this.credentials = credentials;
            this.mode = mode;
            this.fetchInterval = fetchInterval;
            this.fetchRefspecs = fetchRefspecs;
            this.cloneDepth = cloneDepth;
            this.filter = filter;
            this.writable = writable;
            this.protectedBranches = protectedBranches;
        }

        public String url()
        {
            return url;
        }

        public String credentials()
        {
            return credentials;
        }

        public String mode()
        {
            return mode;
        }

        public String fetchInterval()
        {
            return fetchInterval;
        }

        public List<String> fetchRefspecs()
        {
            return fetchRefspecs;
        }

        public Integer cloneDepth()
        {
            return cloneDepth;
        }

        public String filter()
        {
            return filter;
        }

        public Boolean writable()
        {
            return writable;
        }

        public List<String> protectedBranches()
        {
            return protectedBranches;
        }
    }
}
