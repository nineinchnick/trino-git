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

import com.google.common.collect.ImmutableList;
import com.google.common.hash.Hasher;
import com.google.common.hash.Hashing;
import io.airlift.units.Duration;

import java.net.URI;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static com.google.common.base.Preconditions.checkArgument;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.Locale.ENGLISH;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.MINUTES;

public final class RepositorySpec
{
    public static final List<String> DEFAULT_FETCH_REFSPECS = List.of(
            "+refs/heads/*:refs/heads/*",
            "+refs/tags/*:refs/tags/*");
    public static final List<String> DEFAULT_PROTECTED_BRANCHES = List.of(
            "main",
            "master",
            "release/*");

    private static final Pattern BLOB_LIMIT_WITH_UNIT = Pattern.compile("blob:limit=([0-9]+)([kmg])", Pattern.CASE_INSENSITIVE);

    private final String schemaName;
    private final URI url;
    private final RepositoryMode mode;
    private final Duration fetchInterval;
    private final List<String> fetchRefspecs;
    private final OptionalInt cloneDepth;
    private final Optional<String> filter;
    private final boolean writable;
    private final List<String> protectedBranches;
    private final RepositoryCredentials credentials;
    private final Optional<String> credentialProfileName;
    private final boolean managed;
    private final Optional<String> defaultBranch;
    private final String registrationId;

    private RepositorySpec(Builder builder)
    {
        this.schemaName = requireNonNull(builder.schemaName, "schemaName is null");
        this.url = requireNonNull(builder.url, "url is null");
        this.mode = requireNonNull(builder.mode, "mode is null");
        this.fetchInterval = requireNonNull(builder.fetchInterval, "fetchInterval is null");
        this.fetchRefspecs = ImmutableList.copyOf(requireNonNull(builder.fetchRefspecs, "fetchRefspecs is null"));
        this.cloneDepth = requireNonNull(builder.cloneDepth, "cloneDepth is null");
        this.filter = requireNonNull(builder.filter, "filter is null").map(RepositorySpec::normalizeFilterSpec);
        this.writable = builder.writable;
        this.protectedBranches = ImmutableList.copyOf(requireNonNull(builder.protectedBranches, "protectedBranches is null"));
        this.credentials = requireNonNull(builder.credentials, "credentials is null");
        this.credentialProfileName = requireNonNull(builder.credentialProfileName, "credentialProfileName is null");
        this.managed = builder.managed;
        this.defaultBranch = requireNonNull(builder.defaultBranch, "defaultBranch is null");

        checkArgument(!fetchRefspecs.isEmpty(), "fetchRefspecs must not be empty");
        if (cloneDepth.isPresent()) {
            checkArgument(cloneDepth.orElseThrow() >= 1, "cloneDepth must be at least 1: %s", cloneDepth.orElseThrow());
        }
        this.registrationId = builder.registrationId != null ? builder.registrationId : "static:" + repositoryKey();
    }

    public static Builder builder(String schemaName, URI url)
    {
        return new Builder(schemaName, url);
    }

    public String schemaName()
    {
        return schemaName;
    }

    public URI url()
    {
        return url;
    }

    public RepositoryMode mode()
    {
        return mode;
    }

    public Duration fetchInterval()
    {
        return fetchInterval;
    }

    public List<String> fetchRefspecs()
    {
        return fetchRefspecs;
    }

    public OptionalInt cloneDepth()
    {
        return cloneDepth;
    }

    public Optional<String> filter()
    {
        return filter;
    }

    public boolean writable()
    {
        return writable;
    }

    public List<String> protectedBranches()
    {
        return protectedBranches;
    }

    public RepositoryCredentials credentials()
    {
        return credentials;
    }

    public Optional<String> credentialProfileName()
    {
        return credentialProfileName;
    }

    public boolean managed()
    {
        return managed;
    }

    public Optional<String> defaultBranch()
    {
        return defaultBranch;
    }

    public String registrationId()
    {
        return registrationId;
    }

    public DynamicRepositorySpec toDynamicSplitSpec()
    {
        return DynamicRepositorySpec.builder(schemaName, url.toString(), mode)
                .setRegistrationId(registrationId)
                .setCredentialProfileName(credentialProfileName)
                .setFetchRefspecs(fetchRefspecs)
                .setFetchIntervalMillis(fetchInterval.toMillis())
                .setCloneDepth(cloneDepth)
                .setFilter(filter)
                .setManaged(managed)
                .build();
    }

    /**
     * Normalizes Git size suffixes (k/m/g) in blob:limit specs to raw byte counts expected by JGit's FilterSpec.
     */
    static String normalizeFilterSpec(String rawFilter)
    {
        String trimmed = rawFilter.strip();
        Matcher matcher = BLOB_LIMIT_WITH_UNIT.matcher(trimmed);
        if (!matcher.matches()) {
            return trimmed;
        }
        long value;
        try {
            value = Long.parseLong(matcher.group(1));
        }
        catch (NumberFormatException _) {
            return trimmed;
        }
        long multiplier = switch (matcher.group(2).toLowerCase(ENGLISH)) {
            case "k" -> 1024L;
            case "m" -> 1024L * 1024L;
            case "g" -> 1024L * 1024L * 1024L;
            default -> 1L;
        };
        try {
            return "blob:limit=" + Math.multiplyExact(value, multiplier);
        }
        catch (ArithmeticException _) {
            return trimmed;
        }
    }

    /**
     * Stable key identifying the underlying repository storage instance. Preserves sha256(url) for standard
     * anonymous remote_clone specs with default settings, and isolates distinct modes, partial-clone options,
     * refspecs, and credential/transport identities so incompatible clones never collide on disk or leak credentials.
     */
    public String repositoryKey()
    {
        if (mode == RepositoryMode.REMOTE_CLONE
                && fetchRefspecs.equals(DEFAULT_FETCH_REFSPECS)
                && cloneDepth.isEmpty()
                && filter.isEmpty()
                && credentials.equals(RepositoryCredentials.EMPTY)) {
            return Hashing.sha256().hashString(url.toString(), UTF_8).toString();
        }
        Hasher hasher = Hashing.sha256().newHasher();
        hasher.putString(url.toString(), UTF_8);
        hasher.putByte((byte) 0);
        hasher.putString(mode.configValue(), UTF_8);
        hasher.putByte((byte) 0);
        for (String refspec : fetchRefspecs) {
            hasher.putString(refspec, UTF_8);
            hasher.putByte((byte) 0);
        }
        hasher.putInt(cloneDepth.orElse(-1));
        hasher.putString(filter.orElse(""), UTF_8);
        hasher.putByte((byte) 0);
        hasher.putString(credentials.identityFingerprint(), UTF_8);
        return hasher.hash().toString();
    }

    @Override
    public boolean equals(Object o)
    {
        if (this == o) {
            return true;
        }
        if (!(o instanceof RepositorySpec that)) {
            return false;
        }
        return writable == that.writable
                && managed == that.managed
                && schemaName.equals(that.schemaName)
                && url.equals(that.url)
                && mode == that.mode
                && fetchInterval.equals(that.fetchInterval)
                && fetchRefspecs.equals(that.fetchRefspecs)
                && cloneDepth.equals(that.cloneDepth)
                && filter.equals(that.filter)
                && protectedBranches.equals(that.protectedBranches)
                && credentials.equals(that.credentials)
                && credentialProfileName.equals(that.credentialProfileName)
                && defaultBranch.equals(that.defaultBranch)
                && registrationId.equals(that.registrationId);
    }

    @Override
    public int hashCode()
    {
        return Objects.hash(
                schemaName,
                url,
                mode,
                fetchInterval,
                fetchRefspecs,
                cloneDepth,
                filter,
                writable,
                protectedBranches,
                credentials,
                credentialProfileName,
                managed,
                defaultBranch,
                registrationId);
    }

    @Override
    public String toString()
    {
        return "RepositorySpec{"
                + "schemaName=" + schemaName
                + ", url=" + GitConfig.sanitizeUrl(url)
                + ", mode=" + mode.configValue()
                + ", fetchInterval=" + fetchInterval
                + ", cloneDepth=" + cloneDepth
                + ", filter=" + filter
                + ", writable=" + writable
                + '}';
    }

    public static final class Builder
    {
        private final String schemaName;
        private final URI url;
        private RepositoryMode mode = RepositoryMode.REMOTE_CLONE;
        private Duration fetchInterval = new Duration(1, MINUTES);
        private List<String> fetchRefspecs = DEFAULT_FETCH_REFSPECS;
        private OptionalInt cloneDepth = OptionalInt.empty();
        private Optional<String> filter = Optional.empty();
        private boolean writable;
        private List<String> protectedBranches = DEFAULT_PROTECTED_BRANCHES;
        private RepositoryCredentials credentials = RepositoryCredentials.EMPTY;
        private Optional<String> credentialProfileName = Optional.empty();
        private boolean managed;
        private Optional<String> defaultBranch = Optional.empty();
        private String registrationId;

        private Builder(String schemaName, URI url)
        {
            this.schemaName = requireNonNull(schemaName, "schemaName is null");
            this.url = requireNonNull(url, "url is null");
        }

        public Builder setMode(RepositoryMode mode)
        {
            this.mode = requireNonNull(mode, "mode is null");
            return this;
        }

        public Builder setFetchInterval(Duration fetchInterval)
        {
            this.fetchInterval = requireNonNull(fetchInterval, "fetchInterval is null");
            return this;
        }

        public Builder setFetchRefspecs(List<String> fetchRefspecs)
        {
            this.fetchRefspecs = requireNonNull(fetchRefspecs, "fetchRefspecs is null");
            return this;
        }

        public Builder setCloneDepth(OptionalInt cloneDepth)
        {
            this.cloneDepth = requireNonNull(cloneDepth, "cloneDepth is null");
            return this;
        }

        public Builder setFilter(Optional<String> filter)
        {
            this.filter = requireNonNull(filter, "filter is null");
            return this;
        }

        public Builder setWritable(boolean writable)
        {
            this.writable = writable;
            return this;
        }

        public Builder setProtectedBranches(List<String> protectedBranches)
        {
            this.protectedBranches = requireNonNull(protectedBranches, "protectedBranches is null");
            return this;
        }

        public Builder setCredentials(RepositoryCredentials credentials)
        {
            this.credentials = requireNonNull(credentials, "credentials is null");
            return this;
        }

        public Builder setCredentialProfileName(Optional<String> credentialProfileName)
        {
            this.credentialProfileName = requireNonNull(credentialProfileName, "credentialProfileName is null");
            return this;
        }

        public Builder setManaged(boolean managed)
        {
            this.managed = managed;
            return this;
        }

        public Builder setDefaultBranch(Optional<String> defaultBranch)
        {
            this.defaultBranch = requireNonNull(defaultBranch, "defaultBranch is null");
            return this;
        }

        public Builder setRegistrationId(String registrationId)
        {
            this.registrationId = requireNonNull(registrationId, "registrationId is null");
            return this;
        }

        public RepositorySpec build()
        {
            return new RepositorySpec(this);
        }
    }
}
