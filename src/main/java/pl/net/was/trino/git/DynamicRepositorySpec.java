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
import com.google.common.collect.ImmutableList;
import io.airlift.slice.SizeOf;

import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalInt;

import static com.google.common.base.Preconditions.checkArgument;
import static io.airlift.slice.SizeOf.estimatedSizeOf;
import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.SizeOf.sizeOf;
import static java.util.Objects.requireNonNull;

/**
 * Non-secret repository descriptor carried in {@link GitSplit} so workers can open dynamically created
 * repository schemas without coordinator RPCs and without placing secrets in splits.
 */
public final class DynamicRepositorySpec
{
    private static final int INSTANCE_SIZE = instanceSize(DynamicRepositorySpec.class);

    private final String registrationId;
    private final String schemaName;
    private final String url;
    private final RepositoryMode mode;
    private final Optional<String> credentialProfileName;
    private final List<String> fetchRefspecs;
    private final long fetchIntervalMillis;
    private final OptionalInt cloneDepth;
    private final Optional<String> filter;
    private final boolean managed;

    @JsonCreator
    DynamicRepositorySpec(
            @JsonProperty("registrationId") String registrationId,
            @JsonProperty("schemaName") String schemaName,
            @JsonProperty("url") String url,
            @JsonProperty("mode") RepositoryMode mode,
            @JsonProperty("credentialProfileName") Optional<String> credentialProfileName,
            @JsonProperty("fetchRefspecs") List<String> fetchRefspecs,
            @JsonProperty("fetchIntervalMillis") long fetchIntervalMillis,
            @JsonProperty("cloneDepth") OptionalInt cloneDepth,
            @JsonProperty("filter") Optional<String> filter,
            @JsonProperty("managed") boolean managed)
    {
        this.schemaName = requireNonNull(schemaName, "schemaName is null");
        this.url = requireNonNull(url, "url is null");
        this.mode = requireNonNull(mode, "mode is null");
        this.registrationId = registrationId != null && !registrationId.isBlank()
                ? registrationId
                : schemaName + ":" + url;
        this.credentialProfileName = requireNonNull(credentialProfileName, "credentialProfileName is null");
        this.fetchRefspecs = ImmutableList.copyOf(requireNonNull(fetchRefspecs, "fetchRefspecs is null"));
        this.fetchIntervalMillis = fetchIntervalMillis;
        this.cloneDepth = requireNonNull(cloneDepth, "cloneDepth is null");
        this.filter = requireNonNull(filter, "filter is null");
        this.managed = managed;
        checkArgument(!this.fetchRefspecs.isEmpty(), "fetchRefspecs must not be empty");
        checkArgument(fetchIntervalMillis >= 0, "fetchIntervalMillis must be non-negative");
        if (cloneDepth.isPresent()) {
            checkArgument(cloneDepth.orElseThrow() >= 1, "cloneDepth must be at least 1");
        }
    }

    public static Builder builder(String schemaName, String url, RepositoryMode mode)
    {
        return new Builder(schemaName, url, mode);
    }

    @JsonProperty
    public String registrationId()
    {
        return registrationId;
    }

    @JsonProperty
    public String schemaName()
    {
        return schemaName;
    }

    @JsonProperty
    public String url()
    {
        return url;
    }

    @JsonProperty
    public RepositoryMode mode()
    {
        return mode;
    }

    @JsonProperty
    public Optional<String> credentialProfileName()
    {
        return credentialProfileName;
    }

    @JsonProperty
    public List<String> fetchRefspecs()
    {
        return fetchRefspecs;
    }

    @JsonProperty
    public long fetchIntervalMillis()
    {
        return fetchIntervalMillis;
    }

    @JsonProperty
    public OptionalInt cloneDepth()
    {
        return cloneDepth;
    }

    @JsonProperty
    public Optional<String> filter()
    {
        return filter;
    }

    @JsonProperty
    public boolean managed()
    {
        return managed;
    }

    public long getRetainedSizeInBytes()
    {
        return INSTANCE_SIZE
                + estimatedSizeOf(registrationId)
                + estimatedSizeOf(schemaName)
                + estimatedSizeOf(url)
                + sizeOf(credentialProfileName, SizeOf::estimatedSizeOf)
                + estimatedSizeOf(fetchRefspecs, SizeOf::estimatedSizeOf)
                + sizeOf(filter, SizeOf::estimatedSizeOf);
    }

    @Override
    public boolean equals(Object o)
    {
        if (this == o) {
            return true;
        }
        if (!(o instanceof DynamicRepositorySpec other)) {
            return false;
        }
        return fetchIntervalMillis == other.fetchIntervalMillis
                && managed == other.managed
                && registrationId.equals(other.registrationId)
                && schemaName.equals(other.schemaName)
                && url.equals(other.url)
                && mode == other.mode
                && credentialProfileName.equals(other.credentialProfileName)
                && fetchRefspecs.equals(other.fetchRefspecs)
                && cloneDepth.equals(other.cloneDepth)
                && filter.equals(other.filter);
    }

    @Override
    public int hashCode()
    {
        return Objects.hash(
                registrationId,
                schemaName,
                url,
                mode,
                credentialProfileName,
                fetchRefspecs,
                fetchIntervalMillis,
                cloneDepth,
                filter,
                managed);
    }

    @Override
    public String toString()
    {
        return "DynamicRepositorySpec[registrationId=%s, schemaName=%s, url=%s, mode=%s, credentialProfileName=%s, managed=%s]"
                .formatted(registrationId, schemaName, GitConfig.redactEntry(url), mode, credentialProfileName, managed);
    }

    public static final class Builder
    {
        private final String schemaName;
        private final String url;
        private final RepositoryMode mode;
        private String registrationId;
        private Optional<String> credentialProfileName = Optional.empty();
        private List<String> fetchRefspecs = RepositorySpec.DEFAULT_FETCH_REFSPECS;
        private long fetchIntervalMillis = 60_000L;
        private OptionalInt cloneDepth = OptionalInt.empty();
        private Optional<String> filter = Optional.empty();
        private boolean managed;

        private Builder(String schemaName, String url, RepositoryMode mode)
        {
            this.schemaName = requireNonNull(schemaName, "schemaName is null");
            this.url = requireNonNull(url, "url is null");
            this.mode = requireNonNull(mode, "mode is null");
        }

        public Builder setRegistrationId(String registrationId)
        {
            this.registrationId = requireNonNull(registrationId, "registrationId is null");
            return this;
        }

        public Builder setCredentialProfileName(Optional<String> credentialProfileName)
        {
            this.credentialProfileName = requireNonNull(credentialProfileName, "credentialProfileName is null");
            return this;
        }

        public Builder setFetchRefspecs(List<String> fetchRefspecs)
        {
            this.fetchRefspecs = requireNonNull(fetchRefspecs, "fetchRefspecs is null");
            return this;
        }

        public Builder setFetchIntervalMillis(long fetchIntervalMillis)
        {
            this.fetchIntervalMillis = fetchIntervalMillis;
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

        public Builder setManaged(boolean managed)
        {
            this.managed = managed;
            return this;
        }

        public DynamicRepositorySpec build()
        {
            return new DynamicRepositorySpec(
                    registrationId,
                    schemaName,
                    url,
                    mode,
                    credentialProfileName,
                    fetchRefspecs,
                    fetchIntervalMillis,
                    cloneDepth,
                    filter,
                    managed);
        }
    }
}
