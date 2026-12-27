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
import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.google.common.collect.ImmutableList;
import io.airlift.slice.SizeOf;
import io.trino.spi.HostAddress;
import io.trino.spi.connector.ConnectorSplit;
import io.trino.spi.connector.SchemaTableName;

import java.util.List;
import java.util.Objects;
import java.util.Optional;

import static io.airlift.slice.SizeOf.estimatedSizeOf;
import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.SizeOf.sizeOf;
import static java.util.Objects.requireNonNull;

public final class GitSplit
        implements ConnectorSplit
{
    private static final int INSTANCE_SIZE = instanceSize(GitSplit.class);

    private final SchemaTableName table;
    private final Optional<List<String>> commitIds;
    private final Optional<List<String>> paths;
    private final Optional<List<String>> objectIds;
    private final Snapshot snapshot;
    private final boolean splitAffinity;
    private final Optional<DynamicRepositorySpec> repositorySpec;
    private final List<HostAddress> addresses;

    @JsonCreator
    GitSplit(
            @JsonProperty("table") SchemaTableName table,
            @JsonProperty("commitIds") Optional<List<String>> commitIds,
            @JsonProperty("paths") Optional<List<String>> paths,
            @JsonProperty("objectIds") Optional<List<String>> objectIds,
            @JsonProperty("snapshot") Snapshot snapshot,
            @JsonProperty("splitAffinity") Optional<Boolean> splitAffinity,
            @JsonProperty("repositorySpec") Optional<DynamicRepositorySpec> repositorySpec,
            @JsonProperty("addresses") List<HostAddress> addresses)
    {
        this.table = requireNonNull(table, "table is null");
        this.commitIds = requireNonNull(commitIds, "commitIds is null").map(ImmutableList::copyOf);
        this.paths = requireNonNull(paths, "paths is null").map(ImmutableList::copyOf);
        this.objectIds = (objectIds != null ? objectIds : Optional.<List<String>>empty()).map(ImmutableList::copyOf);
        this.snapshot = requireNonNull(snapshot, "snapshot is null");
        this.splitAffinity = requireNonNull(splitAffinity, "splitAffinity is null").orElse(true);
        this.repositorySpec = repositorySpec != null ? repositorySpec : Optional.empty();
        this.addresses = addresses != null ? ImmutableList.copyOf(addresses) : ImmutableList.of();
    }

    public GitSplit(SchemaTableName table, Optional<List<String>> commitIds, Snapshot snapshot)
    {
        this(table, commitIds, Optional.empty(), Optional.empty(), snapshot, Optional.of(true), Optional.empty(), ImmutableList.of());
    }

    public static Builder builder(SchemaTableName table, Snapshot snapshot)
    {
        return new Builder(table, snapshot);
    }

    @JsonProperty
    public SchemaTableName table()
    {
        return table;
    }

    @JsonProperty
    public Optional<List<String>> commitIds()
    {
        return commitIds;
    }

    @JsonProperty
    public Optional<List<String>> paths()
    {
        return paths;
    }

    @JsonProperty
    public Optional<List<String>> objectIds()
    {
        return objectIds;
    }

    @JsonProperty
    public Snapshot snapshot()
    {
        return snapshot;
    }

    @JsonProperty
    public boolean splitAffinity()
    {
        return splitAffinity;
    }

    @JsonProperty
    public Optional<DynamicRepositorySpec> repositorySpec()
    {
        return repositorySpec;
    }

    @JsonProperty
    @Override
    public List<HostAddress> getAddresses()
    {
        return addresses;
    }

    @JsonIgnore
    @Override
    public boolean isRemotelyAccessible()
    {
        return addresses.isEmpty();
    }

    // only used by the scheduler on the coordinator
    @JsonIgnore
    @Override
    public Optional<String> getAffinityKey()
    {
        if (!splitAffinity || !isRemotelyAccessible()) {
            return Optional.empty();
        }
        // every worker reading a repository needs its own clone, so read it on as few workers as possible
        return Optional.of(table.getSchemaName());
    }

    @Override
    public long getRetainedSizeInBytes()
    {
        return INSTANCE_SIZE
                + table.getRetainedSizeInBytes()
                + sizeOf(commitIds, ids -> estimatedSizeOf(ids, SizeOf::estimatedSizeOf))
                + sizeOf(paths, values -> estimatedSizeOf(values, SizeOf::estimatedSizeOf))
                + sizeOf(objectIds, values -> estimatedSizeOf(values, SizeOf::estimatedSizeOf))
                + snapshot.getRetainedSizeInBytes()
                + sizeOf(repositorySpec, DynamicRepositorySpec::getRetainedSizeInBytes)
                + estimatedSizeOf(addresses, HostAddress::getRetainedSizeInBytes);
    }

    @Override
    public boolean equals(Object o)
    {
        if (this == o) {
            return true;
        }
        if (!(o instanceof GitSplit other)) {
            return false;
        }
        return splitAffinity == other.splitAffinity
                && table.equals(other.table)
                && commitIds.equals(other.commitIds)
                && paths.equals(other.paths)
                && objectIds.equals(other.objectIds)
                && snapshot.equals(other.snapshot)
                && repositorySpec.equals(other.repositorySpec)
                && addresses.equals(other.addresses);
    }

    @Override
    public int hashCode()
    {
        return Objects.hash(table, commitIds, paths, objectIds, snapshot, splitAffinity, repositorySpec, addresses);
    }

    @Override
    public String toString()
    {
        return "GitSplit[table=%s, commitIds=%s, paths=%s, objectIds=%s, snapshot=%s, splitAffinity=%s, repositorySpec=%s, addresses=%s]"
                .formatted(table, commitIds, paths, objectIds, snapshot, splitAffinity, repositorySpec, addresses);
    }

    public static final class Builder
    {
        private final SchemaTableName table;
        private final Snapshot snapshot;
        private Optional<List<String>> commitIds = Optional.empty();
        private Optional<List<String>> paths = Optional.empty();
        private Optional<List<String>> objectIds = Optional.empty();
        private boolean splitAffinity = true;
        private Optional<DynamicRepositorySpec> repositorySpec = Optional.empty();
        private List<HostAddress> addresses = ImmutableList.of();

        private Builder(SchemaTableName table, Snapshot snapshot)
        {
            this.table = requireNonNull(table, "table is null");
            this.snapshot = requireNonNull(snapshot, "snapshot is null");
        }

        public Builder setCommitIds(Optional<List<String>> commitIds)
        {
            this.commitIds = requireNonNull(commitIds, "commitIds is null");
            return this;
        }

        public Builder setPaths(Optional<List<String>> paths)
        {
            this.paths = requireNonNull(paths, "paths is null");
            return this;
        }

        public Builder setObjectIds(Optional<List<String>> objectIds)
        {
            this.objectIds = requireNonNull(objectIds, "objectIds is null");
            return this;
        }

        public Builder setSplitAffinity(boolean splitAffinity)
        {
            this.splitAffinity = splitAffinity;
            return this;
        }

        public Builder setRepositorySpec(Optional<DynamicRepositorySpec> repositorySpec)
        {
            this.repositorySpec = requireNonNull(repositorySpec, "repositorySpec is null");
            return this;
        }

        public Builder setAddresses(List<HostAddress> addresses)
        {
            this.addresses = ImmutableList.copyOf(requireNonNull(addresses, "addresses is null"));
            return this;
        }

        public GitSplit build()
        {
            return new GitSplit(table, commitIds, paths, objectIds, snapshot, Optional.of(splitAffinity), repositorySpec, addresses);
        }
    }
}
