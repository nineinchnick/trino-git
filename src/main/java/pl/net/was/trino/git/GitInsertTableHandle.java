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
import io.trino.spi.connector.ConnectorInsertTableHandle;

import java.util.List;
import java.util.Objects;
import java.util.Optional;

import static com.google.common.base.Preconditions.checkArgument;
import static java.util.Objects.requireNonNull;

public final class GitInsertTableHandle
        implements ConnectorInsertTableHandle
{
    private final String schemaName;
    private final String tableName;
    private final List<GitColumnHandle> inputColumns;
    private final Optional<String> targetBranchRef;
    private final Optional<String> expectedOldOid;
    private final long maxWritePayloadBytes;
    private final Optional<String> registrationId;

    @JsonCreator
    GitInsertTableHandle(
            @JsonProperty("schemaName") String schemaName,
            @JsonProperty("tableName") String tableName,
            @JsonProperty("inputColumns") List<GitColumnHandle> inputColumns,
            @JsonProperty("targetBranchRef") Optional<String> targetBranchRef,
            @JsonProperty("expectedOldOid") Optional<String> expectedOldOid,
            @JsonProperty("maxWritePayloadBytes") long maxWritePayloadBytes,
            @JsonProperty("registrationId") Optional<String> registrationId)
    {
        this.schemaName = requireNonNull(schemaName, "schemaName is null");
        this.tableName = requireNonNull(tableName, "tableName is null");
        this.inputColumns = ImmutableList.copyOf(requireNonNull(inputColumns, "inputColumns is null"));
        this.targetBranchRef = targetBranchRef == null ? Optional.empty() : targetBranchRef;
        this.expectedOldOid = expectedOldOid == null ? Optional.empty() : expectedOldOid;
        checkArgument(maxWritePayloadBytes > 0, "maxWritePayloadBytes must be positive");
        this.maxWritePayloadBytes = maxWritePayloadBytes;
        this.registrationId = registrationId == null ? Optional.empty() : registrationId;
    }

    public static Builder builder(String schemaName, String tableName)
    {
        return new Builder(schemaName, tableName);
    }

    @JsonProperty
    public String schemaName()
    {
        return schemaName;
    }

    @JsonProperty
    public String tableName()
    {
        return tableName;
    }

    @JsonProperty
    public List<GitColumnHandle> inputColumns()
    {
        return inputColumns;
    }

    @JsonProperty
    public Optional<String> targetBranchRef()
    {
        return targetBranchRef;
    }

    @JsonProperty
    public Optional<String> expectedOldOid()
    {
        return expectedOldOid;
    }

    @JsonProperty
    public long maxWritePayloadBytes()
    {
        return maxWritePayloadBytes;
    }

    @JsonProperty
    public Optional<String> registrationId()
    {
        return registrationId;
    }

    @Override
    public boolean equals(Object o)
    {
        if (this == o) {
            return true;
        }
        if (!(o instanceof GitInsertTableHandle other)) {
            return false;
        }
        return maxWritePayloadBytes == other.maxWritePayloadBytes
                && schemaName.equals(other.schemaName)
                && tableName.equals(other.tableName)
                && inputColumns.equals(other.inputColumns)
                && targetBranchRef.equals(other.targetBranchRef)
                && expectedOldOid.equals(other.expectedOldOid)
                && registrationId.equals(other.registrationId);
    }

    @Override
    public int hashCode()
    {
        return Objects.hash(schemaName, tableName, inputColumns, targetBranchRef, expectedOldOid, maxWritePayloadBytes, registrationId);
    }

    @Override
    public String toString()
    {
        return schemaName + ":" + tableName;
    }

    public static final class Builder
    {
        private final String schemaName;
        private final String tableName;
        private List<GitColumnHandle> inputColumns = List.of();
        private Optional<String> targetBranchRef = Optional.empty();
        private Optional<String> expectedOldOid = Optional.empty();
        private long maxWritePayloadBytes = 64L * 1024 * 1024;
        private Optional<String> registrationId = Optional.empty();

        private Builder(String schemaName, String tableName)
        {
            this.schemaName = requireNonNull(schemaName, "schemaName is null");
            this.tableName = requireNonNull(tableName, "tableName is null");
        }

        public Builder setInputColumns(List<GitColumnHandle> inputColumns)
        {
            this.inputColumns = requireNonNull(inputColumns, "inputColumns is null");
            return this;
        }

        public Builder setTargetBranchRef(Optional<String> targetBranchRef)
        {
            this.targetBranchRef = requireNonNull(targetBranchRef, "targetBranchRef is null");
            return this;
        }

        public Builder setExpectedOldOid(Optional<String> expectedOldOid)
        {
            this.expectedOldOid = requireNonNull(expectedOldOid, "expectedOldOid is null");
            return this;
        }

        public Builder setMaxWritePayloadBytes(long maxWritePayloadBytes)
        {
            this.maxWritePayloadBytes = maxWritePayloadBytes;
            return this;
        }

        public Builder setRegistrationId(Optional<String> registrationId)
        {
            this.registrationId = requireNonNull(registrationId, "registrationId is null");
            return this;
        }

        public GitInsertTableHandle build()
        {
            return new GitInsertTableHandle(
                    schemaName,
                    tableName,
                    inputColumns,
                    targetBranchRef,
                    expectedOldOid,
                    maxWritePayloadBytes,
                    registrationId);
        }
    }
}
