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
import com.google.common.collect.ImmutableMap;
import io.trino.spi.connector.ConnectorMergeTableHandle;

import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

import static com.google.common.base.Preconditions.checkArgument;
import static java.util.Objects.requireNonNull;

public final class GitMergeTableHandle
        implements ConnectorMergeTableHandle
{
    private final GitTableHandle tableHandle;
    private final List<GitColumnHandle> dataColumns;
    private final GitColumnHandle mergeRowIdColumn;
    private final Map<Integer, List<String>> updateCaseColumnNames;
    private final Optional<String> targetBranchRef;
    private final Optional<String> expectedOldOid;
    private final long maxWritePayloadBytes;

    @JsonCreator
    GitMergeTableHandle(
            @JsonProperty("tableHandle") GitTableHandle tableHandle,
            @JsonProperty("dataColumns") List<GitColumnHandle> dataColumns,
            @JsonProperty("mergeRowIdColumn") GitColumnHandle mergeRowIdColumn,
            @JsonProperty("updateCaseColumnNames") Map<Integer, List<String>> updateCaseColumnNames,
            @JsonProperty("targetBranchRef") Optional<String> targetBranchRef,
            @JsonProperty("expectedOldOid") Optional<String> expectedOldOid,
            @JsonProperty("maxWritePayloadBytes") long maxWritePayloadBytes)
    {
        this.tableHandle = requireNonNull(tableHandle, "tableHandle is null");
        this.dataColumns = ImmutableList.copyOf(requireNonNull(dataColumns, "dataColumns is null"));
        this.mergeRowIdColumn = requireNonNull(mergeRowIdColumn, "mergeRowIdColumn is null");
        ImmutableMap.Builder<Integer, List<String>> caseBuilder = ImmutableMap.builder();
        requireNonNull(updateCaseColumnNames, "updateCaseColumnNames is null")
                .forEach((caseNumber, columns) -> caseBuilder.put(caseNumber, ImmutableList.copyOf(columns)));
        this.updateCaseColumnNames = caseBuilder.buildOrThrow();
        this.targetBranchRef = targetBranchRef == null ? Optional.empty() : targetBranchRef;
        this.expectedOldOid = expectedOldOid == null ? Optional.empty() : expectedOldOid;
        checkArgument(maxWritePayloadBytes > 0, "maxWritePayloadBytes must be positive");
        this.maxWritePayloadBytes = maxWritePayloadBytes;
    }

    public static Builder builder(GitTableHandle tableHandle, GitColumnHandle mergeRowIdColumn)
    {
        return new Builder(tableHandle, mergeRowIdColumn);
    }

    @Override
    @JsonProperty
    public GitTableHandle getTableHandle()
    {
        return tableHandle;
    }

    @JsonProperty
    public List<GitColumnHandle> dataColumns()
    {
        return dataColumns;
    }

    @JsonProperty
    public GitColumnHandle mergeRowIdColumn()
    {
        return mergeRowIdColumn;
    }

    @JsonProperty
    public Map<Integer, List<String>> updateCaseColumnNames()
    {
        return updateCaseColumnNames;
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

    @Override
    public boolean equals(Object o)
    {
        if (this == o) {
            return true;
        }
        if (!(o instanceof GitMergeTableHandle other)) {
            return false;
        }
        return maxWritePayloadBytes == other.maxWritePayloadBytes
                && tableHandle.equals(other.tableHandle)
                && dataColumns.equals(other.dataColumns)
                && mergeRowIdColumn.equals(other.mergeRowIdColumn)
                && updateCaseColumnNames.equals(other.updateCaseColumnNames)
                && targetBranchRef.equals(other.targetBranchRef)
                && expectedOldOid.equals(other.expectedOldOid);
    }

    @Override
    public int hashCode()
    {
        return Objects.hash(
                tableHandle,
                dataColumns,
                mergeRowIdColumn,
                updateCaseColumnNames,
                targetBranchRef,
                expectedOldOid,
                maxWritePayloadBytes);
    }

    @Override
    public String toString()
    {
        return tableHandle.toString();
    }

    public static final class Builder
    {
        private final GitTableHandle tableHandle;
        private final GitColumnHandle mergeRowIdColumn;
        private List<GitColumnHandle> dataColumns = List.of();
        private Map<Integer, List<String>> updateCaseColumnNames = Map.of();
        private Optional<String> targetBranchRef = Optional.empty();
        private Optional<String> expectedOldOid = Optional.empty();
        private long maxWritePayloadBytes = 64L * 1024 * 1024;

        private Builder(GitTableHandle tableHandle, GitColumnHandle mergeRowIdColumn)
        {
            this.tableHandle = requireNonNull(tableHandle, "tableHandle is null");
            this.mergeRowIdColumn = requireNonNull(mergeRowIdColumn, "mergeRowIdColumn is null");
        }

        public Builder setDataColumns(List<GitColumnHandle> dataColumns)
        {
            this.dataColumns = requireNonNull(dataColumns, "dataColumns is null");
            return this;
        }

        public Builder setUpdateCaseColumnNames(Map<Integer, List<String>> updateCaseColumnNames)
        {
            this.updateCaseColumnNames = requireNonNull(updateCaseColumnNames, "updateCaseColumnNames is null");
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

        public GitMergeTableHandle build()
        {
            return new GitMergeTableHandle(
                    tableHandle,
                    dataColumns,
                    mergeRowIdColumn,
                    updateCaseColumnNames,
                    targetBranchRef,
                    expectedOldOid,
                    maxWritePayloadBytes);
        }
    }
}
