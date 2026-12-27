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
import io.trino.spi.connector.ConnectorTableHandle;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.predicate.TupleDomain;

import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;

import static com.google.common.base.Preconditions.checkArgument;
import static java.util.Objects.requireNonNull;

public final class GitTableHandle
        implements ConnectorTableHandle
{
    private final String schemaName;
    private final String tableName;
    private final TupleDomain<GitColumnHandle> constraint;
    private final OptionalLong limit;
    private final Optional<TableVersion> version;
    private final Optional<GitTableFunctionSpec> tableFunction;
    private final Optional<String> pinnedCommitId;
    private final Optional<String> registrationId;

    @JsonCreator
    GitTableHandle(
            @JsonProperty("schemaName") String schemaName,
            @JsonProperty("tableName") String tableName,
            @JsonProperty("constraint") TupleDomain<GitColumnHandle> constraint,
            @JsonProperty("limit") OptionalLong limit,
            @JsonProperty("version") Optional<TableVersion> version,
            @JsonProperty("tableFunction") Optional<GitTableFunctionSpec> tableFunction,
            @JsonProperty("pinnedCommitId") Optional<String> pinnedCommitId,
            @JsonProperty("registrationId") Optional<String> registrationId)
    {
        this.schemaName = requireNonNull(schemaName, "schemaName is null");
        this.tableName = requireNonNull(tableName, "tableName is null");
        this.constraint = requireNonNull(constraint, "constraint is null");
        this.limit = requireNonNull(limit, "limit is null");
        this.version = version == null ? Optional.empty() : version;
        this.tableFunction = tableFunction == null ? Optional.empty() : tableFunction;
        this.pinnedCommitId = pinnedCommitId == null ? Optional.empty() : pinnedCommitId;
        this.registrationId = registrationId == null ? Optional.empty() : registrationId;
    }

    public GitTableHandle(String schemaName, String tableName, TupleDomain<GitColumnHandle> constraint)
    {
        this(schemaName, tableName, constraint, OptionalLong.empty(), Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty());
    }

    GitTableHandle(String schemaName, String tableName, TupleDomain<GitColumnHandle> constraint, OptionalLong limit)
    {
        this(schemaName, tableName, constraint, limit, Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty());
    }

    public GitTableHandle withConstraint(TupleDomain<GitColumnHandle> newConstraint)
    {
        return new GitTableHandle(schemaName, tableName, newConstraint, limit, version, tableFunction, pinnedCommitId, registrationId);
    }

    public GitTableHandle withLimit(OptionalLong newLimit)
    {
        return new GitTableHandle(schemaName, tableName, constraint, newLimit, version, tableFunction, pinnedCommitId, registrationId);
    }

    public GitTableHandle withVersion(Optional<TableVersion> newVersion)
    {
        return new GitTableHandle(schemaName, tableName, constraint, limit, newVersion, tableFunction, pinnedCommitId, registrationId);
    }

    public GitTableHandle withTableFunction(Optional<GitTableFunctionSpec> newTableFunction)
    {
        return new GitTableHandle(schemaName, tableName, constraint, limit, version, newTableFunction, pinnedCommitId, registrationId);
    }

    public GitTableHandle withPinnedCommitId(Optional<String> newPinnedCommitId)
    {
        return new GitTableHandle(schemaName, tableName, constraint, limit, version, tableFunction, newPinnedCommitId, registrationId);
    }

    public GitTableHandle withRegistrationId(Optional<String> newRegistrationId)
    {
        return new GitTableHandle(schemaName, tableName, constraint, limit, version, tableFunction, pinnedCommitId, newRegistrationId);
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
    public TupleDomain<GitColumnHandle> constraint()
    {
        return constraint;
    }

    @JsonProperty
    public OptionalLong limit()
    {
        return limit;
    }

    @JsonProperty
    public Optional<TableVersion> version()
    {
        return version;
    }

    @JsonProperty
    public Optional<GitTableFunctionSpec> tableFunction()
    {
        return tableFunction;
    }

    @JsonProperty
    public Optional<String> pinnedCommitId()
    {
        return pinnedCommitId;
    }

    @JsonProperty
    public Optional<String> registrationId()
    {
        return registrationId;
    }

    public SchemaTableName toSchemaTableName()
    {
        return new SchemaTableName(schemaName, tableName);
    }

    @Override
    public boolean equals(Object o)
    {
        if (this == o) {
            return true;
        }
        if (!(o instanceof GitTableHandle other)) {
            return false;
        }
        return schemaName.equals(other.schemaName)
                && tableName.equals(other.tableName)
                && constraint.equals(other.constraint)
                && limit.equals(other.limit)
                && version.equals(other.version)
                && tableFunction.equals(other.tableFunction)
                && pinnedCommitId.equals(other.pinnedCommitId)
                && registrationId.equals(other.registrationId);
    }

    @Override
    public int hashCode()
    {
        return Objects.hash(schemaName, tableName, constraint, limit, version, tableFunction, pinnedCommitId, registrationId);
    }

    @Override
    public String toString()
    {
        StringBuilder builder = new StringBuilder();
        builder.append(schemaName).append(':').append(tableName);
        if (tableFunction.isPresent()) {
            builder.append('(').append(tableFunction.orElseThrow()).append(')');
        }
        if (version.isPresent()) {
            builder.append('@').append(version.orElseThrow());
        }
        if (pinnedCommitId.isPresent()) {
            builder.append('#').append(pinnedCommitId.orElseThrow());
        }
        if (!constraint.isAll()) {
            builder.append(" constraint=").append(constraint);
        }
        if (limit.isPresent()) {
            builder.append(" limit=").append(limit.orElseThrow());
        }
        return builder.toString();
    }

    public record TableVersion(
            @JsonProperty("kind") Kind kind,
            @JsonProperty("ref") Optional<String> ref,
            @JsonProperty("epochSeconds") OptionalLong epochSeconds)
    {
        public TableVersion
        {
            requireNonNull(kind, "kind is null");
            requireNonNull(ref, "ref is null");
            requireNonNull(epochSeconds, "epochSeconds is null");
            if (kind == Kind.REF) {
                checkArgument(ref.isPresent() && !ref.orElseThrow().isEmpty() && epochSeconds.isEmpty(), "REF version requires non-empty ref");
            }
            else {
                checkArgument(ref.isEmpty() && epochSeconds.isPresent(), "TIMESTAMP version requires epochSeconds");
            }
        }

        public static TableVersion forRef(String ref)
        {
            return new TableVersion(Kind.REF, Optional.of(requireNonNull(ref, "ref is null")), OptionalLong.empty());
        }

        public static TableVersion forTimestamp(long epochSeconds)
        {
            return new TableVersion(Kind.TIMESTAMP, Optional.empty(), OptionalLong.of(epochSeconds));
        }

        public enum Kind
        {
            REF,
            TIMESTAMP,
        }
    }
}
