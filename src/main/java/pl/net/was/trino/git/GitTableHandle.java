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

import io.trino.spi.connector.ConnectorTableHandle;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.predicate.TupleDomain;

import java.util.OptionalLong;

import static java.util.Objects.requireNonNull;

public record GitTableHandle(String schemaName, String tableName, TupleDomain<GitColumnHandle> constraint, OptionalLong limit)
        implements ConnectorTableHandle
{
    public GitTableHandle
    {
        requireNonNull(schemaName, "schemaName is null");
        requireNonNull(tableName, "tableName is null");
        requireNonNull(constraint, "constraint is null");
        requireNonNull(limit, "limit is null");
    }

    public GitTableHandle(String schemaName, String tableName, TupleDomain<GitColumnHandle> constraint)
    {
        this(schemaName, tableName, constraint, OptionalLong.empty());
    }

    public SchemaTableName toSchemaTableName()
    {
        return new SchemaTableName(schemaName, tableName);
    }

    @Override
    public String toString()
    {
        StringBuilder builder = new StringBuilder();
        builder.append(schemaName).append(':').append(tableName);
        if (!constraint.isAll()) {
            builder.append(" constraint=").append(constraint);
        }
        if (limit.isPresent()) {
            builder.append(" limit=").append(limit.orElseThrow());
        }
        return builder.toString();
    }
}
