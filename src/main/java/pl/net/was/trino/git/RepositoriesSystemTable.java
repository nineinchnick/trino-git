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

import com.google.inject.Inject;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ConnectorTableMetadata;
import io.trino.spi.connector.ConnectorTransactionHandle;
import io.trino.spi.connector.InMemoryRecordSet;
import io.trino.spi.connector.RecordCursor;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.connector.SystemTable;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.type.Type;

import java.util.List;
import java.util.Optional;

import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DateTimeEncoding.packDateTimeWithZone;
import static io.trino.spi.type.TimeZoneKey.UTC_KEY;
import static io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_MILLIS;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static java.util.Objects.requireNonNull;

public class RepositoriesSystemTable
        implements SystemTable
{
    public static final SchemaTableName TABLE_NAME = new SchemaTableName("system", "repositories");

    private static final ConnectorTableMetadata TABLE_METADATA = new ConnectorTableMetadata(
            TABLE_NAME,
            List.of(
                    column("schema_name", VARCHAR, "Configured schema name"),
                    column("url", VARCHAR, "Sanitized repository URL"),
                    column("mode", VARCHAR, "Storage mode: remote_clone, local_direct, or partial_clone"),
                    column("writable", BOOLEAN, "Configured writable flag (reserved for upcoming write support; connector is currently read-only)"),
                    column("head_ref", VARCHAR, "Symbolic HEAD target ref name, NULL if detached, unborn, or not loaded"),
                    column("head_commit_id", VARCHAR, "Commit id pointed to by HEAD, NULL if unborn or not loaded"),
                    column("branch_count", BIGINT, "Number of branches (refs/heads/*), NULL if not loaded"),
                    column("tag_count", BIGINT, "Number of tags (refs/tags/*), NULL if not loaded"),
                    column("ref_count", BIGINT, "Total number of refs, NULL if not loaded"),
                    column("last_fetch_time", TIMESTAMP_TZ_MILLIS, "Time of the last successful fetch, NULL if never fetched"),
                    column("refresh_generation", BIGINT, "Current refresh generation for this repository"),
                    column("cache_size_bytes", BIGINT, "Disk size of the cached clone in bytes, NULL for local_direct or uncloned repositories"),
                    column("status", VARCHAR, "Repository status: ready, not_loaded, or error"),
                    column("last_error", VARCHAR, "Last sanitized clone, fetch, or open error message, NULL if none")));

    private final GitRepositoryManager repositoryManager;
    private final RefreshGenerations refreshGenerations;

    @Inject
    public RepositoriesSystemTable(GitRepositoryManager repositoryManager, RefreshGenerations refreshGenerations)
    {
        this.repositoryManager = requireNonNull(repositoryManager, "repositoryManager is null");
        this.refreshGenerations = requireNonNull(refreshGenerations, "refreshGenerations is null");
    }

    @Override
    public Distribution getDistribution()
    {
        return Distribution.SINGLE_COORDINATOR;
    }

    @Override
    public ConnectorTableMetadata getTableMetadata()
    {
        return TABLE_METADATA;
    }

    @Override
    public RecordCursor cursor(ConnectorTransactionHandle transactionHandle, ConnectorSession session, TupleDomain<Integer> constraint)
    {
        InMemoryRecordSet.Builder rows = InMemoryRecordSet.builder(TABLE_METADATA);
        for (String schemaName : repositoryManager.getSchemaNames()) {
            RepositoryStatus status = repositoryManager.getRepositoryStatus(schemaName, refreshGenerations.get(schemaName));
            rows.addRow(
                    status.schemaName(),
                    status.url(),
                    status.mode().configValue(),
                    status.writable(),
                    status.headRef().orElse(null),
                    status.headCommitId().orElse(null),
                    status.branchCount().isPresent() ? status.branchCount().orElseThrow() : null,
                    status.tagCount().isPresent() ? status.tagCount().orElseThrow() : null,
                    status.refCount().isPresent() ? status.refCount().orElseThrow() : null,
                    status.lastFetchTime().map(instant -> packDateTimeWithZone(instant.toEpochMilli(), UTC_KEY)).orElse(null),
                    status.refreshGeneration(),
                    status.cacheSizeBytes().isPresent() ? status.cacheSizeBytes().orElseThrow() : null,
                    status.status(),
                    status.lastError().orElse(null));
        }
        return rows.build().cursor();
    }

    private static ColumnMetadata column(String name, Type type, String comment)
    {
        return ColumnMetadata.builder()
                .setName(name)
                .setType(type)
                .setComment(Optional.of(comment))
                .build();
    }
}
