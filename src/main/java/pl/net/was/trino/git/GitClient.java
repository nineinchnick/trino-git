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

import com.google.common.collect.ImmutableMap;
import com.google.inject.Inject;
import io.trino.spi.type.TypeManager;

import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static java.util.Locale.ENGLISH;
import static java.util.Objects.requireNonNull;

public class GitClient
{
    public enum Table
    {
        BRANCHES(Optional.empty(), false, Optional.empty()),
        COMMITS(Optional.of("object_id"), true, Optional.empty()),
        COMMIT_STATS(Optional.of("object_id"), true, Optional.empty()),
        CONFIG(Optional.empty(), false, Optional.empty()),
        DIFFS(Optional.of("commit_id"), true, Optional.of("path_name")),
        DIFF_STATS(Optional.of("commit_id"), true, Optional.of("path_name")),
        FILES(Optional.empty(), false, Optional.of("path")),
        IDENTS(Optional.empty(), false, Optional.empty()),
        NOTES(Optional.empty(), false, Optional.empty()),
        OBJECTS(Optional.of("object_id"), false, Optional.empty()),
        REFLOG(Optional.empty(), false, Optional.empty()),
        REFS(Optional.empty(), false, Optional.empty()),
        SUBMODULES(Optional.of("commit_id"), true, Optional.of("path")),
        TAGS(Optional.empty(), false, Optional.empty()),
        TREES(Optional.of("commit_id"), true, Optional.of("path_name"));

        private final Optional<String> idColumn;
        private final boolean splitByCommits;
        private final Optional<String> pathColumn;

        Table(Optional<String> idColumn, boolean splitByCommits, Optional<String> pathColumn)
        {
            this.idColumn = idColumn;
            this.splitByCommits = splitByCommits;
            this.pathColumn = pathColumn;
        }

        /**
         * Column with the id of the commit or object each row was read from, used to read only the ones matching a filter.
         */
        public Optional<String> getIdColumn()
        {
            return idColumn;
        }

        /**
         * Whether the table reads every commit separately, so its scans can be divided into splits by commits.
         */
        public boolean isSplitByCommits()
        {
            return splitByCommits;
        }

        /**
         * Column with the path of a file, used to skip other files, but not enforced, because directories or renames
         * of matching files can be read too.
         */
        public Optional<String> getPathColumn()
        {
            return pathColumn;
        }

        public String getName()
        {
            return name().toLowerCase(ENGLISH);
        }

        public static Table fromName(String name)
        {
            return valueOf(name.toUpperCase(ENGLISH));
        }
    }

    private final RepositoryRegistry registry;
    private final TypeManager typeManager;
    private final long maxBlobBytes;
    private final long maxPatchBytes;
    private final Map<Table, GitTableReader<?>> readers;
    private final Map<String, GitTable> tables;

    @Inject
    public GitClient(GitConfig config, RepositoryRegistry registry, TypeManager typeManager)
    {
        requireNonNull(config, "config is null");
        this.registry = requireNonNull(registry, "registry is null");
        this.typeManager = requireNonNull(typeManager, "typeManager is null");
        this.maxBlobBytes = config.getMaxBlobSize().toBytes();
        this.maxPatchBytes = config.getMaxPatchBytes().toBytes();

        EnumMap<Table, GitTableReader<?>> readerMap = new EnumMap<>(Table.class);
        for (Table table : Table.values()) {
            readerMap.put(table, createReader(table, config, typeManager));
        }
        this.readers = ImmutableMap.copyOf(readerMap);

        ImmutableMap.Builder<String, GitTable> tableBuilder = ImmutableMap.builder();
        for (Table table : Table.values()) {
            List<GitColumn> columns = this.readers.get(table).getColumns().stream()
                    .map(TableColumn::column)
                    .collect(toImmutableList());
            tableBuilder.put(table.getName(), new GitTable(table.getName(), columns));
        }
        this.tables = tableBuilder.buildOrThrow();
    }

    GitClient(GitConfig config, TypeManager typeManager)
    {
        this(config, new RepositoryRegistry(requireNonNull(config, "config is null")), typeManager);
    }

    public Set<String> getSchemaNames()
    {
        return registry.getSchemaNames();
    }

    public boolean hasSchema(String schemaName)
    {
        return registry.hasSchema(schemaName);
    }

    public Set<String> getTableNames(String schema)
    {
        requireNonNull(schema, "schema is null");
        if (!registry.hasSchema(schema)) {
            return Set.of();
        }
        return tables.keySet();
    }

    public GitTable getTable(String schema, String tableName)
    {
        requireNonNull(schema, "schema is null");
        requireNonNull(tableName, "tableName is null");
        if (!registry.hasSchema(schema)) {
            return null;
        }
        return tables.get(tableName);
    }

    public GitTableReader<?> getReader(Table table)
    {
        return requireNonNull(readers.get(requireNonNull(table, "table is null")), "Unknown table: " + table);
    }

    TypeManager getTypeManager()
    {
        return typeManager;
    }

    long getMaxBlobBytes()
    {
        return maxBlobBytes;
    }

    long getMaxPatchBytes()
    {
        return maxPatchBytes;
    }

    private static GitTableReader<?> createReader(Table table, GitConfig config, TypeManager typeManager)
    {
        return switch (table) {
            case BRANCHES -> new BranchesTable();
            case COMMITS -> new CommitsTable();
            case COMMIT_STATS -> new CommitStatsTable();
            case CONFIG -> new ConfigTable();
            case DIFFS -> new DiffsTable(config.getMaxPatchBytes().toBytes());
            case DIFF_STATS -> new DiffStatsTable();
            case FILES -> new FilesTable(typeManager, config.getMaxBlobSize().toBytes());
            case IDENTS -> new IdentsTable();
            case NOTES -> new NotesTable(config.getMaxBlobSize().toBytes());
            case OBJECTS -> new ObjectsTable(config.getMaxBlobSize().toBytes());
            case REFLOG -> new ReflogTable();
            case REFS -> new RefsTable();
            case SUBMODULES -> new SubmodulesTable();
            case TAGS -> new TagsTable();
            case TREES -> new TreesTable(typeManager);
        };
    }
}
