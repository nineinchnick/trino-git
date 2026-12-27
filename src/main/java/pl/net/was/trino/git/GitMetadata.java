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
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.inject.Inject;
import io.airlift.slice.Slice;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.spi.connector.ConnectorInsertTableHandle;
import io.trino.spi.connector.ConnectorMergeTableHandle;
import io.trino.spi.connector.ConnectorMetadata;
import io.trino.spi.connector.ConnectorOutputMetadata;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ConnectorTableHandle;
import io.trino.spi.connector.ConnectorTableMetadata;
import io.trino.spi.connector.ConnectorTableProperties;
import io.trino.spi.connector.ConnectorTableVersion;
import io.trino.spi.connector.Constraint;
import io.trino.spi.connector.ConstraintApplicationResult;
import io.trino.spi.connector.LimitApplicationResult;
import io.trino.spi.connector.PointerType;
import io.trino.spi.connector.RelationColumnsMetadata;
import io.trino.spi.connector.RetryMode;
import io.trino.spi.connector.RowChangeParadigm;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.connector.TableFunctionApplicationResult;
import io.trino.spi.connector.TableNotFoundException;
import io.trino.spi.connector.WriterScalingOptions;
import io.trino.spi.function.BoundSignature;
import io.trino.spi.function.FunctionDependencyDeclaration;
import io.trino.spi.function.FunctionId;
import io.trino.spi.function.FunctionMetadata;
import io.trino.spi.function.SchemaFunctionName;
import io.trino.spi.function.table.ConnectorTableFunctionHandle;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.Range;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.security.PrincipalType;
import io.trino.spi.security.TrinoPrincipal;
import io.trino.spi.statistics.ComputedStatistics;
import io.trino.spi.statistics.TableStatistics;
import io.trino.spi.type.LongTimestamp;
import io.trino.spi.type.LongTimestampWithTimeZone;
import io.trino.spi.type.TimestampType;
import io.trino.spi.type.TimestampWithTimeZoneType;
import io.trino.spi.type.Type;
import io.trino.spi.type.VarcharType;
import org.eclipse.jgit.lib.FileMode;
import org.eclipse.jgit.lib.ObjectId;
import pl.net.was.trino.git.GitWriteFragmentCodec.BranchAction;
import pl.net.was.trino.git.GitWriteFragmentCodec.BranchFragmentMutation;
import pl.net.was.trino.git.GitWriteFragmentCodec.CommitFragmentRecord;
import pl.net.was.trino.git.GitWriteFragmentCodec.FileAction;
import pl.net.was.trino.git.GitWriteFragmentCodec.FileFragmentMutation;
import pl.net.was.trino.git.GitWriteFragmentCodec.NoteFragmentMutation;
import pl.net.was.trino.git.GitWriteFragmentCodec.TagFragmentMutation;
import pl.net.was.trino.git.GitWriter.AnnotatedTagSpec;
import pl.net.was.trino.git.GitWriter.BranchHead;
import pl.net.was.trino.git.GitWriter.CommitInsertRequest;
import pl.net.was.trino.git.GitWriter.CommitRequest;
import pl.net.was.trino.git.GitWriter.FileChange;
import pl.net.was.trino.git.GitWriter.NoteBatchRequest;
import pl.net.was.trino.git.GitWriter.NoteMutation;
import pl.net.was.trino.git.GitWriter.ObjectInsertRequest;
import pl.net.was.trino.git.GitWriter.PlumbingCommitSpec;
import pl.net.was.trino.git.GitWriter.RefBatchEntry;
import pl.net.was.trino.git.GitWriter.RefBatchRequest;
import pl.net.was.trino.git.GitWriter.TagBatchRequest;
import pl.net.was.trino.git.GitWriter.TagMutation;

import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.Set;
import java.util.function.Predicate;
import java.util.function.UnaryOperator;
import java.util.regex.Pattern;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static com.google.common.collect.MoreCollectors.onlyElement;
import static io.trino.spi.StandardErrorCode.INVALID_ARGUMENTS;
import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static io.trino.spi.connector.RowChangeParadigm.CHANGE_ONLY_UPDATED_COLUMNS;
import static io.trino.spi.type.DateTimeEncoding.unpackMillisUtc;
import static io.trino.spi.type.DateType.DATE;
import static java.lang.Math.floorDiv;
import static java.util.Objects.requireNonNull;
import static pl.net.was.trino.git.GitErrorCode.GIT_CONFLICT;

public class GitMetadata
        implements ConnectorMetadata
{
    private static final Predicate<String> OBJECT_ID = Pattern.compile("[0-9a-f]{40}").asMatchPredicate();
    private static final Set<String> BRANCH_UPDATABLE_COLUMNS = Set.of("object_id");
    private static final Set<String> TAG_UPDATABLE_COLUMNS = Set.of("object_id", "message", "tagger_name", "tagger_email", "tag_time");
    private static final Set<String> NOTE_UPDATABLE_COLUMNS = Set.of("contents");
    private static final Set<String> FILE_UPDATABLE_COLUMNS = Set.of("path", "mode", "file_mode", "contents", "text");

    private final GitClient gitClient;
    private final Optional<GitTableStatistics> tableStatistics;
    private final Optional<RepositoryRegistry> repositoryRegistry;
    private final Optional<GitRepositoryManager> repositoryManager;
    private final Optional<RefreshGenerations> refreshGenerations;
    private final Optional<GitWriteGuard> writeGuard;
    private final Optional<GitWriter> gitWriter;

    @Inject
    public GitMetadata(
            GitClient gitClient,
            GitTableStatistics tableStatistics,
            RepositoryRegistry repositoryRegistry,
            GitRepositoryManager repositoryManager,
            RefreshGenerations refreshGenerations,
            GitWriteGuard writeGuard,
            GitWriter gitWriter)
    {
        this.gitClient = requireNonNull(gitClient, "client is null");
        this.tableStatistics = Optional.of(requireNonNull(tableStatistics, "tableStatistics is null"));
        this.repositoryRegistry = Optional.of(requireNonNull(repositoryRegistry, "repositoryRegistry is null"));
        this.repositoryManager = Optional.of(requireNonNull(repositoryManager, "repositoryManager is null"));
        this.refreshGenerations = Optional.of(requireNonNull(refreshGenerations, "refreshGenerations is null"));
        this.writeGuard = Optional.of(requireNonNull(writeGuard, "writeGuard is null"));
        this.gitWriter = Optional.of(requireNonNull(gitWriter, "gitWriter is null"));
    }

    GitMetadata(GitClient gitClient)
    {
        this.gitClient = requireNonNull(gitClient, "client is null");
        this.tableStatistics = Optional.empty();
        this.repositoryRegistry = Optional.empty();
        this.repositoryManager = Optional.empty();
        this.refreshGenerations = Optional.empty();
        this.writeGuard = Optional.empty();
        this.gitWriter = Optional.empty();
    }

    @Override
    public List<String> listSchemaNames(ConnectorSession session)
    {
        return List.copyOf(gitClient.getSchemaNames());
    }

    @Override
    public boolean schemaExists(ConnectorSession session, String schemaName)
    {
        return gitClient.hasSchema(schemaName);
    }

    @Override
    public void createSchema(ConnectorSession session, String schemaName, Map<String, Object> properties, TrinoPrincipal owner)
    {
        RepositoryRegistry registry = repositoryRegistry.orElseThrow(() ->
                new TrinoException(NOT_SUPPORTED, "Dynamic schema creation is not available in this metadata instance"));
        if (owner != null && (owner.getType() != PrincipalType.USER || !owner.getPrincipalName().equals(session.getUser()))) {
            throw new TrinoException(
                    NOT_SUPPORTED,
                    "Explicit schema AUTHORIZATION owner '%s' is not supported".formatted(owner));
        }
        registry.createSchema(schemaName, properties);
    }

    @Override
    public void dropSchema(ConnectorSession session, String schemaName, boolean cascade)
    {
        GitRepositoryManager manager = repositoryManager.orElseThrow(() ->
                new TrinoException(NOT_SUPPORTED, "Dynamic schema removal is not available in this metadata instance"));
        GitRepositoryManager.DropResult result = manager.dropDynamicSchema(schemaName, cascade);
        String key = result.droppedSpec().repositoryKey();
        if (result.sharedKey()) {
            refreshGenerations.ifPresent(generations -> generations.refreshByKey(key));
        }
        else {
            refreshGenerations.ifPresent(generations -> generations.removeKey(key));
            tableStatistics.ifPresent(stats -> stats.evict(key));
        }
    }

    @Override
    public Map<String, Object> getSchemaProperties(ConnectorSession session, String schemaName)
    {
        return repositoryRegistry
                .map(registry -> registry.getSchemaProperties(schemaName))
                .orElse(Map.of());
    }

    @Override
    public Collection<FunctionMetadata> listFunctions(ConnectorSession session, String schemaName)
    {
        return GitFunctionProvider.SCHEMA_NAME.equals(schemaName) ? GitFunctionProvider.FUNCTIONS : List.of();
    }

    @Override
    public Collection<FunctionMetadata> getFunctions(ConnectorSession session, SchemaFunctionName name)
    {
        if (!GitFunctionProvider.SCHEMA_NAME.equals(name.schemaName())) {
            return List.of();
        }
        return GitFunctionProvider.FUNCTIONS.stream()
                .filter(function -> function.getNames().contains(name.functionName()))
                .toList();
    }

    @Override
    public FunctionMetadata getFunctionMetadata(ConnectorSession session, FunctionId functionId)
    {
        return GitFunctionProvider.FUNCTIONS.stream()
                .filter(function -> function.getFunctionId().equals(functionId))
                .findFirst()
                .orElseThrow(() -> new IllegalArgumentException("Unknown function ID: " + functionId));
    }

    @Override
    public FunctionDependencyDeclaration getFunctionDependencies(ConnectorSession session, FunctionId functionId, BoundSignature boundSignature)
    {
        return FunctionDependencyDeclaration.NO_DEPENDENCIES;
    }

    @Override
    public GitTableHandle getTableHandle(ConnectorSession session, SchemaTableName tableName, Optional<ConnectorTableVersion> startVersion, Optional<ConnectorTableVersion> endVersion)
    {
        if (startVersion.isPresent()) {
            throw new TrinoException(NOT_SUPPORTED, "Time-travel version ranges are not supported");
        }
        Optional<String> registrationId;
        if (repositoryRegistry.isPresent()) {
            Optional<RepositorySpec> spec = repositoryRegistry.orElseThrow().findSpec(tableName.getSchemaName());
            if (spec.isEmpty()) {
                return null;
            }
            registrationId = Optional.of(spec.orElseThrow().registrationId());
        }
        else {
            if (!gitClient.hasSchema(tableName.getSchemaName())) {
                return null;
            }
            registrationId = Optional.empty();
        }

        GitTable table = gitClient.getTable(tableName.getSchemaName(), tableName.getTableName());
        if (table == null) {
            return null;
        }

        Optional<GitTableHandle.TableVersion> version = Optional.empty();
        if (endVersion.isPresent()) {
            if (!tableName.getTableName().equals(GitClient.Table.FILES.getName())) {
                throw new TrinoException(NOT_SUPPORTED, "Table '%s' does not support versioned queries; use 'files' instead".formatted(tableName.getTableName()));
            }
            version = Optional.of(parseTableVersion(session, endVersion.orElseThrow()));
        }

        return new GitTableHandle(tableName.getSchemaName(), tableName.getTableName(), TupleDomain.all())
                .withVersion(version)
                .withRegistrationId(registrationId);
    }

    private static GitTableHandle.TableVersion parseTableVersion(ConnectorSession session, ConnectorTableVersion version)
    {
        Type versionType = version.getVersionType();
        if (version.getPointerType() == PointerType.TARGET_ID) {
            if (versionType instanceof VarcharType) {
                String ref = ((Slice) version.getVersion()).toStringUtf8().trim();
                if (ref.isEmpty()) {
                    throw new TrinoException(INVALID_ARGUMENTS, "Table version reference must not be empty");
                }
                return GitTableHandle.TableVersion.forRef(ref);
            }
            throw new TrinoException(NOT_SUPPORTED, "Unsupported type for table version: " + versionType.getDisplayName());
        }
        if (versionType.equals(DATE)) {
            long epochSeconds = LocalDate.ofEpochDay((Long) version.getVersion())
                    .atStartOfDay()
                    .atZone(session.getTimeZoneKey().getZoneId())
                    .toInstant()
                    .getEpochSecond();
            return GitTableHandle.TableVersion.forTimestamp(epochSeconds);
        }
        if (versionType instanceof TimestampType timestampType) {
            long epochMicros = timestampType.isShort()
                    ? (long) version.getVersion()
                    : ((LongTimestamp) version.getVersion()).getEpochMicros();
            long epochSecondsUtc = floorDiv(epochMicros, 1_000_000L);
            long epochSeconds = LocalDateTime.ofInstant(Instant.ofEpochSecond(epochSecondsUtc), ZoneOffset.UTC)
                    .atZone(session.getTimeZoneKey().getZoneId())
                    .toInstant()
                    .getEpochSecond();
            return GitTableHandle.TableVersion.forTimestamp(epochSeconds);
        }
        if (versionType instanceof TimestampWithTimeZoneType timestampTzType) {
            long epochMillis = timestampTzType.isShort()
                    ? unpackMillisUtc((long) version.getVersion())
                    : ((LongTimestampWithTimeZone) version.getVersion()).getEpochMillis();
            return GitTableHandle.TableVersion.forTimestamp(floorDiv(epochMillis, 1_000L));
        }
        throw new TrinoException(NOT_SUPPORTED, "Unsupported temporal type for table version: " + versionType.getDisplayName());
    }

    @Override
    public Optional<TableFunctionApplicationResult<ConnectorTableHandle>> applyTableFunction(
            ConnectorSession session,
            ConnectorTableFunctionHandle handle)
    {
        if (handle instanceof GitTableFunctionHandle ptfHandle) {
            GitTableHandle tableHandle = ptfHandle.tableHandle();
            List<ColumnHandle> columnHandles = ImmutableList.copyOf(getColumnHandles(session, tableHandle).values());
            return Optional.of(new TableFunctionApplicationResult<>(tableHandle, columnHandles));
        }
        return Optional.empty();
    }

    @Override
    public ConnectorTableMetadata getTableMetadata(ConnectorSession session, ConnectorTableHandle table)
    {
        GitTableHandle gitTableHandle = (GitTableHandle) table;
        GitTable gitTable = resolveTable(gitTableHandle);
        if (gitTable == null) {
            return null;
        }
        return new ConnectorTableMetadata(gitTableHandle.toSchemaTableName(), gitTable.columnsMetadata());
    }

    @Override
    public List<SchemaTableName> listTables(ConnectorSession session, Optional<String> optionalSchemaName)
    {
        if (optionalSchemaName.isPresent() && !gitClient.hasSchema(optionalSchemaName.orElseThrow())) {
            return List.of();
        }
        Collection<String> selectedSchemas = optionalSchemaName.map(List::of).orElseGet(() -> List.copyOf(gitClient.getSchemaNames()));

        ImmutableList.Builder<SchemaTableName> builder = ImmutableList.builder();
        for (String schemaName : selectedSchemas) {
            for (String tableName : gitClient.getTableNames(schemaName)) {
                builder.add(new SchemaTableName(schemaName, tableName));
            }
        }
        return builder.build();
    }

    @Override
    public Map<String, ColumnHandle> getColumnHandles(ConnectorSession session, ConnectorTableHandle tableHandle)
    {
        GitTableHandle gitTableHandle = (GitTableHandle) tableHandle;

        GitTable table = resolveTable(gitTableHandle);
        if (table == null) {
            throw new TableNotFoundException(gitTableHandle.toSchemaTableName());
        }

        ImmutableMap.Builder<String, ColumnHandle> columnHandles = ImmutableMap.builder();
        int index = 0;
        for (ColumnMetadata column : table.columnsMetadata()) {
            columnHandles.put(column.getName(), new GitColumnHandle(column.getName(), column.getType(), index));
            index++;
        }
        return columnHandles.build();
    }

    @Override
    public Iterator<RelationColumnsMetadata> streamRelationColumns(
            ConnectorSession session,
            Optional<String> schemaName,
            UnaryOperator<Set<SchemaTableName>> relationFilter)
    {
        Map<SchemaTableName, RelationColumnsMetadata> relationColumns = new HashMap<>();
        for (SchemaTableName tableName : listTables(session, schemaName)) {
            ConnectorTableMetadata tableMetadata = getTableMetadata(tableName);
            // table can disappear during listing operation
            if (tableMetadata != null) {
                relationColumns.put(tableName, RelationColumnsMetadata.forTable(tableName, tableMetadata.getColumns()));
            }
        }
        return relationFilter.apply(relationColumns.keySet()).stream()
                .map(relationColumns::get)
                .iterator();
    }

    private ConnectorTableMetadata getTableMetadata(SchemaTableName tableName)
    {
        if (!gitClient.hasSchema(tableName.getSchemaName())) {
            return null;
        }

        GitTable table = gitClient.getTable(tableName.getSchemaName(), tableName.getTableName());
        if (table == null) {
            return null;
        }

        return new ConnectorTableMetadata(tableName, table.columnsMetadata());
    }

    @Override
    public ColumnMetadata getColumnMetadata(ConnectorSession session, ConnectorTableHandle tableHandle, ColumnHandle columnHandle)
    {
        GitTableHandle table = (GitTableHandle) tableHandle;
        GitTable gitTable = resolveTable(table);
        if (gitTable == null) {
            throw new TableNotFoundException(table.toSchemaTableName());
        }
        String columnName = ((GitColumnHandle) columnHandle).columnName();
        if (GitTableReader.MERGE_ROW_ID_COLUMN_NAME.equals(columnName) && table.tableFunction().isEmpty()) {
            GitClient.Table tableKind = GitClient.Table.fromName(table.tableName());
            Optional<TableColumn<?>> rowIdColumn = gitClient.getReader(tableKind).getMergeRowIdColumn().map(col -> col);
            if (rowIdColumn.isPresent()) {
                return ColumnMetadata.builder()
                        .setName(rowIdColumn.orElseThrow().column().name())
                        .setType(rowIdColumn.orElseThrow().column().type())
                        .setHidden(true)
                        .build();
            }
        }
        return gitTable.columnsMetadata().stream()
                .filter(column -> column.getName().equals(columnName))
                .collect(onlyElement());
    }

    @Override
    public boolean supportsMissingColumnsOnInsert()
    {
        return true;
    }

    @Override
    public WriterScalingOptions getInsertWriterScalingOptions(ConnectorSession session, ConnectorTableHandle tableHandle)
    {
        return WriterScalingOptions.DISABLED;
    }

    @Override
    public ConnectorInsertTableHandle beginInsert(ConnectorSession session, ConnectorTableHandle tableHandle, List<ColumnHandle> columns, RetryMode retryMode)
    {
        GitTableHandle handle = (GitTableHandle) tableHandle;
        GitWriter writer = requireWriter();
        GitWriteGuard guard = requireWriteGuard();
        GitRepositoryManager manager = requireRepositoryManager();

        guard.validateRetryMode(retryMode);
        if (handle.tableFunction().isPresent()) {
            throw new TrinoException(NOT_SUPPORTED, "Cannot INSERT into table function output");
        }
        if (handle.version().isPresent()) {
            throw new TrinoException(NOT_SUPPORTED, "Cannot INSERT into a time-travel snapshot of table '%s'".formatted(handle.tableName()));
        }
        GitClient.Table gitTable = GitClient.Table.fromName(handle.tableName());
        if (!isInsertableTable(gitTable)) {
            throw new TrinoException(NOT_SUPPORTED, "Table '%s' does not support INSERT".formatted(gitTable.getName()));
        }

        RepositorySpec spec = manager.requireCurrentRegistration(handle.schemaName(), handle.registrationId());
        guard.requireWritable(spec);
        boolean push = guard.resolvePush(session, spec);

        List<GitColumnHandle> inputColumns = columns.stream()
                .map(GitColumnHandle.class::cast)
                .collect(toImmutableList());
        validateRequiredInsertColumns(gitTable, inputColumns);

        GitInsertTableHandle.Builder builder = GitInsertTableHandle.builder(handle.schemaName(), handle.tableName())
                .setInputColumns(inputColumns)
                .setMaxWritePayloadBytes(guard.getMaxWritePayloadBytes())
                .setRegistrationId(Optional.of(spec.registrationId()));

        if (gitTable == GitClient.Table.FILES) {
            guard.formatCommitMessage(Optional.empty(), session, "Trino write");
            BranchHead head = writer.captureBranchHead(
                    handle.schemaName(),
                    session,
                    Optional.empty(),
                    GitSessionProperties.isCreateBranchIfMissing(session));
            builder.setTargetBranchRef(Optional.of(head.fullRefName()))
                    .setExpectedOldOid(Optional.of(head.objectId().getName()));
        }
        else if (gitTable == GitClient.Table.NOTES) {
            guard.formatCommitMessage(Optional.empty(), session, "Notes updated by Trino");
        }
        else if ((gitTable == GitClient.Table.OBJECTS || gitTable == GitClient.Table.COMMITS)
                && spec.mode() == RepositoryMode.REMOTE_CLONE
                && push) {
            throw new TrinoException(
                    INVALID_ARGUMENTS,
                    "Cannot push unreferenced %s without a ref in remote_clone repository '%s' (set session property push=false to stage locally or use local_direct)".formatted(
                            gitTable.getName(),
                            handle.schemaName()));
        }

        return builder.build();
    }

    @Override
    public Optional<ConnectorOutputMetadata> finishInsert(
            ConnectorSession session,
            ConnectorInsertTableHandle insertHandle,
            List<ConnectorTableHandle> sourceTableHandles,
            Collection<Slice> fragments,
            Collection<ComputedStatistics> computedStatistics)
    {
        GitInsertTableHandle handle = (GitInsertTableHandle) insertHandle;
        if (fragments.isEmpty()) {
            return Optional.empty();
        }
        GitWriter writer = requireWriter();
        GitClient.Table gitTable = GitClient.Table.fromName(handle.tableName());
        long maxPayload = handle.maxWritePayloadBytes();
        Optional<String> registrationId = handle.registrationId();

        switch (gitTable) {
            case BRANCHES -> {
                List<BranchFragmentMutation> mutations = GitWriteFragmentCodec.decodeBranches(fragments, maxPayload, GitWriter.MAX_CHANGES_PER_COMMIT);
                applyBranchMutations(writer, handle.schemaName(), session, registrationId, mutations);
            }
            case TAGS -> {
                List<TagFragmentMutation> mutations = GitWriteFragmentCodec.decodeTags(fragments, maxPayload, GitWriter.MAX_CHANGES_PER_COMMIT);
                applyTagMutations(writer, handle.schemaName(), session, registrationId, mutations);
            }
            case NOTES -> {
                List<NoteFragmentMutation> mutations = GitWriteFragmentCodec.decodeNotes(fragments, maxPayload, GitWriter.MAX_CHANGES_PER_COMMIT);
                applyNoteMutations(writer, handle.schemaName(), session, registrationId, mutations);
            }
            case FILES -> {
                List<FileFragmentMutation> mutations = GitWriteFragmentCodec.decodeFiles(fragments, maxPayload, GitWriter.MAX_CHANGES_PER_COMMIT);
                applyFileMutations(writer, handle.schemaName(), session, registrationId, handle.targetBranchRef(), handle.expectedOldOid(), mutations);
            }
            case OBJECTS -> {
                List<byte[]> blobs = GitWriteFragmentCodec.decodeObjects(fragments, maxPayload, GitWriter.MAX_CHANGES_PER_COMMIT);
                ObjectInsertRequest.Builder request = ObjectInsertRequest.builder(handle.schemaName(), session)
                        .setBlobs(blobs);
                registrationId.ifPresent(request::setExpectedRegistrationId);
                writer.insertObjects(request.build());
            }
            case COMMITS -> {
                List<CommitFragmentRecord> records = GitWriteFragmentCodec.decodeCommits(fragments, maxPayload, GitWriter.MAX_CHANGES_PER_COMMIT);
                applyCommitInserts(writer, handle.schemaName(), session, registrationId, records);
            }
            default -> throw new TrinoException(NOT_SUPPORTED, "Table '%s' does not support INSERT".formatted(gitTable.getName()));
        }
        return Optional.empty();
    }

    @Override
    public RowChangeParadigm getRowChangeParadigm(ConnectorSession session, ConnectorTableHandle tableHandle)
    {
        requireMergeableTable((GitTableHandle) tableHandle);
        return CHANGE_ONLY_UPDATED_COLUMNS;
    }

    @Override
    public ColumnHandle getMergeRowIdColumnHandle(ConnectorSession session, ConnectorTableHandle tableHandle)
    {
        GitClient.Table gitTable = requireMergeableTable((GitTableHandle) tableHandle);
        TableColumn<?> rowIdColumn = gitClient.getReader(gitTable).getMergeRowIdColumn()
                .orElseThrow(() -> new TrinoException(NOT_SUPPORTED, "Table '%s' does not support UPDATE, DELETE, or MERGE".formatted(gitTable.getName())));
        return new GitColumnHandle(rowIdColumn.column().name(), rowIdColumn.column().type(), -1);
    }

    @Override
    public ConnectorMergeTableHandle beginMerge(
            ConnectorSession session,
            ConnectorTableHandle tableHandle,
            Map<Integer, Collection<ColumnHandle>> updateCaseColumns,
            RetryMode retryMode)
    {
        GitTableHandle handle = (GitTableHandle) tableHandle;
        GitWriter writer = requireWriter();
        GitWriteGuard guard = requireWriteGuard();
        GitRepositoryManager manager = requireRepositoryManager();

        guard.validateRetryMode(retryMode);
        GitClient.Table gitTable = requireMergeableTable(handle);

        RepositorySpec spec = manager.requireCurrentRegistration(handle.schemaName(), handle.registrationId());
        guard.requireWritable(spec);
        guard.resolvePush(session, spec);

        Map<Integer, List<String>> updateCaseColumnNames = validateUpdateCaseColumns(gitTable, updateCaseColumns);
        if (gitTable == GitClient.Table.TAGS && !updateCaseColumnNames.isEmpty()) {
            guard.checkForceUpdateAllowed(true, GitSessionProperties.isAllowForceUpdate(session));
        }

        GitTableHandle effectiveTableHandle = handle.withRegistrationId(Optional.of(spec.registrationId()));
        Optional<String> targetBranchRef = Optional.empty();
        Optional<String> expectedOldOid = Optional.empty();
        if (gitTable == GitClient.Table.FILES) {
            guard.formatCommitMessage(Optional.empty(), session, "Trino write");
            BranchHead head = writer.captureBranchHeadForMerge(
                    handle.schemaName(),
                    session,
                    GitSessionProperties.isCreateBranchIfMissing(session));
            effectiveTableHandle = effectiveTableHandle.withPinnedCommitId(Optional.of(head.objectId().getName()));
            targetBranchRef = Optional.of(head.fullRefName());
            expectedOldOid = Optional.of(head.objectId().getName());
        }
        else {
            if (gitTable == GitClient.Table.NOTES) {
                guard.formatCommitMessage(Optional.empty(), session, "Notes updated by Trino");
            }
            writer.prepareRefMerge(handle.schemaName());
        }

        List<GitColumnHandle> dataColumns = getColumnHandles(session, effectiveTableHandle).values().stream()
                .map(GitColumnHandle.class::cast)
                .collect(toImmutableList());
        GitColumnHandle rowIdColumn = (GitColumnHandle) getMergeRowIdColumnHandle(session, effectiveTableHandle);

        return GitMergeTableHandle.builder(effectiveTableHandle, rowIdColumn)
                .setDataColumns(dataColumns)
                .setUpdateCaseColumnNames(updateCaseColumnNames)
                .setTargetBranchRef(targetBranchRef)
                .setExpectedOldOid(expectedOldOid)
                .setMaxWritePayloadBytes(guard.getMaxWritePayloadBytes())
                .build();
    }

    @Override
    public Optional<ConnectorOutputMetadata> finishMerge(
            ConnectorSession session,
            ConnectorMergeTableHandle mergeTableHandle,
            List<ConnectorTableHandle> sourceTableHandles,
            Collection<Slice> fragments,
            Collection<ComputedStatistics> computedStatistics)
    {
        GitMergeTableHandle handle = (GitMergeTableHandle) mergeTableHandle;
        if (fragments.isEmpty()) {
            return Optional.empty();
        }
        GitWriter writer = requireWriter();
        GitTableHandle tableHandle = handle.getTableHandle();
        GitClient.Table gitTable = GitClient.Table.fromName(tableHandle.tableName());
        long maxPayload = handle.maxWritePayloadBytes();
        Optional<String> registrationId = tableHandle.registrationId();

        switch (gitTable) {
            case BRANCHES -> {
                List<BranchFragmentMutation> mutations = GitWriteFragmentCodec.decodeBranches(fragments, maxPayload, GitWriter.MAX_CHANGES_PER_COMMIT);
                applyBranchMutations(writer, tableHandle.schemaName(), session, registrationId, mutations);
            }
            case TAGS -> {
                List<TagFragmentMutation> mutations = GitWriteFragmentCodec.decodeTags(fragments, maxPayload, GitWriter.MAX_CHANGES_PER_COMMIT);
                applyTagMutations(writer, tableHandle.schemaName(), session, registrationId, mutations);
            }
            case NOTES -> {
                List<NoteFragmentMutation> mutations = GitWriteFragmentCodec.decodeNotes(fragments, maxPayload, GitWriter.MAX_CHANGES_PER_COMMIT);
                applyNoteMutations(writer, tableHandle.schemaName(), session, registrationId, mutations);
            }
            case FILES -> {
                List<FileFragmentMutation> mutations = GitWriteFragmentCodec.decodeFiles(fragments, maxPayload, GitWriter.MAX_CHANGES_PER_COMMIT);
                applyFileMutations(writer, tableHandle.schemaName(), session, registrationId, handle.targetBranchRef(), handle.expectedOldOid(), mutations);
            }
            default -> throw new TrinoException(NOT_SUPPORTED, "Table '%s' does not support UPDATE, DELETE, or MERGE".formatted(gitTable.getName()));
        }
        return Optional.empty();
    }

    private GitWriter requireWriter()
    {
        return gitWriter.orElseThrow(() -> new TrinoException(NOT_SUPPORTED, "Write operations are not configured"));
    }

    private GitWriteGuard requireWriteGuard()
    {
        return writeGuard.orElseThrow(() -> new TrinoException(NOT_SUPPORTED, "Write operations are not configured"));
    }

    private GitRepositoryManager requireRepositoryManager()
    {
        return repositoryManager.orElseThrow(() -> new TrinoException(NOT_SUPPORTED, "Write operations are not configured"));
    }

    private static boolean isInsertableTable(GitClient.Table table)
    {
        return switch (table) {
            case BRANCHES, TAGS, NOTES, FILES, OBJECTS, COMMITS -> true;
            default -> false;
        };
    }

    private static GitClient.Table requireMergeableTable(GitTableHandle handle)
    {
        if (handle.tableFunction().isPresent()) {
            throw new TrinoException(NOT_SUPPORTED, "Cannot modify table function output");
        }
        if (handle.version().isPresent()) {
            throw new TrinoException(NOT_SUPPORTED, "Cannot modify a time-travel snapshot of table '%s'".formatted(handle.tableName()));
        }
        GitClient.Table gitTable = GitClient.Table.fromName(handle.tableName());
        return switch (gitTable) {
            case BRANCHES, TAGS, NOTES, FILES -> gitTable;
            case OBJECTS, COMMITS -> throw new TrinoException(NOT_SUPPORTED, "Table '%s' only supports INSERT".formatted(gitTable.getName()));
            default -> throw new TrinoException(NOT_SUPPORTED, "Table '%s' does not support UPDATE, DELETE, or MERGE".formatted(gitTable.getName()));
        };
    }

    private static void validateRequiredInsertColumns(GitClient.Table table, List<GitColumnHandle> inputColumns)
    {
        Set<String> names = inputColumns.stream()
                .map(GitColumnHandle::columnName)
                .collect(toImmutableSet());
        switch (table) {
            case BRANCHES -> {
                if (!names.contains("object_id") || (!names.contains("name") && !names.contains("short_name"))) {
                    throw new TrinoException(INVALID_ARGUMENTS, "INSERT into 'branches' requires 'object_id' and 'name' (or 'short_name')");
                }
            }
            case TAGS -> {
                if (!names.contains("name") || !names.contains("object_id")) {
                    throw new TrinoException(INVALID_ARGUMENTS, "INSERT into 'tags' requires 'name' and 'object_id'");
                }
            }
            case NOTES -> {
                if (!names.contains("target_object_id") || !names.contains("contents")) {
                    throw new TrinoException(INVALID_ARGUMENTS, "INSERT into 'notes' requires 'target_object_id' and 'contents'");
                }
            }
            case FILES -> {
                if (!names.contains("path") || (!names.contains("contents") && !names.contains("text"))) {
                    throw new TrinoException(INVALID_ARGUMENTS, "INSERT into 'files' requires 'path' and either 'contents' or 'text'");
                }
            }
            case OBJECTS -> {
                if (!names.contains("contents") && !names.contains("text")) {
                    throw new TrinoException(INVALID_ARGUMENTS, "INSERT into 'objects' requires either 'contents' or 'text'");
                }
            }
            case COMMITS -> {
                if (!names.contains("tree_id") || !names.contains("message")) {
                    throw new TrinoException(INVALID_ARGUMENTS, "INSERT into 'commits' requires 'tree_id' and 'message'");
                }
            }
            default -> throw new TrinoException(NOT_SUPPORTED, "Table '%s' does not support INSERT".formatted(table.getName()));
        }
    }

    private static Map<Integer, List<String>> validateUpdateCaseColumns(
            GitClient.Table table,
            Map<Integer, Collection<ColumnHandle>> updateCaseColumns)
    {
        Set<String> allowed = switch (table) {
            case BRANCHES -> BRANCH_UPDATABLE_COLUMNS;
            case TAGS -> TAG_UPDATABLE_COLUMNS;
            case NOTES -> NOTE_UPDATABLE_COLUMNS;
            case FILES -> FILE_UPDATABLE_COLUMNS;
            default -> Set.of();
        };
        Map<Integer, List<String>> result = new LinkedHashMap<>();
        for (Map.Entry<Integer, Collection<ColumnHandle>> entry : updateCaseColumns.entrySet()) {
            ImmutableList.Builder<String> colNames = ImmutableList.builder();
            for (ColumnHandle columnHandle : entry.getValue()) {
                String colName = ((GitColumnHandle) columnHandle).columnName();
                if (!allowed.contains(colName)) {
                    throw new TrinoException(
                            NOT_SUPPORTED,
                            "Column '%s' cannot be updated in table '%s'".formatted(colName, table.getName()));
                }
                colNames.add(colName);
            }
            result.put(entry.getKey(), colNames.build());
        }
        return result;
    }

    private static void applyBranchMutations(
            GitWriter writer,
            String schemaName,
            ConnectorSession session,
            Optional<String> expectedRegistrationId,
            List<BranchFragmentMutation> mutations)
    {
        if (mutations.isEmpty()) {
            return;
        }
        List<RefBatchEntry> entries = new ArrayList<>(mutations.size());
        for (BranchFragmentMutation mutation : mutations) {
            RefBatchEntry.RefAction action = switch (mutation.action()) {
                case INSERT -> RefBatchEntry.RefAction.CREATE;
                case UPDATE -> RefBatchEntry.RefAction.UPDATE;
                case DELETE -> RefBatchEntry.RefAction.DELETE;
            };
            RefBatchEntry.Builder entry = RefBatchEntry.builder(mutation.fullRefName(), action);
            mutation.expectedOldOid().ifPresent(oid -> entry.setExpectedOldOid(ObjectId.fromString(oid)));
            if (mutation.action() != BranchAction.DELETE) {
                entry.setNewOid(ObjectId.fromString(mutation.newOid().orElseThrow()));
            }
            if (mutation.action() == BranchAction.UPDATE) {
                entry.setAllowForce(true);
            }
            entries.add(entry.build());
        }
        RefBatchRequest.Builder request = RefBatchRequest.builder(schemaName, session)
                .setEntries(entries);
        expectedRegistrationId.ifPresent(request::setExpectedRegistrationId);
        writer.applyRefBatch(request.build());
    }

    private static void applyTagMutations(
            GitWriter writer,
            String schemaName,
            ConnectorSession session,
            Optional<String> expectedRegistrationId,
            List<TagFragmentMutation> mutations)
    {
        if (mutations.isEmpty()) {
            return;
        }
        List<TagMutation> tagMutations = new ArrayList<>(mutations.size());
        for (TagFragmentMutation mutation : mutations) {
            TagMutation.TagAction action = switch (mutation.action()) {
                case CREATE -> TagMutation.TagAction.CREATE;
                case UPDATE -> TagMutation.TagAction.UPDATE;
                case DELETE -> TagMutation.TagAction.DELETE;
            };
            TagMutation.Builder builder = TagMutation.builder(mutation.fullRefName(), action);
            mutation.expectedOldOid().ifPresent(oid -> builder.setExpectedOldOid(ObjectId.fromString(oid)));
            mutation.explicitTargetOid().ifPresent(oid -> builder.setExplicitTargetOid(ObjectId.fromString(oid)));
            if (mutation.annotated()) {
                AnnotatedTagSpec.Builder tagSpec = AnnotatedTagSpec.builder(mutation.message().orElseThrow());
                mutation.taggerName().ifPresent(tagSpec::setTaggerName);
                mutation.taggerEmail().ifPresent(tagSpec::setTaggerEmail);
                mutation.tagTimeMillis().ifPresent(millis -> tagSpec.setTagTime(Instant.ofEpochMilli(millis)));
                mutation.tagZoneId().ifPresent(zone -> tagSpec.setTagZone(ZoneId.of(zone)));
                builder.setAnnotatedTag(tagSpec.build());
            }
            tagMutations.add(builder.build());
        }
        TagBatchRequest.Builder request = TagBatchRequest.builder(schemaName, session)
                .setMutations(tagMutations);
        expectedRegistrationId.ifPresent(request::setExpectedRegistrationId);
        writer.applyTagBatch(request.build());
    }

    private static void applyNoteMutations(
            GitWriter writer,
            String schemaName,
            ConnectorSession session,
            Optional<String> expectedRegistrationId,
            List<NoteFragmentMutation> mutations)
    {
        if (mutations.isEmpty()) {
            return;
        }
        List<NoteMutation> noteMutations = new ArrayList<>(mutations.size());
        for (NoteFragmentMutation mutation : mutations) {
            NoteMutation.NoteAction action = switch (mutation.action()) {
                case INSERT -> NoteMutation.NoteAction.INSERT;
                case UPDATE -> NoteMutation.NoteAction.UPDATE;
                case DELETE -> NoteMutation.NoteAction.DELETE;
            };
            NoteMutation.Builder builder = NoteMutation.builder(
                    mutation.noteRef(),
                    ObjectId.fromString(mutation.targetObjectId()),
                    action);
            mutation.expectedNoteObjectId().ifPresent(oid -> builder.setExpectedNoteObjectId(ObjectId.fromString(oid)));
            mutation.contents().ifPresent(builder::setContents);
            noteMutations.add(builder.build());
        }
        NoteBatchRequest.Builder request = NoteBatchRequest.builder(schemaName, session)
                .setMutations(noteMutations);
        expectedRegistrationId.ifPresent(request::setExpectedRegistrationId);
        writer.applyNoteBatch(request.build());
    }

    private static void applyFileMutations(
            GitWriter writer,
            String schemaName,
            ConnectorSession session,
            Optional<String> expectedRegistrationId,
            Optional<String> targetBranchRef,
            Optional<String> expectedOldOid,
            List<FileFragmentMutation> mutations)
    {
        if (mutations.isEmpty()) {
            return;
        }
        Set<String> mutatedSourcePaths = new LinkedHashSet<>();
        Set<String> deletedPaths = new LinkedHashSet<>();
        Map<String, FileFragmentMutation> writesByPath = new LinkedHashMap<>();
        for (FileFragmentMutation mutation : mutations) {
            if (mutation.sourcePath().isPresent() && !mutatedSourcePaths.add(mutation.sourcePath().orElseThrow())) {
                throw new TrinoException(
                        GIT_CONFLICT,
                        "Conflicting mutations targeting the same existing file: " + mutation.sourcePath().orElseThrow());
            }
            if (mutation.action() == FileAction.DELETE) {
                if (!deletedPaths.add(mutation.path())) {
                    throw new TrinoException(GIT_CONFLICT, "Duplicate delete for path in the same commit: " + mutation.path());
                }
                continue;
            }
            boolean isRename = mutation.sourcePath().isPresent() && !mutation.sourcePath().orElseThrow().equals(mutation.path());
            if (isRename) {
                deletedPaths.add(mutation.sourcePath().orElseThrow());
            }
            if (writesByPath.putIfAbsent(mutation.path(), mutation) != null) {
                throw new TrinoException(GIT_CONFLICT, "Duplicate path mutation in the same commit: " + mutation.path());
            }
        }

        List<FileChange> changes = new ArrayList<>(deletedPaths.size() + writesByPath.size());
        for (String deletedPath : deletedPaths) {
            if (!writesByPath.containsKey(deletedPath)) {
                changes.add(FileChange.delete(deletedPath));
            }
        }
        for (FileFragmentMutation write : writesByPath.values()) {
            FileMode mode = FileMode.fromBits(write.fileModeBits());
            boolean isRenameTarget = write.sourcePath().isPresent() && !write.sourcePath().orElseThrow().equals(write.path());
            boolean requireNotExists = (write.action() == FileAction.CREATE || isRenameTarget)
                    && !deletedPaths.contains(write.path());
            if (write.action() == FileAction.COPY_BLOB) {
                changes.add(FileChange.copyBlob(
                        write.path(),
                        mode,
                        ObjectId.fromString(write.existingBlobId().orElseThrow()),
                        requireNotExists));
            }
            else if (requireNotExists) {
                changes.add(FileChange.create(write.path(), mode, write.bytes().orElseThrow().getBytes()));
            }
            else {
                changes.add(FileChange.upsert(write.path(), mode, write.bytes().orElseThrow().getBytes()));
            }
        }

        CommitRequest.Builder request = CommitRequest.builder(schemaName, session)
                .setChanges(changes);
        expectedRegistrationId.ifPresent(request::setExpectedRegistrationId);
        if (targetBranchRef.isPresent() && expectedOldOid.isPresent()) {
            request.setBranchHead(new BranchHead(targetBranchRef.orElseThrow(), ObjectId.fromString(expectedOldOid.orElseThrow())));
        }
        else {
            targetBranchRef.ifPresent(request::setBranch);
        }
        writer.commitFiles(request.build());
    }

    private static void applyCommitInserts(
            GitWriter writer,
            String schemaName,
            ConnectorSession session,
            Optional<String> expectedRegistrationId,
            List<CommitFragmentRecord> records)
    {
        if (records.isEmpty()) {
            return;
        }
        List<PlumbingCommitSpec> specs = new ArrayList<>(records.size());
        for (CommitFragmentRecord record : records) {
            PlumbingCommitSpec.Builder spec = PlumbingCommitSpec.builder(
                    ObjectId.fromString(record.treeId()),
                    record.message());
            spec.setParents(record.parents().stream().map(ObjectId::fromString).collect(toImmutableList()));
            record.authorName().ifPresent(spec::setAuthorName);
            record.authorEmail().ifPresent(spec::setAuthorEmail);
            record.authorTimeMillis().ifPresent(millis -> spec.setAuthorTime(Instant.ofEpochMilli(millis)));
            record.authorZoneId().ifPresent(zone -> spec.setAuthorZone(ZoneId.of(zone)));
            record.committerName().ifPresent(spec::setCommitterName);
            record.committerEmail().ifPresent(spec::setCommitterEmail);
            record.commitTimeMillis().ifPresent(millis -> spec.setCommitTime(Instant.ofEpochMilli(millis)));
            record.commitZoneId().ifPresent(zone -> spec.setCommitZone(ZoneId.of(zone)));
            specs.add(spec.build());
        }
        CommitInsertRequest.Builder request = CommitInsertRequest.builder(schemaName, session)
                .setCommits(specs);
        expectedRegistrationId.ifPresent(request::setExpectedRegistrationId);
        writer.insertCommits(request.build());
    }

    @Override
    public ConnectorTableProperties getTableProperties(ConnectorSession session, ConnectorTableHandle table)
    {
        return new ConnectorTableProperties();
    }

    @Override
    public TableStatistics getTableStatistics(ConnectorSession session, ConnectorTableHandle tableHandle)
    {
        GitTableHandle handle = (GitTableHandle) tableHandle;
        if (handle.tableFunction().isPresent()) {
            return TableStatistics.empty();
        }
        GitTable table = gitClient.getTable(handle.schemaName(), handle.tableName());
        if (table == null) {
            return TableStatistics.empty();
        }
        return tableStatistics
                .map(stats -> stats.getTableStatistics(handle, table))
                .orElse(TableStatistics.empty());
    }

    @Override
    public Optional<LimitApplicationResult<ConnectorTableHandle>> applyLimit(ConnectorSession session, ConnectorTableHandle tableHandle, long limit)
    {
        GitTableHandle handle = (GitTableHandle) tableHandle;
        if (handle.limit().isPresent() && handle.limit().orElseThrow() <= limit) {
            return Optional.empty();
        }
        return Optional.of(new LimitApplicationResult<>(
                handle.withLimit(OptionalLong.of(limit)),
                false,
                false));
    }

    @Override
    public Optional<ConstraintApplicationResult<ConnectorTableHandle>> applyFilter(ConnectorSession session, ConnectorTableHandle table, Constraint constraint)
    {
        GitTableHandle handle = (GitTableHandle) table;
        if (handle.tableFunction().isPresent()) {
            return applyTableFunctionFilter(handle, handle.tableFunction().orElseThrow(), constraint);
        }
        GitClient.Table gitTable = GitClient.Table.fromName(handle.tableName());

        TupleDomain<GitColumnHandle> summary = constraint.getSummary().transformKeys(GitColumnHandle.class::cast);
        TupleDomain<GitColumnHandle> pushedDown = summary.filter((column, domain) -> isPushable(gitTable, column, domain));
        TupleDomain<GitColumnHandle> newConstraint = handle.constraint().intersect(pushedDown);
        if (newConstraint.equals(handle.constraint())) {
            return Optional.empty();
        }

        TupleDomain<ColumnHandle> unenforced = summary
                .filter((column, domain) -> !isEnforced(gitTable, column, domain))
                .transformKeys(ColumnHandle.class::cast);
        return Optional.of(new ConstraintApplicationResult<>(
                handle.withConstraint(newConstraint),
                unenforced,
                constraint.getExpression(),
                false));
    }

    private Optional<ConstraintApplicationResult<ConnectorTableHandle>> applyTableFunctionFilter(
            GitTableHandle handle,
            GitTableFunctionSpec spec,
            Constraint constraint)
    {
        TupleDomain<GitColumnHandle> summary = constraint.getSummary().transformKeys(GitColumnHandle.class::cast);
        TupleDomain<GitColumnHandle> pushedDown = summary.filter((column, domain) -> isPushableForTableFunction(spec.kind(), column, domain));
        TupleDomain<GitColumnHandle> newConstraint = handle.constraint().intersect(pushedDown);
        if (newConstraint.equals(handle.constraint())) {
            return Optional.empty();
        }
        TupleDomain<ColumnHandle> unenforced = summary.transformKeys(ColumnHandle.class::cast);
        return Optional.of(new ConstraintApplicationResult<>(
                handle.withConstraint(newConstraint),
                unenforced,
                constraint.getExpression(),
                false));
    }

    private static boolean isPushableForTableFunction(GitTableFunctionSpec.Kind kind, GitColumnHandle column, Domain domain)
    {
        String name = column.columnName();
        return switch (kind) {
            case DIFF -> ("path_name".equals(name) && isPathMatch(domain))
                    || (("old_path_name".equals(name) || "change_type".equals(name)) && isDiscreteNonNull(domain));
            case TREE -> ("path".equals(name) && isPathMatch(domain))
                    || ("depth".equals(name) && isDepthBounded(domain));
            case GREP -> "path".equals(name) && isPathMatch(domain);
            case LOG, BLAME -> false;
        };
    }

    private static boolean isDiscreteNonNull(Domain domain)
    {
        return !domain.isNullAllowed() && domain.isNullableDiscreteSet();
    }

    private static boolean isPathMatch(Domain domain)
    {
        return !domain.isNullAllowed()
                && domain.getType() instanceof VarcharType
                && (domain.isNullableDiscreteSet() || extractDirectoryPrefix(domain).isPresent());
    }

    private static boolean isDepthBounded(Domain domain)
    {
        return !domain.isNullAllowed()
                && !domain.isAll()
                && !domain.isNone()
                && domain.getType().isOrderable()
                && !domain.getValues().getRanges().getSpan().isHighUnbounded();
    }

    private GitTable resolveTable(GitTableHandle handle)
    {
        if (!gitClient.hasSchema(handle.schemaName())) {
            return null;
        }
        if (handle.tableFunction().isPresent()) {
            return GitTableFunctions.getTable(handle.tableFunction().orElseThrow().kind(), gitClient.getTypeManager());
        }
        return gitClient.getTable(handle.schemaName(), handle.tableName());
    }

    public static Optional<List<String>> getIds(TupleDomain<GitColumnHandle> constraint, String idColumn)
    {
        Optional<List<String>> values = getValues(constraint, idColumn, true);
        // ids are never null, and always are lowercase, full length object ids,
        // so other values can never match and can be ignored
        return values.map(ids -> ids.stream()
                .filter(OBJECT_ID)
                .sorted()
                .collect(toImmutableList()));
    }

    public static Optional<List<String>> getPaths(TupleDomain<GitColumnHandle> constraint, String pathColumn)
    {
        // diff_stats.path_name is NULL for deleted files, so domains allowing NULL cannot skip files
        return getValues(constraint, pathColumn, false);
    }

    public static Optional<String> getPathPrefix(TupleDomain<GitColumnHandle> constraint, String pathColumn)
    {
        if (constraint.isNone() || constraint.isAll()) {
            return Optional.empty();
        }
        Optional<Domain> domain = findDomain(constraint, pathColumn);
        if (domain.isEmpty() || domain.orElseThrow().isNullAllowed() || domain.orElseThrow().isNullableDiscreteSet()) {
            return Optional.empty();
        }
        return extractDirectoryPrefix(domain.orElseThrow());
    }

    public static OptionalInt getMaxDepth(TupleDomain<GitColumnHandle> constraint)
    {
        if (constraint.isNone() || constraint.isAll()) {
            return OptionalInt.empty();
        }
        Optional<Domain> domain = findDomain(constraint, "depth");
        if (domain.isEmpty() || domain.orElseThrow().isNullAllowed() || domain.orElseThrow().isAll() || domain.orElseThrow().isNone() || !domain.orElseThrow().getType().isOrderable()) {
            return OptionalInt.empty();
        }
        Range span = domain.orElseThrow().getValues().getRanges().getSpan();
        if (span.isHighUnbounded()) {
            return OptionalInt.empty();
        }
        long high = (long) span.getHighBoundedValue();
        if (!span.isHighInclusive()) {
            high--;
        }
        return OptionalInt.of((int) Math.min(Integer.MAX_VALUE, Math.max(-1, high)));
    }

    public static Optional<Set<String>> getChangeTypes(TupleDomain<GitColumnHandle> constraint)
    {
        return getValues(constraint, "change_type", false).map(ImmutableSet::copyOf);
    }

    public static Optional<Set<String>> getRefNames(TupleDomain<GitColumnHandle> constraint, GitClient.Table gitTable)
    {
        String column = switch (gitTable) {
            case NOTES -> "note_ref";
            case REFLOG -> "ref_name";
            default -> "name";
        };
        return getValues(constraint, column, false).map(ImmutableSet::copyOf);
    }

    public static CommitTimeBounds getCommitTimeBounds(TupleDomain<GitColumnHandle> constraint)
    {
        if (constraint.isNone() || constraint.isAll()) {
            return CommitTimeBounds.UNBOUNDED;
        }
        Optional<Domain> domain = findDomain(constraint, "commit_time");
        if (domain.isEmpty() || domain.orElseThrow().isNullAllowed() || domain.orElseThrow().isAll() || domain.orElseThrow().isNone()) {
            return CommitTimeBounds.UNBOUNDED;
        }
        Range span = domain.orElseThrow().getValues().getRanges().getSpan();
        OptionalLong minEpochSeconds = span.isLowUnbounded()
                ? OptionalLong.empty()
                : OptionalLong.of(Math.floorDiv(unpackMillisUtc((long) span.getLowBoundedValue()), 1000L));
        OptionalLong maxEpochSeconds = span.isHighUnbounded()
                ? OptionalLong.empty()
                : OptionalLong.of(Math.floorDiv(unpackMillisUtc((long) span.getHighBoundedValue()), 1000L));
        return new CommitTimeBounds(minEpochSeconds, maxEpochSeconds);
    }

    public static Optional<List<String>> getValues(TupleDomain<GitColumnHandle> constraint, String column)
    {
        return getValues(constraint, column, true);
    }

    public record CommitTimeBounds(OptionalLong minEpochSeconds, OptionalLong maxEpochSeconds)
    {
        public static final CommitTimeBounds UNBOUNDED = new CommitTimeBounds(OptionalLong.empty(), OptionalLong.empty());

        public boolean isBounded()
        {
            return minEpochSeconds.isPresent() || maxEpochSeconds.isPresent();
        }
    }

    private static Optional<List<String>> getValues(TupleDomain<GitColumnHandle> constraint, String column, boolean ignoreNulls)
    {
        if (constraint.isNone()) {
            return Optional.of(List.of());
        }
        Optional<Domain> domain = findDomain(constraint, column);
        if (domain.isEmpty() || !domain.orElseThrow().isNullableDiscreteSet()) {
            return Optional.empty();
        }
        if (!ignoreNulls && domain.orElseThrow().isNullAllowed()) {
            return Optional.empty();
        }
        return Optional.of(domain.orElseThrow().getNullableDiscreteSet().getNonNullValues().stream()
                .map(value -> ((Slice) value).toStringUtf8())
                .collect(toImmutableList()));
    }

    private static Optional<Domain> findDomain(TupleDomain<GitColumnHandle> constraint, String column)
    {
        return constraint.getDomains().orElseThrow().entrySet().stream()
                .filter(entry -> entry.getKey().columnName().equals(column))
                .map(Map.Entry::getValue)
                .findFirst();
    }

    private static boolean isPushable(GitClient.Table gitTable, GitColumnHandle column, Domain domain)
    {
        if (isEnforced(gitTable, column, domain)) {
            return true;
        }
        String name = column.columnName();
        if (gitTable.getPathColumn().map(name::equals).orElse(false)) {
            return !domain.isNullAllowed()
                    && (domain.isNullableDiscreteSet() || extractDirectoryPrefix(domain).isPresent());
        }
        if ((gitTable == GitClient.Table.TREES || gitTable == GitClient.Table.FILES) && name.equals("depth")) {
            return !domain.isNullAllowed() && !domain.isAll() && !domain.isNone()
                    && !domain.getValues().getRanges().getSpan().isHighUnbounded();
        }
        if ((gitTable == GitClient.Table.DIFF_STATS || gitTable == GitClient.Table.DIFFS) && name.equals("old_path_name")) {
            return domain.isNullableDiscreteSet() && !domain.isNullAllowed();
        }
        if ((gitTable == GitClient.Table.COMMITS || gitTable == GitClient.Table.COMMIT_STATS) && name.equals("commit_time")) {
            return !domain.isNullAllowed() && !domain.isAll() && !domain.isNone();
        }
        return false;
    }

    private static boolean isEnforced(GitClient.Table gitTable, GitColumnHandle column, Domain domain)
    {
        String name = column.columnName();
        if (gitTable.getIdColumn().map(name::equals).orElse(false) && domain.isNullableDiscreteSet()) {
            return true;
        }
        if ((gitTable == GitClient.Table.BRANCHES || gitTable == GitClient.Table.TAGS || gitTable == GitClient.Table.REFS) && name.equals("name")) {
            return domain.isNullableDiscreteSet() && !domain.isNullAllowed();
        }
        if (gitTable == GitClient.Table.NOTES && name.equals("note_ref")) {
            return domain.isNullableDiscreteSet() && !domain.isNullAllowed();
        }
        if (gitTable == GitClient.Table.REFLOG && name.equals("ref_name")) {
            return domain.isNullableDiscreteSet() && !domain.isNullAllowed();
        }
        if ((gitTable == GitClient.Table.DIFF_STATS || gitTable == GitClient.Table.DIFFS) && name.equals("change_type")) {
            return domain.isNullableDiscreteSet() && !domain.isNullAllowed();
        }
        return false;
    }

    private static Optional<String> extractDirectoryPrefix(Domain domain)
    {
        if (!(domain.getType() instanceof VarcharType) || domain.isAll() || domain.isNone()) {
            return Optional.empty();
        }
        Range span = domain.getValues().getRanges().getSpan();
        if (span.isLowUnbounded() || span.isHighUnbounded()) {
            return Optional.empty();
        }
        String low = ((Slice) span.getLowBoundedValue()).toStringUtf8();
        String high = ((Slice) span.getHighBoundedValue()).toStringUtf8();
        int minLength = Math.min(low.length(), high.length());
        int commonLength = 0;
        while (commonLength < minLength && low.charAt(commonLength) == high.charAt(commonLength)) {
            commonLength++;
        }
        String prefix;
        // Trino represents LIKE 'dir/%' as [dir/, dir0) because '0' == '/' + 1 in ASCII;
        // require the exact exclusive upper bound so ranges like <= 'dir0' or < 'dir0z' are not narrowed
        if (commonLength > 0
                && commonLength < low.length()
                && high.length() == commonLength + 1
                && !span.isHighInclusive()
                && low.charAt(commonLength) == '/'
                && high.charAt(commonLength) == '0') {
            prefix = low.substring(0, commonLength);
        }
        else {
            int lastSlash = low.lastIndexOf('/', commonLength - 1);
            if (lastSlash <= 0) {
                return Optional.empty();
            }
            prefix = low.substring(0, lastSlash);
        }
        if (prefix.isEmpty() || prefix.startsWith("/") || prefix.endsWith("/") || prefix.contains("//")) {
            return Optional.empty();
        }
        return Optional.of(prefix);
    }
}
