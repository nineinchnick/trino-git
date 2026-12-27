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
import io.trino.spi.connector.ConnectorMetadata;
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
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.connector.TableFunctionApplicationResult;
import io.trino.spi.connector.TableNotFoundException;
import io.trino.spi.function.BoundSignature;
import io.trino.spi.function.FunctionDependencyDeclaration;
import io.trino.spi.function.FunctionId;
import io.trino.spi.function.FunctionMetadata;
import io.trino.spi.function.SchemaFunctionName;
import io.trino.spi.function.table.ConnectorTableFunctionHandle;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.Range;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.statistics.TableStatistics;
import io.trino.spi.type.LongTimestamp;
import io.trino.spi.type.LongTimestampWithTimeZone;
import io.trino.spi.type.TimestampType;
import io.trino.spi.type.TimestampWithTimeZoneType;
import io.trino.spi.type.Type;
import io.trino.spi.type.VarcharType;

import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.Collection;
import java.util.HashMap;
import java.util.Iterator;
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
import static com.google.common.collect.MoreCollectors.onlyElement;
import static io.trino.spi.StandardErrorCode.INVALID_ARGUMENTS;
import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static io.trino.spi.type.DateTimeEncoding.unpackMillisUtc;
import static io.trino.spi.type.DateType.DATE;
import static java.lang.Math.floorDiv;
import static java.util.Objects.requireNonNull;

public class GitMetadata
        implements ConnectorMetadata
{
    private static final Predicate<String> OBJECT_ID = Pattern.compile("[0-9a-f]{40}").asMatchPredicate();

    private final GitClient gitClient;
    private final List<String> schemaNames;
    private final Optional<GitTableStatistics> tableStatistics;

    @Inject
    public GitMetadata(GitClient gitClient, GitTableStatistics tableStatistics)
    {
        this.gitClient = requireNonNull(gitClient, "client is null");
        this.schemaNames = List.copyOf(gitClient.getSchemaNames());
        this.tableStatistics = Optional.of(requireNonNull(tableStatistics, "tableStatistics is null"));
    }

    GitMetadata(GitClient gitClient)
    {
        this.gitClient = requireNonNull(gitClient, "client is null");
        this.schemaNames = List.copyOf(gitClient.getSchemaNames());
        this.tableStatistics = Optional.empty();
    }

    @Override
    public List<String> listSchemaNames(ConnectorSession session)
    {
        return schemaNames;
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
        if (!gitClient.getSchemaNames().contains(tableName.getSchemaName())) {
            return null;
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
                .withVersion(version);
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
        if (optionalSchemaName.isPresent() && !gitClient.getSchemaNames().contains(optionalSchemaName.orElseThrow())) {
            return List.of();
        }
        Collection<String> selectedSchemas = optionalSchemaName.map(List::of).orElse(schemaNames);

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
        if (!gitClient.getSchemaNames().contains(tableName.getSchemaName())) {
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
        return gitTable.columnsMetadata().stream()
                .filter(column -> column.getName().equals(columnName))
                .collect(onlyElement());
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
        if (!gitClient.getSchemaNames().contains(handle.schemaName())) {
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
