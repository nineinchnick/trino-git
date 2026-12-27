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

import com.google.common.base.Splitter;
import com.google.common.collect.ImmutableSet;
import io.airlift.slice.Slice;
import io.trino.plugin.base.classloader.ClassLoaderSafeConnectorTableFunction;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.ColumnSchema;
import io.trino.spi.connector.ConnectorAccessControl;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ConnectorTransactionHandle;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.function.table.AbstractConnectorTableFunction;
import io.trino.spi.function.table.Argument;
import io.trino.spi.function.table.ConnectorTableFunction;
import io.trino.spi.function.table.Descriptor;
import io.trino.spi.function.table.ScalarArgument;
import io.trino.spi.function.table.ScalarArgumentSpecification;
import io.trino.spi.function.table.TableFunctionAnalysis;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.type.TypeManager;
import pl.net.was.trino.git.GitTableFunctionSpec.Kind;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.Set;
import java.util.function.Function;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.spi.StandardErrorCode.INVALID_FUNCTION_ARGUMENT;
import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static io.trino.spi.function.table.ReturnTypeSpecification.GenericTable.GENERIC_TABLE;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_SECONDS;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static java.util.Locale.ENGLISH;
import static org.eclipse.jgit.lib.Constants.HEAD;

public final class GitTableFunctions
{
    public static final String SCHEMA_NAME = "system";

    private static final List<ColumnSchema> COMMIT_COLUMNS = toColumnSchemas(new CommitsTable().getColumns());
    private static final List<ColumnSchema> DIFF_COLUMNS = toColumnSchemas(DiffsTable.COLUMNS);
    private static final List<ColumnSchema> BLAME_COMMIT_COLUMNS = List.of(
            ColumnSchema.builder().setName("object_id").setType(VARCHAR).build(),
            ColumnSchema.builder().setName("author_name").setType(VARCHAR).build(),
            ColumnSchema.builder().setName("author_email").setType(VARCHAR).build(),
            ColumnSchema.builder().setName("author_time").setType(TIMESTAMP_TZ_SECONDS).build());
    private static final List<ColumnSchema> BLAME_FILE_COLUMNS = List.of(
            ColumnSchema.builder().setName("path").setType(VARCHAR).build(),
            ColumnSchema.builder().setName("text").setType(VARCHAR).build());
    private static final List<ColumnSchema> GREP_FILE_COLUMNS = List.of(
            ColumnSchema.builder().setName("path").setType(VARCHAR).build(),
            ColumnSchema.builder().setName("object_id").setType(VARCHAR).build(),
            ColumnSchema.builder().setName("text").setType(VARCHAR).build());

    private GitTableFunctions() {}

    static Set<ConnectorTableFunction> createTableFunctions(Function<String, Optional<RepositorySpec>> specLookup, TypeManager typeManager)
    {
        ClassLoader classLoader = GitTableFunctions.class.getClassLoader();
        return ImmutableSet.<ConnectorTableFunction>builder()
                .add(new ClassLoaderSafeConnectorTableFunction(new LogFunction(specLookup, typeManager), classLoader))
                .add(new ClassLoaderSafeConnectorTableFunction(new DiffFunction(specLookup, typeManager), classLoader))
                .add(new ClassLoaderSafeConnectorTableFunction(new BlameFunction(specLookup, typeManager), classLoader))
                .add(new ClassLoaderSafeConnectorTableFunction(new TreeFunction(specLookup, typeManager), classLoader))
                .add(new ClassLoaderSafeConnectorTableFunction(new GrepFunction(specLookup, typeManager), classLoader))
                .build();
    }

    static GitTable getTable(Kind kind, TypeManager typeManager)
    {
        return switch (kind) {
            case LOG -> toGitTable(kind, LogTableFunctionReader.COLUMNS);
            case DIFF -> toGitTable(kind, DiffTableFunctionReader.COLUMNS);
            case BLAME -> toGitTable(kind, BlameTableFunctionReader.COLUMNS);
            case TREE -> toGitTable(kind, TreeTableFunctionReader.buildColumns(typeManager));
            case GREP -> toGitTable(kind, GrepTableFunctionReader.COLUMNS);
        };
    }

    private static GitTable toGitTable(Kind kind, List<? extends TableColumn<?>> columns)
    {
        return new GitTable(
                kind.syntheticTableName(),
                columns.stream().map(TableColumn::column).collect(toImmutableList()));
    }

    private static Descriptor toDescriptor(GitTable table)
    {
        return new Descriptor(table.columnsMetadata().stream()
                .map(column -> new Descriptor.Field(column.getName(), Optional.of(column.getType())))
                .collect(toImmutableList()));
    }

    private static RepositorySpec requireSchemaSpec(Map<String, Argument> arguments, Function<String, Optional<RepositorySpec>> specLookup)
    {
        String schema = requireNonEmptyString(arguments, "SCHEMA");
        return specLookup.apply(schema)
                .orElseThrow(() -> new TrinoException(INVALID_FUNCTION_ARGUMENT, "Unknown repository schema: " + schema));
    }

    private static String requireNonEmptyString(Map<String, Argument> arguments, String name)
    {
        Optional<String> value = optionalString(arguments, name);
        if (value.isEmpty() || value.orElseThrow().isEmpty()) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "Argument '%s' must not be null or empty".formatted(name.toLowerCase(ENGLISH)));
        }
        return value.orElseThrow();
    }

    private static Optional<String> optionalString(Map<String, Argument> arguments, String name)
    {
        ScalarArgument argument = (ScalarArgument) arguments.get(name);
        if (argument == null || argument.getValue() == null) {
            return Optional.empty();
        }
        return Optional.of(((Slice) argument.getValue()).toStringUtf8());
    }

    private static boolean booleanArg(Map<String, Argument> arguments, String name, boolean defaultValue)
    {
        ScalarArgument argument = (ScalarArgument) arguments.get(name);
        if (argument == null || argument.getValue() == null) {
            return defaultValue;
        }
        return (Boolean) argument.getValue();
    }

    private static OptionalLong optionalLong(Map<String, Argument> arguments, String name)
    {
        ScalarArgument argument = (ScalarArgument) arguments.get(name);
        if (argument == null || argument.getValue() == null) {
            return OptionalLong.empty();
        }
        return OptionalLong.of(((Number) argument.getValue()).longValue());
    }

    private static String validateRepoPath(String rawPath, String argName, boolean stripTrailingSlash)
    {
        String path = rawPath;
        if (stripTrailingSlash) {
            while (path.endsWith("/")) {
                path = path.substring(0, path.length() - 1);
            }
        }
        if (path.isEmpty()
                || path.startsWith("/")
                || path.endsWith("/")
                || path.contains("//")
                || path.indexOf('\0') >= 0) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "Invalid %s: %s".formatted(argName, rawPath));
        }
        for (String segment : Splitter.on('/').split(path)) {
            if (".".equals(segment) || "..".equals(segment)) {
                throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "Invalid %s: %s".formatted(argName, rawPath));
            }
        }
        return path;
    }

    private static List<ColumnSchema> toColumnSchemas(List<? extends TableColumn<?>> columns)
    {
        return columns.stream()
                .map(column -> ColumnSchema.builder()
                        .setName(column.column().name())
                        .setType(column.column().type())
                        .build())
                .collect(toImmutableList());
    }

    private static void checkTableAccess(ConnectorAccessControl accessControl, String schema, GitClient.Table table, List<ColumnSchema> columns)
    {
        SchemaTableName tableName = new SchemaTableName(schema, table.getName());
        Set<String> columnNames = columns.stream()
                .map(ColumnSchema::getName)
                .collect(toImmutableSet());
        accessControl.checkCanSelectFromColumns(null, tableName, Optional.empty(), columnNames);
        if (!accessControl.getRowFilters(null, tableName).isEmpty()) {
            throw new TrinoException(NOT_SUPPORTED, "Row filtering is not supported on table function access to " + tableName);
        }
        if (!accessControl.getColumnMasks(null, tableName, columns).isEmpty()) {
            throw new TrinoException(NOT_SUPPORTED, "Column masking is not supported on table function access to " + tableName);
        }
    }

    private static TableFunctionAnalysis buildAnalysis(RepositorySpec repoSpec, GitTableFunctionSpec spec, TypeManager typeManager)
    {
        GitTableHandle tableHandle = new GitTableHandle(repoSpec.schemaName(), spec.kind().syntheticTableName(), TupleDomain.all())
                .withTableFunction(Optional.of(spec))
                .withRegistrationId(Optional.of(repoSpec.registrationId()));
        Descriptor returnedType = toDescriptor(getTable(spec.kind(), typeManager));
        return TableFunctionAnalysis.builder()
                .returnedType(returnedType)
                .handle(new GitTableFunctionHandle(tableHandle))
                .build();
    }

    private static final class LogFunction
            extends AbstractConnectorTableFunction
    {
        private final Function<String, Optional<RepositorySpec>> specLookup;
        private final TypeManager typeManager;

        private LogFunction(Function<String, Optional<RepositorySpec>> specLookup, TypeManager typeManager)
        {
            super(SCHEMA_NAME,
                    "log",
                    List.of(
                            ScalarArgumentSpecification.builder().name("SCHEMA").type(VARCHAR).build(),
                            ScalarArgumentSpecification.builder().name("FROM_REF").type(VARCHAR).defaultValue(null).build(),
                            ScalarArgumentSpecification.builder().name("TO_REF").type(VARCHAR).defaultValue(utf8Slice(HEAD)).build(),
                            ScalarArgumentSpecification.builder().name("FIRST_PARENT").type(BOOLEAN).defaultValue(false).build(),
                            ScalarArgumentSpecification.builder().name("PATH").type(VARCHAR).defaultValue(null).build(),
                            ScalarArgumentSpecification.builder().name("MAX_COUNT").type(BIGINT).defaultValue(null).build()),
                    GENERIC_TABLE,
                    "Walks Git commit history between from_ref and to_ref");
            this.specLookup = specLookup;
            this.typeManager = typeManager;
        }

        @Override
        public TableFunctionAnalysis analyze(
                ConnectorSession session,
                ConnectorTransactionHandle transaction,
                Map<String, Argument> arguments,
                ConnectorAccessControl accessControl)
        {
            RepositorySpec repoSpec = requireSchemaSpec(arguments, specLookup);
            String schema = repoSpec.schemaName();
            checkTableAccess(accessControl, schema, GitClient.Table.COMMITS, COMMIT_COLUMNS);
            Optional<String> fromRef = optionalString(arguments, "FROM_REF");
            if (fromRef.isPresent() && fromRef.orElseThrow().isBlank()) {
                throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "Argument 'from_ref' must not be blank");
            }
            String toRef = requireNonEmptyString(arguments, "TO_REF");
            boolean firstParent = booleanArg(arguments, "FIRST_PARENT", false);
            Optional<String> path = optionalString(arguments, "PATH")
                    .map(raw -> validateRepoPath(raw, "path", true));
            OptionalLong maxCount = optionalLong(arguments, "MAX_COUNT");
            if (maxCount.isPresent() && maxCount.orElseThrow() < 0) {
                throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "Argument 'max_count' must be non-negative");
            }
            GitTableFunctionSpec spec = GitTableFunctionSpec.builder(Kind.LOG)
                    .setFromRef(fromRef)
                    .setToRef(Optional.of(toRef))
                    .setFirstParent(firstParent)
                    .setPath(path)
                    .setMaxCount(maxCount)
                    .build();
            return buildAnalysis(repoSpec, spec, typeManager);
        }
    }

    private static final class DiffFunction
            extends AbstractConnectorTableFunction
    {
        private final Function<String, Optional<RepositorySpec>> specLookup;
        private final TypeManager typeManager;

        private DiffFunction(Function<String, Optional<RepositorySpec>> specLookup, TypeManager typeManager)
        {
            super(SCHEMA_NAME,
                    "diff",
                    List.of(
                            ScalarArgumentSpecification.builder().name("SCHEMA").type(VARCHAR).build(),
                            ScalarArgumentSpecification.builder().name("FROM_REF").type(VARCHAR).build(),
                            ScalarArgumentSpecification.builder().name("TO_REF").type(VARCHAR).build(),
                            ScalarArgumentSpecification.builder().name("THREE_DOT").type(BOOLEAN).defaultValue(false).build(),
                            ScalarArgumentSpecification.builder().name("DETECT_RENAMES").type(BOOLEAN).defaultValue(true).build(),
                            ScalarArgumentSpecification.builder().name("INCLUDE_PATCH").type(BOOLEAN).defaultValue(true).build()),
                    GENERIC_TABLE,
                    "Diffs two Git refs or a merge-base three-dot range");
            this.specLookup = specLookup;
            this.typeManager = typeManager;
        }

        @Override
        public TableFunctionAnalysis analyze(
                ConnectorSession session,
                ConnectorTransactionHandle transaction,
                Map<String, Argument> arguments,
                ConnectorAccessControl accessControl)
        {
            RepositorySpec repoSpec = requireSchemaSpec(arguments, specLookup);
            String schema = repoSpec.schemaName();
            checkTableAccess(accessControl, schema, GitClient.Table.DIFFS, DIFF_COLUMNS);
            String fromRef = requireNonEmptyString(arguments, "FROM_REF");
            String toRef = requireNonEmptyString(arguments, "TO_REF");
            boolean threeDot = booleanArg(arguments, "THREE_DOT", false);
            boolean detectRenames = booleanArg(arguments, "DETECT_RENAMES", true);
            boolean includePatch = booleanArg(arguments, "INCLUDE_PATCH", true);
            GitTableFunctionSpec spec = GitTableFunctionSpec.builder(Kind.DIFF)
                    .setFromRef(Optional.of(fromRef))
                    .setToRef(Optional.of(toRef))
                    .setThreeDot(threeDot)
                    .setDetectRenames(detectRenames)
                    .setIncludePatch(includePatch)
                    .build();
            return buildAnalysis(repoSpec, spec, typeManager);
        }
    }

    private static final class BlameFunction
            extends AbstractConnectorTableFunction
    {
        private final Function<String, Optional<RepositorySpec>> specLookup;
        private final TypeManager typeManager;

        private BlameFunction(Function<String, Optional<RepositorySpec>> specLookup, TypeManager typeManager)
        {
            super(SCHEMA_NAME,
                    "blame",
                    List.of(
                            ScalarArgumentSpecification.builder().name("SCHEMA").type(VARCHAR).build(),
                            ScalarArgumentSpecification.builder().name("PATH").type(VARCHAR).build(),
                            ScalarArgumentSpecification.builder().name("REF").type(VARCHAR).defaultValue(utf8Slice(HEAD)).build(),
                            ScalarArgumentSpecification.builder().name("FOLLOW_RENAMES").type(BOOLEAN).defaultValue(true).build(),
                            ScalarArgumentSpecification.builder().name("IGNORE_WHITESPACE").type(BOOLEAN).defaultValue(false).build()),
                    GENERIC_TABLE,
                    "Computes line-by-line authorship for a file at a Git ref");
            this.specLookup = specLookup;
            this.typeManager = typeManager;
        }

        @Override
        public TableFunctionAnalysis analyze(
                ConnectorSession session,
                ConnectorTransactionHandle transaction,
                Map<String, Argument> arguments,
                ConnectorAccessControl accessControl)
        {
            RepositorySpec repoSpec = requireSchemaSpec(arguments, specLookup);
            String schema = repoSpec.schemaName();
            checkTableAccess(accessControl, schema, GitClient.Table.COMMITS, BLAME_COMMIT_COLUMNS);
            checkTableAccess(accessControl, schema, GitClient.Table.FILES, BLAME_FILE_COLUMNS);
            String path = validateRepoPath(requireNonEmptyString(arguments, "PATH"), "path", false);
            String ref = requireNonEmptyString(arguments, "REF");
            boolean followRenames = booleanArg(arguments, "FOLLOW_RENAMES", true);
            boolean ignoreWhitespace = booleanArg(arguments, "IGNORE_WHITESPACE", false);
            GitTableFunctionSpec spec = GitTableFunctionSpec.builder(Kind.BLAME)
                    .setPath(Optional.of(path))
                    .setToRef(Optional.of(ref))
                    .setFollowRenames(followRenames)
                    .setIgnoreWhitespace(ignoreWhitespace)
                    .build();
            return buildAnalysis(repoSpec, spec, typeManager);
        }
    }

    private static final class TreeFunction
            extends AbstractConnectorTableFunction
    {
        private final Function<String, Optional<RepositorySpec>> specLookup;
        private final TypeManager typeManager;
        private final List<ColumnSchema> treeFileColumns;

        private TreeFunction(Function<String, Optional<RepositorySpec>> specLookup, TypeManager typeManager)
        {
            super(SCHEMA_NAME,
                    "tree",
                    List.of(
                            ScalarArgumentSpecification.builder().name("SCHEMA").type(VARCHAR).build(),
                            ScalarArgumentSpecification.builder().name("REF").type(VARCHAR).defaultValue(utf8Slice(HEAD)).build(),
                            ScalarArgumentSpecification.builder().name("PATH_PREFIX").type(VARCHAR).defaultValue(null).build(),
                            ScalarArgumentSpecification.builder().name("RECURSIVE").type(BOOLEAN).defaultValue(true).build()),
                    GENERIC_TABLE,
                    "Lists tree entries at a Git ref with sizes, binary flags, and gitattributes");
            this.specLookup = specLookup;
            this.typeManager = typeManager;
            this.treeFileColumns = toColumnSchemas(TreeTableFunctionReader.buildColumns(typeManager));
        }

        @Override
        public TableFunctionAnalysis analyze(
                ConnectorSession session,
                ConnectorTransactionHandle transaction,
                Map<String, Argument> arguments,
                ConnectorAccessControl accessControl)
        {
            RepositorySpec repoSpec = requireSchemaSpec(arguments, specLookup);
            String schema = repoSpec.schemaName();
            checkTableAccess(accessControl, schema, GitClient.Table.FILES, treeFileColumns);
            String ref = requireNonEmptyString(arguments, "REF");
            Optional<String> pathPrefix = optionalString(arguments, "PATH_PREFIX")
                    .map(raw -> validateRepoPath(raw, "path_prefix", true));
            boolean recursive = booleanArg(arguments, "RECURSIVE", true);
            GitTableFunctionSpec spec = GitTableFunctionSpec.builder(Kind.TREE)
                    .setToRef(Optional.of(ref))
                    .setPath(pathPrefix)
                    .setRecursive(recursive)
                    .build();
            return buildAnalysis(repoSpec, spec, typeManager);
        }
    }

    private static final class GrepFunction
            extends AbstractConnectorTableFunction
    {
        private final Function<String, Optional<RepositorySpec>> specLookup;
        private final TypeManager typeManager;

        private GrepFunction(Function<String, Optional<RepositorySpec>> specLookup, TypeManager typeManager)
        {
            super(SCHEMA_NAME,
                    "grep",
                    List.of(
                            ScalarArgumentSpecification.builder().name("SCHEMA").type(VARCHAR).build(),
                            ScalarArgumentSpecification.builder().name("PATTERN").type(VARCHAR).build(),
                            ScalarArgumentSpecification.builder().name("REF").type(VARCHAR).defaultValue(utf8Slice(HEAD)).build(),
                            ScalarArgumentSpecification.builder().name("PATH_GLOB").type(VARCHAR).defaultValue(null).build(),
                            ScalarArgumentSpecification.builder().name("IGNORE_CASE").type(BOOLEAN).defaultValue(false).build(),
                            ScalarArgumentSpecification.builder().name("MAX_MATCHES_PER_FILE").type(INTEGER).defaultValue((long) GrepTableFunctionReader.DEFAULT_MAX_MATCHES_PER_FILE).build()),
                    GENERIC_TABLE,
                    "Searches text files in a Git ref tree using a regular expression");
            this.specLookup = specLookup;
            this.typeManager = typeManager;
        }

        @Override
        public TableFunctionAnalysis analyze(
                ConnectorSession session,
                ConnectorTransactionHandle transaction,
                Map<String, Argument> arguments,
                ConnectorAccessControl accessControl)
        {
            RepositorySpec repoSpec = requireSchemaSpec(arguments, specLookup);
            String schema = repoSpec.schemaName();
            checkTableAccess(accessControl, schema, GitClient.Table.FILES, GREP_FILE_COLUMNS);
            String pattern = requireNonEmptyString(arguments, "PATTERN");
            boolean ignoreCase = booleanArg(arguments, "IGNORE_CASE", false);
            GrepTableFunctionReader.compilePattern(pattern, ignoreCase);
            String ref = requireNonEmptyString(arguments, "REF");
            Optional<String> pathGlob = optionalString(arguments, "PATH_GLOB");
            pathGlob.ifPresent(GlobMatcher::compile);
            OptionalLong maxMatches = optionalLong(arguments, "MAX_MATCHES_PER_FILE");
            int cappedMaxMatches = GrepTableFunctionReader.DEFAULT_MAX_MATCHES_PER_FILE;
            if (maxMatches.isPresent()) {
                long value = maxMatches.orElseThrow();
                if (value < 1 || value > GrepTableFunctionReader.MAX_MATCHES_PER_FILE_LIMIT) {
                    throw new TrinoException(
                            INVALID_FUNCTION_ARGUMENT,
                            "Argument 'max_matches_per_file' must be between 1 and %d, got: %d".formatted(GrepTableFunctionReader.MAX_MATCHES_PER_FILE_LIMIT, value));
                }
                cappedMaxMatches = (int) value;
            }
            GitTableFunctionSpec spec = GitTableFunctionSpec.builder(Kind.GREP)
                    .setPattern(Optional.of(pattern))
                    .setToRef(Optional.of(ref))
                    .setPathGlob(pathGlob)
                    .setIgnoreCase(ignoreCase)
                    .setMaxMatchesPerFile(OptionalInt.of(cappedMaxMatches))
                    .build();
            return buildAnalysis(repoSpec, spec, typeManager);
        }
    }
}
