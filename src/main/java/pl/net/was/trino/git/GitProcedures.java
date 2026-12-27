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
import com.google.common.collect.ImmutableSet;
import com.google.inject.Inject;
import io.trino.spi.connector.ConnectorAccessControl;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.procedure.Procedure;
import io.trino.spi.security.AccessDeniedException;
import org.eclipse.jgit.lib.FileMode;
import org.eclipse.jgit.lib.ObjectId;
import pl.net.was.trino.git.GitWriter.BranchCreateRequest;
import pl.net.was.trino.git.GitWriter.BranchDeleteRequest;
import pl.net.was.trino.git.GitWriter.CherryPickRequest;
import pl.net.was.trino.git.GitWriter.CommitRequest;
import pl.net.was.trino.git.GitWriter.FastForwardMode;
import pl.net.was.trino.git.GitWriter.FileChange;
import pl.net.was.trino.git.GitWriter.GcRequest;
import pl.net.was.trino.git.GitWriter.MergeRequest;
import pl.net.was.trino.git.GitWriter.MergeStrategyKind;
import pl.net.was.trino.git.GitWriter.PendingRefAuthorizer;
import pl.net.was.trino.git.GitWriter.RevertRequest;
import pl.net.was.trino.git.GitWriter.TagCreateRequest;

import java.lang.invoke.MethodHandle;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.plugin.base.util.Procedures.checkProcedureArgument;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static java.lang.invoke.MethodHandles.lookup;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.Objects.requireNonNull;
import static org.eclipse.jgit.lib.Constants.HEAD;
import static org.eclipse.jgit.lib.Constants.R_NOTES;
import static org.eclipse.jgit.lib.Constants.R_REFS;
import static org.eclipse.jgit.lib.Constants.R_TAGS;

/**
 * Exposes high-level Git workflow procedures under the {@code system} schema.
 */
public final class GitProcedures
{
    private static final String SYSTEM_SCHEMA = "system";

    private static final MethodHandle COMMIT_FILE = unreflect(
            "commitFile",
            ConnectorSession.class,
            ConnectorAccessControl.class,
            String.class,
            String.class,
            String.class,
            String.class,
            String.class,
            String.class,
            Boolean.class);
    private static final MethodHandle DELETE_FILE = unreflect(
            "deleteFile",
            ConnectorSession.class,
            ConnectorAccessControl.class,
            String.class,
            String.class,
            String.class,
            String.class,
            Boolean.class);
    private static final MethodHandle CREATE_BRANCH = unreflect(
            "createBranch",
            ConnectorSession.class,
            ConnectorAccessControl.class,
            String.class,
            String.class,
            String.class,
            Boolean.class);
    private static final MethodHandle DELETE_BRANCH = unreflect(
            "deleteBranch",
            ConnectorSession.class,
            ConnectorAccessControl.class,
            String.class,
            String.class,
            Boolean.class,
            Boolean.class);
    private static final MethodHandle CREATE_TAG = unreflect(
            "createTag",
            ConnectorSession.class,
            ConnectorAccessControl.class,
            String.class,
            String.class,
            String.class,
            String.class,
            Boolean.class);
    private static final MethodHandle MERGE = unreflect(
            "merge",
            ConnectorSession.class,
            ConnectorAccessControl.class,
            String.class,
            String.class,
            String.class,
            String.class,
            String.class,
            String.class,
            Boolean.class);
    private static final MethodHandle CHERRY_PICK = unreflect(
            "cherryPick",
            ConnectorSession.class,
            ConnectorAccessControl.class,
            String.class,
            String.class,
            String.class,
            Boolean.class);
    private static final MethodHandle REVERT = unreflect(
            "revert",
            ConnectorSession.class,
            ConnectorAccessControl.class,
            String.class,
            String.class,
            String.class,
            Boolean.class);
    private static final MethodHandle PUSH = unreflect(
            "push",
            ConnectorSession.class,
            ConnectorAccessControl.class,
            String.class,
            String.class,
            Boolean.class);
    private static final MethodHandle GC = unreflect(
            "gc",
            ConnectorSession.class,
            ConnectorAccessControl.class,
            String.class,
            Boolean.class);

    private final RepositoryRegistry registry;
    private final GitWriter gitWriter;

    @Inject
    public GitProcedures(RepositoryRegistry registry, GitWriter gitWriter)
    {
        this.registry = requireNonNull(registry, "registry is null");
        this.gitWriter = requireNonNull(gitWriter, "gitWriter is null");
    }

    public Set<Procedure> getProcedures()
    {
        return ImmutableSet.<Procedure>builder()
                .add(new Procedure(
                        SYSTEM_SCHEMA,
                        "commit_file",
                        ImmutableList.of(
                                new Procedure.Argument("SCHEMA", VARCHAR),
                                new Procedure.Argument("BRANCH", VARCHAR),
                                new Procedure.Argument("PATH", VARCHAR),
                                new Procedure.Argument("CONTENT", VARCHAR),
                                new Procedure.Argument("MESSAGE", VARCHAR),
                                new Procedure.Argument("MODE", VARCHAR, false, utf8Slice("100644")),
                                new Procedure.Argument("PUSH", BOOLEAN, false, null)),
                        COMMIT_FILE.bindTo(this)))
                .add(new Procedure(
                        SYSTEM_SCHEMA,
                        "delete_file",
                        ImmutableList.of(
                                new Procedure.Argument("SCHEMA", VARCHAR),
                                new Procedure.Argument("BRANCH", VARCHAR),
                                new Procedure.Argument("PATH", VARCHAR),
                                new Procedure.Argument("MESSAGE", VARCHAR),
                                new Procedure.Argument("PUSH", BOOLEAN, false, null)),
                        DELETE_FILE.bindTo(this)))
                .add(new Procedure(
                        SYSTEM_SCHEMA,
                        "create_branch",
                        ImmutableList.of(
                                new Procedure.Argument("SCHEMA", VARCHAR),
                                new Procedure.Argument("BRANCH", VARCHAR),
                                new Procedure.Argument("FROM_REF", VARCHAR, false, utf8Slice(HEAD)),
                                new Procedure.Argument("PUSH", BOOLEAN, false, null)),
                        CREATE_BRANCH.bindTo(this)))
                .add(new Procedure(
                        SYSTEM_SCHEMA,
                        "delete_branch",
                        ImmutableList.of(
                                new Procedure.Argument("SCHEMA", VARCHAR),
                                new Procedure.Argument("BRANCH", VARCHAR),
                                new Procedure.Argument("FORCE", BOOLEAN, false, false),
                                new Procedure.Argument("PUSH", BOOLEAN, false, null)),
                        DELETE_BRANCH.bindTo(this)))
                .add(new Procedure(
                        SYSTEM_SCHEMA,
                        "create_tag",
                        ImmutableList.of(
                                new Procedure.Argument("SCHEMA", VARCHAR),
                                new Procedure.Argument("TAG", VARCHAR),
                                new Procedure.Argument("TARGET_REF", VARCHAR, false, utf8Slice(HEAD)),
                                new Procedure.Argument("MESSAGE", VARCHAR, false, null),
                                new Procedure.Argument("PUSH", BOOLEAN, false, null)),
                        CREATE_TAG.bindTo(this)))
                .add(new Procedure(
                        SYSTEM_SCHEMA,
                        "merge",
                        ImmutableList.of(
                                new Procedure.Argument("SCHEMA", VARCHAR),
                                new Procedure.Argument("SOURCE_REF", VARCHAR),
                                new Procedure.Argument("TARGET_BRANCH", VARCHAR),
                                new Procedure.Argument("STRATEGY", VARCHAR, false, utf8Slice("recursive")),
                                new Procedure.Argument("FAST_FORWARD", VARCHAR, false, utf8Slice("allow")),
                                new Procedure.Argument("MESSAGE", VARCHAR, false, null),
                                new Procedure.Argument("PUSH", BOOLEAN, false, null)),
                        MERGE.bindTo(this)))
                .add(new Procedure(
                        SYSTEM_SCHEMA,
                        "cherry_pick",
                        ImmutableList.of(
                                new Procedure.Argument("SCHEMA", VARCHAR),
                                new Procedure.Argument("COMMIT_ID", VARCHAR),
                                new Procedure.Argument("TARGET_BRANCH", VARCHAR),
                                new Procedure.Argument("PUSH", BOOLEAN, false, null)),
                        CHERRY_PICK.bindTo(this)))
                .add(new Procedure(
                        SYSTEM_SCHEMA,
                        "revert",
                        ImmutableList.of(
                                new Procedure.Argument("SCHEMA", VARCHAR),
                                new Procedure.Argument("COMMIT_ID", VARCHAR),
                                new Procedure.Argument("TARGET_BRANCH", VARCHAR),
                                new Procedure.Argument("PUSH", BOOLEAN, false, null)),
                        REVERT.bindTo(this)))
                .add(new Procedure(
                        SYSTEM_SCHEMA,
                        "push",
                        ImmutableList.of(
                                new Procedure.Argument("SCHEMA", VARCHAR),
                                new Procedure.Argument("REF", VARCHAR, false, null),
                                new Procedure.Argument("FORCE_WITH_LEASE", BOOLEAN, false, false)),
                        PUSH.bindTo(this)))
                .add(new Procedure(
                        SYSTEM_SCHEMA,
                        "gc",
                        ImmutableList.of(
                                new Procedure.Argument("SCHEMA", VARCHAR),
                                new Procedure.Argument("PRUNE_NOW", BOOLEAN, false, false)),
                        GC.bindTo(this)))
                .build();
    }

    public void commitFile(
            ConnectorSession session,
            ConnectorAccessControl accessControl,
            String schema,
            String branch,
            String path,
            String content,
            String message,
            String mode,
            Boolean push)
    {
        requireSchema(schema);
        SchemaTableName filesTable = new SchemaTableName(schema, GitClient.Table.FILES.getName());
        accessControl.checkCanInsertIntoTable(null, filesTable, Optional.empty());
        accessControl.checkCanUpdateTableColumns(null, filesTable, Optional.empty(), Set.of("contents", "mode"));
        requireNonBlank(branch, "branch");
        requireNonBlank(path, "path");
        checkProcedureArgument(content != null, "Argument 'content' must not be null");
        requireNonBlank(message, "message");
        FileMode fileMode = GitWriteGuard.parseFileMode(Optional.of((mode == null ? "100644" : mode).strip()), Optional.empty());

        CommitRequest.Builder builder = CommitRequest.builder(schema, session)
                .setBranch(branch)
                .setMessage(message)
                .setChanges(List.of(FileChange.upsert(path, fileMode, content.getBytes(UTF_8))));
        if (push != null) {
            builder.setPush(push);
        }
        gitWriter.commitFiles(builder.build());
    }

    public void deleteFile(
            ConnectorSession session,
            ConnectorAccessControl accessControl,
            String schema,
            String branch,
            String path,
            String message,
            Boolean push)
    {
        requireSchema(schema);
        accessControl.checkCanDeleteFromTable(null, new SchemaTableName(schema, GitClient.Table.FILES.getName()), Optional.empty());
        requireNonBlank(branch, "branch");
        requireNonBlank(path, "path");
        requireNonBlank(message, "message");

        CommitRequest.Builder builder = CommitRequest.builder(schema, session)
                .setBranch(branch)
                .setMessage(message)
                .setChanges(List.of(FileChange.delete(path)));
        if (push != null) {
            builder.setPush(push);
        }
        gitWriter.commitFiles(builder.build());
    }

    public void createBranch(
            ConnectorSession session,
            ConnectorAccessControl accessControl,
            String schema,
            String branch,
            String fromRef,
            Boolean push)
    {
        requireSchema(schema);
        accessControl.checkCanInsertIntoTable(null, new SchemaTableName(schema, GitClient.Table.BRANCHES.getName()), Optional.empty());
        requireNonBlank(branch, "branch");
        String resolvedFromRef = fromRef == null ? HEAD : fromRef;
        requireNonBlank(resolvedFromRef, "from_ref");

        gitWriter.createBranch(BranchCreateRequest.builder(schema, session, branch)
                .setFromRef(resolvedFromRef)
                .setPush(Optional.ofNullable(push))
                .build());
    }

    public void deleteBranch(
            ConnectorSession session,
            ConnectorAccessControl accessControl,
            String schema,
            String branch,
            Boolean force,
            Boolean push)
    {
        requireSchema(schema);
        accessControl.checkCanDeleteFromTable(null, new SchemaTableName(schema, GitClient.Table.BRANCHES.getName()), Optional.empty());
        requireNonBlank(branch, "branch");

        gitWriter.deleteBranch(BranchDeleteRequest.builder(schema, session, branch)
                .setForce(Boolean.TRUE.equals(force))
                .setPush(Optional.ofNullable(push))
                .build());
    }

    public void createTag(
            ConnectorSession session,
            ConnectorAccessControl accessControl,
            String schema,
            String tag,
            String targetRef,
            String message,
            Boolean push)
    {
        requireSchema(schema);
        accessControl.checkCanInsertIntoTable(null, new SchemaTableName(schema, GitClient.Table.TAGS.getName()), Optional.empty());
        requireNonBlank(tag, "tag");
        String resolvedTargetRef = targetRef == null ? HEAD : targetRef;
        requireNonBlank(resolvedTargetRef, "target_ref");

        gitWriter.createTag(TagCreateRequest.builder(schema, session, tag)
                .setTargetRef(resolvedTargetRef)
                .setMessage(Optional.ofNullable(message))
                .setPush(Optional.ofNullable(push))
                .build());
    }

    public void merge(
            ConnectorSession session,
            ConnectorAccessControl accessControl,
            String schema,
            String sourceRef,
            String targetBranch,
            String strategy,
            String fastForward,
            String message,
            Boolean push)
    {
        requireSchema(schema);
        accessControl.checkCanUpdateTableColumns(null, new SchemaTableName(schema, GitClient.Table.BRANCHES.getName()), Optional.empty(), Set.of("object_id"));
        requireNonBlank(sourceRef, "source_ref");
        requireNonBlank(targetBranch, "target_branch");

        MergeStrategyKind strategyKind = MergeStrategyKind.fromName(strategy == null ? "recursive" : strategy);
        FastForwardMode ffMode = FastForwardMode.fromName(fastForward == null ? "allow" : fastForward);

        gitWriter.merge(MergeRequest.builder(schema, session)
                .setSourceRef(sourceRef)
                .setTargetBranch(targetBranch)
                .setStrategy(strategyKind)
                .setFastForwardMode(ffMode)
                .setMessage(Optional.ofNullable(message))
                .setPush(Optional.ofNullable(push))
                .build());
    }

    public void cherryPick(
            ConnectorSession session,
            ConnectorAccessControl accessControl,
            String schema,
            String commitId,
            String targetBranch,
            Boolean push)
    {
        requireSchema(schema);
        accessControl.checkCanUpdateTableColumns(null, new SchemaTableName(schema, GitClient.Table.BRANCHES.getName()), Optional.empty(), Set.of("object_id"));
        requireNonBlank(commitId, "commit_id");
        requireNonBlank(targetBranch, "target_branch");

        gitWriter.cherryPick(CherryPickRequest.builder(schema, session)
                .setCommitId(commitId)
                .setTargetBranch(targetBranch)
                .setPush(Optional.ofNullable(push))
                .build());
    }

    public void revert(
            ConnectorSession session,
            ConnectorAccessControl accessControl,
            String schema,
            String commitId,
            String targetBranch,
            Boolean push)
    {
        requireSchema(schema);
        accessControl.checkCanUpdateTableColumns(null, new SchemaTableName(schema, GitClient.Table.BRANCHES.getName()), Optional.empty(), Set.of("object_id"));
        requireNonBlank(commitId, "commit_id");
        requireNonBlank(targetBranch, "target_branch");

        gitWriter.revert(RevertRequest.builder(schema, session)
                .setCommitId(commitId)
                .setTargetBranch(targetBranch)
                .setPush(Optional.ofNullable(push))
                .build());
    }

    public void push(
            ConnectorSession session,
            ConnectorAccessControl accessControl,
            String schema,
            String ref,
            Boolean forceWithLease)
    {
        requireSchema(schema);
        Optional<String> refFilter = Optional.empty();
        if (ref != null) {
            requireNonBlank(ref, "ref");
            String trimmed = ref.strip();
            String fullRef = trimmed.startsWith(R_REFS) ? trimmed : GitWriteGuard.resolveBranchRef(trimmed);
            refFilter = Optional.of(fullRef);
        }
        PendingRefAuthorizer authorizer = new PendingRefAuthorizer()
        {
            @Override
            public void checkEmptyPush(String schemaName, Optional<String> targetRef)
            {
                GitClient.Table targetTable = targetRef.map(GitProcedures::tableForRef).orElse(GitClient.Table.BRANCHES);
                checkAnyTableWritePrivilege(accessControl, schemaName, targetTable);
            }

            @Override
            public void checkRef(String schemaName, String fullRefName, ObjectId expectedRemoteOid, boolean isDelete)
            {
                GitClient.Table table = tableForRef(fullRefName);
                SchemaTableName tableName = new SchemaTableName(schemaName, table.getName());
                if (isDelete) {
                    accessControl.checkCanDeleteFromTable(null, tableName, Optional.empty());
                }
                else if (expectedRemoteOid.equals(ObjectId.zeroId())) {
                    accessControl.checkCanInsertIntoTable(null, tableName, Optional.empty());
                }
                else {
                    String column = table == GitClient.Table.NOTES ? "contents" : "object_id";
                    accessControl.checkCanUpdateTableColumns(null, tableName, Optional.empty(), Set.of(column));
                }
            }
        };
        gitWriter.pushPendingRefs(schema, session, refFilter, Boolean.TRUE.equals(forceWithLease), Optional.of(authorizer));
    }

    public void gc(ConnectorSession session, ConnectorAccessControl accessControl, String schema, Boolean pruneNow)
    {
        requireSchema(schema);
        accessControl.checkCanSetTableProperties(null, new SchemaTableName(schema, GitClient.Table.OBJECTS.getName()), Map.of());
        gitWriter.gc(GcRequest.builder(schema, session)
                .setPruneNow(Boolean.TRUE.equals(pruneNow))
                .build());
    }

    private void requireSchema(String schema)
    {
        checkProcedureArgument(schema != null && !schema.isBlank(), "Argument 'schema' must not be null or blank");
        checkProcedureArgument(registry.hasSchema(schema), "Unknown schema: %s", schema);
    }

    private static void requireNonBlank(String value, String name)
    {
        checkProcedureArgument(value != null && !value.isBlank(), "Argument '%s' must not be null or blank", name);
    }

    private static GitClient.Table tableForRef(String fullRefName)
    {
        if (fullRefName.startsWith(R_TAGS)) {
            return GitClient.Table.TAGS;
        }
        if (fullRefName.startsWith(R_NOTES)) {
            return GitClient.Table.NOTES;
        }
        return GitClient.Table.BRANCHES;
    }

    private static void checkAnyTableWritePrivilege(ConnectorAccessControl accessControl, String schemaName, GitClient.Table table)
    {
        SchemaTableName tableName = new SchemaTableName(schemaName, table.getName());
        String updateColumn = table == GitClient.Table.NOTES ? "contents" : "object_id";
        try {
            accessControl.checkCanUpdateTableColumns(null, tableName, Optional.empty(), Set.of(updateColumn));
            return;
        }
        catch (AccessDeniedException _) {
            // fall through to INSERT and DELETE checks
        }
        try {
            accessControl.checkCanInsertIntoTable(null, tableName, Optional.empty());
            return;
        }
        catch (AccessDeniedException _) {
            // fall through to DELETE check
        }
        accessControl.checkCanDeleteFromTable(null, tableName, Optional.empty());
    }

    private static MethodHandle unreflect(String methodName, Class<?>... parameterTypes)
    {
        try {
            return lookup().unreflect(GitProcedures.class.getMethod(methodName, parameterTypes));
        }
        catch (ReflectiveOperationException e) {
            throw new AssertionError(e);
        }
    }
}
