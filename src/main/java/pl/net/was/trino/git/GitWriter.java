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
import com.google.inject.Inject;
import io.airlift.log.Logger;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.RetryMode;
import org.eclipse.jgit.api.errors.CanceledException;
import org.eclipse.jgit.api.errors.UnsupportedSigningFormatException;
import org.eclipse.jgit.dircache.DirCache;
import org.eclipse.jgit.dircache.DirCacheBuilder;
import org.eclipse.jgit.dircache.DirCacheEditor;
import org.eclipse.jgit.dircache.DirCacheEntry;
import org.eclipse.jgit.errors.IncorrectObjectTypeException;
import org.eclipse.jgit.errors.MissingObjectException;
import org.eclipse.jgit.errors.NotSupportedException;
import org.eclipse.jgit.lib.BatchRefUpdate;
import org.eclipse.jgit.lib.CommitBuilder;
import org.eclipse.jgit.lib.FileMode;
import org.eclipse.jgit.lib.GpgConfig;
import org.eclipse.jgit.lib.NullProgressMonitor;
import org.eclipse.jgit.lib.ObjectId;
import org.eclipse.jgit.lib.ObjectInserter;
import org.eclipse.jgit.lib.ObjectLoader;
import org.eclipse.jgit.lib.ObjectReader;
import org.eclipse.jgit.lib.PersonIdent;
import org.eclipse.jgit.lib.Ref;
import org.eclipse.jgit.lib.RefUpdate;
import org.eclipse.jgit.lib.Repository;
import org.eclipse.jgit.lib.Signer;
import org.eclipse.jgit.lib.TagBuilder;
import org.eclipse.jgit.notes.Note;
import org.eclipse.jgit.notes.NoteMap;
import org.eclipse.jgit.revwalk.RevCommit;
import org.eclipse.jgit.revwalk.RevObject;
import org.eclipse.jgit.revwalk.RevTag;
import org.eclipse.jgit.revwalk.RevWalk;
import org.eclipse.jgit.transport.BasePackPushConnection;
import org.eclipse.jgit.transport.PushConnection;
import org.eclipse.jgit.transport.ReceiveCommand;
import org.eclipse.jgit.transport.RemoteRefUpdate;
import org.eclipse.jgit.transport.Transport;
import pl.net.was.trino.git.GitRepositoryManager.PendingRefState;
import pl.net.was.trino.git.GitRepositoryManager.WriteContext;

import java.io.IOException;
import java.time.Instant;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.spi.StandardErrorCode.INVALID_ARGUMENTS;
import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.Objects.requireNonNull;
import static org.eclipse.jgit.lib.Constants.HEAD;
import static org.eclipse.jgit.lib.Constants.OBJ_BLOB;
import static org.eclipse.jgit.lib.Constants.OBJ_COMMIT;
import static org.eclipse.jgit.lib.Constants.OBJ_TREE;
import static org.eclipse.jgit.lib.Constants.R_HEADS;
import static org.eclipse.jgit.lib.Constants.R_TAGS;
import static pl.net.was.trino.git.GitErrorCode.GIT_CONFLICT;
import static pl.net.was.trino.git.GitErrorCode.GIT_INVALID_REF;
import static pl.net.was.trino.git.GitErrorCode.GIT_NON_FAST_FORWARD;
import static pl.net.was.trino.git.GitErrorCode.GIT_OPEN_ERROR;
import static pl.net.was.trino.git.GitErrorCode.GIT_PUSH_ERROR;

public final class GitWriter
{
    static final int MAX_CHANGES_PER_COMMIT = 10_000;
    static final int MAX_ADDITIONAL_PARENTS = 64;

    private static final Logger log = Logger.get(GitWriter.class);

    private final GitRepositoryManager repositoryManager;
    private final RefreshGenerations refreshGenerations;
    private final GitWriteGuard writeGuard;

    @Inject
    public GitWriter(
            GitRepositoryManager repositoryManager,
            RefreshGenerations refreshGenerations,
            GitWriteGuard writeGuard)
    {
        this.repositoryManager = requireNonNull(repositoryManager, "repositoryManager is null");
        this.refreshGenerations = requireNonNull(refreshGenerations, "refreshGenerations is null");
        this.writeGuard = requireNonNull(writeGuard, "writeGuard is null");
    }

    public BranchHead captureBranchHead(
            String schemaName,
            ConnectorSession session,
            Optional<String> branchOverride,
            boolean createBranchIfMissing)
    {
        return captureBranchHeadInternal(schemaName, session, branchOverride, createBranchIfMissing, false);
    }

    public BranchHead captureBranchHeadForMerge(String schemaName, ConnectorSession session, boolean createBranchIfMissing)
    {
        return captureBranchHeadInternal(schemaName, session, Optional.empty(), createBranchIfMissing, true);
    }

    public void prepareRefMerge(String schemaName)
    {
        requireNonNull(schemaName, "schemaName is null");
        RepositorySpec spec = repositoryManager.getRepositorySpec(schemaName);
        writeGuard.requireWritable(spec);
        boolean fetchBeforeWrite = spec.mode() == RepositoryMode.REMOTE_CLONE;
        repositoryManager.executeWrite(schemaName, fetchBeforeWrite, context -> {
            writeGuard.requireWritableRepositoryWithoutRef(context.spec(), context.repository());
            return null;
        });
    }

    public WriteResult commitFiles(CommitRequest request)
    {
        requireNonNull(request, "request is null");
        writeGuard.validateRetryMode(request.retryMode());

        RepositorySpec spec = repositoryManager.getRepositorySpec(request.schemaName());
        writeGuard.requireWritable(spec);

        boolean push = resolveEffectivePush(request.push(), request.session(), spec);
        boolean allowEmptyCommit = request.allowEmptyCommit().orElse(GitSessionProperties.isAllowEmptyCommit(request.session()));
        boolean createBranchIfMissing = request.createBranchIfMissing().orElse(GitSessionProperties.isCreateBranchIfMissing(request.session()));
        Optional<String> explicitBranch = resolveRequestedBranch(request.branch(), request.session());
        if (request.expectedOldOid().isPresent() && explicitBranch.isEmpty()) {
            throw new TrinoException(
                    INVALID_ARGUMENTS,
                    "Target branch must be explicitly pinned when expectedOldOid is specified");
        }

        Map<String, FileChange> changesByPath = validateAndIndexChanges(request.changes());
        Instant timestamp = request.timestamp().orElseGet(Instant::now);
        PersonIdent author = writeGuard.resolveAuthor(request.session(), request.authorName(), request.authorEmail(), timestamp);
        PersonIdent committer = writeGuard.resolveCommitter(request.session(), timestamp);
        String formattedMessage = writeGuard.formatCommitMessage(
                request.message(),
                request.session(),
                "Trino write: %d file change(s)".formatted(changesByPath.size()));

        boolean fetchBeforeWrite = request.expectedOldOid().isEmpty();
        return repositoryManager.executeWrite(request.schemaName(), fetchBeforeWrite, context -> {
            Repository repository = context.repository();
            String targetFullRef = resolveTargetBranchRef(repository, explicitBranch, request.schemaName());
            rejectSymbolicRef(repository, targetFullRef);
            writeGuard.requireWritableRepository(context.spec(), repository, targetFullRef);
            writeGuard.checkProtectedBranch(context.spec(), targetFullRef, false, false);

            Map<String, PendingRefState> pending = context.readPendingRefs();
            ObjectId actualOldOid = readEffectiveRefObjectId(repository, targetFullRef, pending);
            if (request.expectedOldOid().isPresent() && !actualOldOid.equals(request.expectedOldOid().orElseThrow())) {
                throw new TrinoException(
                        GIT_CONFLICT,
                        "Ref '%s' in repository '%s' changed concurrently (expected %s, actual %s)".formatted(
                                targetFullRef,
                                request.schemaName(),
                                request.expectedOldOid().orElseThrow().getName(),
                                actualOldOid.getName()));
            }
            if (actualOldOid.equals(ObjectId.zeroId()) && !createBranchIfMissing) {
                throw new TrinoException(
                        GIT_INVALID_REF,
                        "Branch '%s' does not exist in repository '%s' (set session property create_branch_if_missing=true to create it)".formatted(
                                targetFullRef,
                                request.schemaName()));
            }

            List<ObjectId> parents = buildParentList(context.stagingRepository(), actualOldOid, request.additionalParents());
            ObjectId newCommitId = buildAndInsertCommit(
                    context.stagingRepository(),
                    actualOldOid,
                    parents,
                    changesByPath,
                    allowEmptyCommit,
                    author,
                    committer,
                    formattedMessage,
                    request.signer());

            return completeRefMutation(
                    context,
                    request.schemaName(),
                    targetFullRef,
                    actualOldOid,
                    newCommitId,
                    false,
                    push,
                    committer,
                    "trino-git commit",
                    pending);
        });
    }

    public WriteResult updateRef(RefUpdateRequest request)
    {
        requireNonNull(request, "request is null");
        writeGuard.validateRetryMode(request.retryMode());
        GitWriteGuard.validateFullRefName(request.fullRefName());

        RepositorySpec spec = repositoryManager.getRepositorySpec(request.schemaName());
        writeGuard.requireWritable(spec);

        boolean isDelete = request.newOid().isEmpty() || request.newOid().orElseThrow().equals(ObjectId.zeroId());
        boolean force = request.force();
        boolean sessionAllowForce = GitSessionProperties.isAllowForceUpdate(request.session());
        writeGuard.checkForceUpdateAllowed(force, sessionAllowForce);
        writeGuard.checkProtectedBranch(spec, request.fullRefName(), isDelete, force);

        boolean push = resolveEffectivePush(request.push(), request.session(), spec);
        PersonIdent committer = writeGuard.resolveCommitter(request.session(), Instant.now());
        boolean fetchBeforeWrite = request.expectedOldOid().isEmpty();

        return repositoryManager.executeWrite(request.schemaName(), fetchBeforeWrite, context -> {
            Repository repository = context.repository();
            String fullRefName = request.fullRefName();
            rejectSymbolicRef(repository, fullRefName);
            writeGuard.requireWritableRepository(context.spec(), repository, fullRefName, isDelete, force);

            Map<String, PendingRefState> pending = context.readPendingRefs();
            ObjectId actualOldOid = readEffectiveRefObjectId(repository, fullRefName, pending);
            if (request.expectedOldOid().isPresent() && !actualOldOid.equals(request.expectedOldOid().orElseThrow())) {
                throw new TrinoException(
                        GIT_CONFLICT,
                        "Ref '%s' in repository '%s' changed concurrently (expected %s, actual %s)".formatted(
                                fullRefName,
                                request.schemaName(),
                                request.expectedOldOid().orElseThrow().getName(),
                                actualOldOid.getName()));
            }
            if (isDelete) {
                if (actualOldOid.equals(ObjectId.zeroId())) {
                    throw new TrinoException(GIT_INVALID_REF, "Ref '%s' does not exist in repository '%s'".formatted(fullRefName, request.schemaName()));
                }
                return completeRefMutation(
                        context,
                        request.schemaName(),
                        fullRefName,
                        actualOldOid,
                        ObjectId.zeroId(),
                        false,
                        push,
                        committer,
                        "trino-git ref delete",
                        pending);
            }

            ObjectId targetOid = request.newOid().orElseThrow();
            validateRefTargetObject(context.stagingRepository(), request.schemaName(), fullRefName, targetOid);
            if (!actualOldOid.equals(ObjectId.zeroId()) && !actualOldOid.equals(targetOid) && !force) {
                verifyFastForward(context.stagingRepository(), fullRefName, actualOldOid, targetOid);
            }

            return completeRefMutation(
                    context,
                    request.schemaName(),
                    fullRefName,
                    actualOldOid,
                    targetOid,
                    force,
                    push,
                    committer,
                    "trino-git ref update",
                    pending);
        });
    }

    public List<WriteResult> pushPendingRefs(String schemaName, ConnectorSession session, Optional<String> refFilter, boolean force)
    {
        requireNonNull(schemaName, "schemaName is null");
        requireNonNull(session, "session is null");
        requireNonNull(refFilter, "refFilter is null");

        RepositorySpec spec = repositoryManager.getRepositorySpec(schemaName);
        writeGuard.requireWritable(spec);
        if (spec.mode() == RepositoryMode.LOCAL_DIRECT) {
            throw new TrinoException(INVALID_ARGUMENTS, "Cannot push from local_direct repository '%s'".formatted(schemaName));
        }
        writeGuard.checkForceUpdateAllowed(force, GitSessionProperties.isAllowForceUpdate(session));
        refFilter.ifPresent(GitWriteGuard::validateFullRefName);
        PersonIdent committer = writeGuard.resolveCommitter(session, Instant.now());

        return repositoryManager.executeWrite(schemaName, false, context -> {
            Repository repository = context.repository();
            Map<String, PendingRefState> pending = context.readPendingRefs();
            if (pending.isEmpty()) {
                return List.of();
            }

            List<String> targetRefs = new ArrayList<>();
            if (refFilter.isPresent()) {
                String ref = refFilter.orElseThrow();
                if (!pending.containsKey(ref)) {
                    return List.of();
                }
                targetRefs.add(ref);
            }
            else {
                targetRefs.addAll(pending.keySet());
            }

            List<PlannedPush> plannedPushes = new ArrayList<>(targetRefs.size());
            boolean pendingModified = false;
            for (String refName : targetRefs) {
                rejectSymbolicRef(repository, refName);
                PendingRefState state = pending.get(refName);
                ObjectId expectedRemote = state.expectedRemoteOid();
                ObjectId pendingLocal = state.pendingLocalOid();
                boolean isDelete = pendingLocal.equals(ObjectId.zeroId());
                writeGuard.requireWritableRepository(context.spec(), repository, refName, isDelete, force);
                if (pendingLocal.equals(expectedRemote)) {
                    deletePendingRefChecked(context.stagingRepository(), pendingRefName(refName), committer);
                    pending.remove(refName);
                    pendingModified = true;
                    continue;
                }
                writeGuard.checkProtectedBranch(context.spec(), refName, isDelete, force);
                if (!isDelete) {
                    validateRefTargetObject(context.stagingRepository(), schemaName, refName, pendingLocal);
                }
                plannedPushes.add(new PlannedPush(
                        refName,
                        isDelete ? null : pendingRefName(refName),
                        expectedRemote,
                        pendingLocal,
                        force,
                        state.remoteAccepted(),
                        true));
            }
            if (pendingModified) {
                context.writePendingRefs(pending);
            }
            if (plannedPushes.isEmpty()) {
                return List.of();
            }

            PushBatchOutcome outcome = executeAtomicPush(context, plannedPushes);
            if (!outcome.succeeded().isEmpty()) {
                reconcileAndClearAfterPush(context, schemaName, outcome.succeeded(), pending, committer);
            }
            if (outcome.failure() != null) {
                throw outcome.failure();
            }
            return outcome.succeeded().stream()
                    .map(pushed -> WriteResult.builder(pushed.fullRefName(), pushed.expectedRemoteOid(), pushed.newOid())
                            .setPushed(true)
                            .build())
                    .collect(toImmutableList());
        });
    }

    public List<WriteResult> applyRefBatch(RefBatchRequest request)
    {
        requireNonNull(request, "request is null");
        writeGuard.validateRetryMode(request.retryMode());
        RepositorySpec spec = repositoryManager.getRepositorySpec(request.schemaName());
        writeGuard.requireWritable(spec);
        if (request.entries().isEmpty()) {
            return List.of();
        }
        if (request.entries().size() > MAX_CHANGES_PER_COMMIT) {
            throw new TrinoException(
                    INVALID_ARGUMENTS,
                    "Too many ref mutations in a single statement (%d exceeds maximum %d)".formatted(request.entries().size(), MAX_CHANGES_PER_COMMIT));
        }

        boolean push = resolveEffectivePush(request.push(), request.session(), spec);
        boolean sessionAllowForce = GitSessionProperties.isAllowForceUpdate(request.session());
        PersonIdent committer = writeGuard.resolveCommitter(request.session(), Instant.now());

        Set<String> seenRefs = new LinkedHashSet<>();
        boolean fetchBeforeWrite = spec.mode() == RepositoryMode.REMOTE_CLONE && !push;
        for (RefBatchEntry entry : request.entries()) {
            GitWriteGuard.validateFullRefName(entry.fullRefName());
            if (!seenRefs.add(entry.fullRefName())) {
                throw new TrinoException(GIT_CONFLICT, "Duplicate ref mutation in the same statement: " + entry.fullRefName());
            }
            if (entry.expectedOldOid().isEmpty()) {
                fetchBeforeWrite = true;
            }
            if (entry.action() == RefBatchEntry.RefAction.DELETE) {
                if (entry.newOid().isPresent() && !entry.newOid().orElseThrow().equals(ObjectId.zeroId())) {
                    throw new TrinoException(INVALID_ARGUMENTS, "Ref deletion must not specify a non-zero target object id");
                }
            }
            else if (entry.newOid().isEmpty() || entry.newOid().orElseThrow().equals(ObjectId.zeroId())) {
                throw new TrinoException(INVALID_ARGUMENTS, "Target object id must not be zero for ref '%s'".formatted(entry.fullRefName()));
            }
        }

        return repositoryManager.executeWrite(request.schemaName(), fetchBeforeWrite, context -> {
            Repository repository = context.repository();
            Repository stagingRepository = context.stagingRepository();
            Map<String, PendingRefState> pending = context.readPendingRefs();
            List<PlannedRefMutation> planned = new ArrayList<>(request.entries().size());

            for (RefBatchEntry entry : request.entries()) {
                String fullRefName = entry.fullRefName();
                rejectSymbolicRef(repository, fullRefName);
                ObjectId actualOldOid = readEffectiveRefObjectId(repository, fullRefName, pending);
                if (entry.expectedOldOid().isPresent() && !actualOldOid.equals(entry.expectedOldOid().orElseThrow())) {
                    throw new TrinoException(
                            GIT_CONFLICT,
                            "Ref '%s' in repository '%s' changed concurrently (expected %s, actual %s)".formatted(
                                    fullRefName,
                                    request.schemaName(),
                                    entry.expectedOldOid().orElseThrow().getName(),
                                    actualOldOid.getName()));
                }
                if (entry.action() == RefBatchEntry.RefAction.DELETE) {
                    writeGuard.requireWritableRepository(context.spec(), repository, fullRefName, true, false);
                    writeGuard.checkProtectedBranch(context.spec(), fullRefName, true, false);
                    if (actualOldOid.equals(ObjectId.zeroId())) {
                        throw new TrinoException(GIT_INVALID_REF, "Ref '%s' does not exist in repository '%s'".formatted(fullRefName, request.schemaName()));
                    }
                    planned.add(new PlannedRefMutation(fullRefName, actualOldOid, ObjectId.zeroId(), false, "trino-git ref delete"));
                    continue;
                }
                if (entry.action() == RefBatchEntry.RefAction.CREATE && !actualOldOid.equals(ObjectId.zeroId())) {
                    throw new TrinoException(GIT_CONFLICT, "Ref '%s' already exists in repository '%s'".formatted(fullRefName, request.schemaName()));
                }
                if (entry.action() == RefBatchEntry.RefAction.UPDATE && actualOldOid.equals(ObjectId.zeroId())) {
                    throw new TrinoException(GIT_INVALID_REF, "Ref '%s' does not exist in repository '%s'".formatted(fullRefName, request.schemaName()));
                }

                ObjectId targetOid = entry.newOid().orElseThrow();
                validateRefTargetObject(stagingRepository, request.schemaName(), fullRefName, targetOid);
                boolean needsForce = !actualOldOid.equals(ObjectId.zeroId())
                        && !actualOldOid.equals(targetOid)
                        && !isFastForwardLocally(stagingRepository, actualOldOid, targetOid);
                if (needsForce) {
                    if (!entry.allowForce()) {
                        verifyFastForward(stagingRepository, fullRefName, actualOldOid, targetOid);
                    }
                    writeGuard.checkForceUpdateAllowed(true, sessionAllowForce);
                }
                writeGuard.requireWritableRepository(context.spec(), repository, fullRefName, false, needsForce);
                writeGuard.checkProtectedBranch(context.spec(), fullRefName, false, needsForce);
                planned.add(new PlannedRefMutation(fullRefName, actualOldOid, targetOid, needsForce, "trino-git ref update"));
            }

            return completeRefBatchMutations(context, request.schemaName(), planned, push, committer, pending);
        });
    }

    public List<WriteResult> applyTagBatch(TagBatchRequest request)
    {
        requireNonNull(request, "request is null");
        writeGuard.validateRetryMode(request.retryMode());
        RepositorySpec spec = repositoryManager.getRepositorySpec(request.schemaName());
        writeGuard.requireWritable(spec);
        if (request.mutations().isEmpty()) {
            return List.of();
        }
        if (request.mutations().size() > MAX_CHANGES_PER_COMMIT) {
            throw new TrinoException(
                    INVALID_ARGUMENTS,
                    "Too many tag mutations in a single statement (%d exceeds maximum %d)".formatted(request.mutations().size(), MAX_CHANGES_PER_COMMIT));
        }

        boolean push = resolveEffectivePush(request.push(), request.session(), spec);
        boolean sessionAllowForce = GitSessionProperties.isAllowForceUpdate(request.session());
        Instant now = request.timestamp().orElseGet(Instant::now);
        PersonIdent committer = writeGuard.resolveCommitter(request.session(), now);

        Set<String> seenRefs = new LinkedHashSet<>();
        long totalMessageBytes = 0;
        for (TagMutation mutation : request.mutations()) {
            String fullRefName = GitWriteGuard.resolveTagRef(mutation.fullRefName());
            if (!seenRefs.add(fullRefName)) {
                throw new TrinoException(GIT_CONFLICT, "Duplicate tag mutation in the same statement: " + fullRefName);
            }
            if (mutation.action() == TagMutation.TagAction.UPDATE) {
                writeGuard.checkForceUpdateAllowed(true, sessionAllowForce);
            }
            if (mutation.annotatedTag().isPresent()) {
                AnnotatedTagSpec annotated = mutation.annotatedTag().orElseThrow();
                String normalized = GitWriteGuard.normalizeMessageText("Tag message", annotated.message());
                totalMessageBytes = addPayloadBytes(totalMessageBytes, normalized.getBytes(UTF_8).length);
            }
        }
        writeGuard.validatePayloadBytes(totalMessageBytes);

        boolean fetchBeforeWrite = spec.mode() == RepositoryMode.REMOTE_CLONE && !push;
        return repositoryManager.executeWrite(request.schemaName(), fetchBeforeWrite, context -> {
            Repository repository = context.repository();
            Repository stagingRepository = context.stagingRepository();
            Map<String, PendingRefState> pending = context.readPendingRefs();
            List<PlannedRefMutation> planned = new ArrayList<>(request.mutations().size());

            try (ObjectInserter inserter = stagingRepository.newObjectInserter();
                    RevWalk revWalk = new RevWalk(stagingRepository)) {
                boolean insertedObjects = false;
                for (TagMutation mutation : request.mutations()) {
                    String fullRefName = GitWriteGuard.resolveTagRef(mutation.fullRefName());
                    rejectSymbolicRef(repository, fullRefName);
                    ObjectId actualOldOid = readEffectiveRefObjectId(repository, fullRefName, pending);
                    if (mutation.expectedOldOid().isPresent() && !actualOldOid.equals(mutation.expectedOldOid().orElseThrow())) {
                        throw new TrinoException(
                                GIT_CONFLICT,
                                "Tag '%s' in repository '%s' changed concurrently (expected %s, actual %s)".formatted(
                                        fullRefName,
                                        request.schemaName(),
                                        mutation.expectedOldOid().orElseThrow().getName(),
                                        actualOldOid.getName()));
                    }
                    if (mutation.action() == TagMutation.TagAction.DELETE) {
                        writeGuard.requireWritableRepository(context.spec(), repository, fullRefName, true, false);
                        if (actualOldOid.equals(ObjectId.zeroId())) {
                            throw new TrinoException(GIT_INVALID_REF, "Tag '%s' does not exist in repository '%s'".formatted(fullRefName, request.schemaName()));
                        }
                        planned.add(new PlannedRefMutation(fullRefName, actualOldOid, ObjectId.zeroId(), false, "trino-git tag delete"));
                        continue;
                    }

                    boolean isUpdate = mutation.action() == TagMutation.TagAction.UPDATE;
                    if (!isUpdate && !actualOldOid.equals(ObjectId.zeroId())) {
                        throw new TrinoException(GIT_CONFLICT, "Tag '%s' already exists in repository '%s'".formatted(fullRefName, request.schemaName()));
                    }
                    if (isUpdate && actualOldOid.equals(ObjectId.zeroId())) {
                        throw new TrinoException(GIT_INVALID_REF, "Tag '%s' does not exist in repository '%s'".formatted(fullRefName, request.schemaName()));
                    }
                    writeGuard.requireWritableRepository(context.spec(), repository, fullRefName, false, isUpdate);

                    ObjectId targetOid;
                    if (mutation.explicitTargetOid().isPresent()) {
                        targetOid = mutation.explicitTargetOid().orElseThrow();
                    }
                    else {
                        RevObject existingObject = revWalk.parseAny(actualOldOid);
                        targetOid = existingObject instanceof RevTag existingTag ? existingTag.getObject().copy() : actualOldOid;
                    }
                    validateRefTargetObject(stagingRepository, request.schemaName(), fullRefName, targetOid);

                    ObjectId newRefOid;
                    if (mutation.annotatedTag().isPresent()) {
                        AnnotatedTagSpec annotated = mutation.annotatedTag().orElseThrow();
                        ObjectLoader targetLoader = stagingRepository.open(targetOid);
                        ZoneId tagZone = annotated.tagZone().orElse(ZoneId.of(request.session().getTimeZoneKey().getId()));
                        Instant tagTime = annotated.tagTime().orElse(now);
                        PersonIdent tagger = writeGuard.resolveAuthor(
                                request.session(),
                                annotated.taggerName(),
                                annotated.taggerEmail(),
                                tagTime,
                                tagZone);
                        TagBuilder tagBuilder = new TagBuilder();
                        tagBuilder.setObjectId(targetOid, targetLoader.getType());
                        tagBuilder.setTag(fullRefName.substring(R_TAGS.length()));
                        tagBuilder.setTagger(tagger);
                        tagBuilder.setMessage(GitWriteGuard.normalizeMessageText("Tag message", annotated.message()));
                        newRefOid = inserter.insert(tagBuilder);
                        insertedObjects = true;
                    }
                    else {
                        newRefOid = targetOid;
                    }
                    planned.add(new PlannedRefMutation(fullRefName, actualOldOid, newRefOid, isUpdate, isUpdate ? "trino-git tag update" : "trino-git tag create"));
                }
                if (insertedObjects) {
                    inserter.flush();
                }
            }

            return completeRefBatchMutations(context, request.schemaName(), planned, push, committer, pending);
        });
    }

    public List<WriteResult> applyNoteBatch(NoteBatchRequest request)
    {
        requireNonNull(request, "request is null");
        writeGuard.validateRetryMode(request.retryMode());
        RepositorySpec spec = repositoryManager.getRepositorySpec(request.schemaName());
        writeGuard.requireWritable(spec);
        if (request.mutations().isEmpty()) {
            return List.of();
        }
        if (request.mutations().size() > MAX_CHANGES_PER_COMMIT) {
            throw new TrinoException(
                    INVALID_ARGUMENTS,
                    "Too many note mutations in a single statement (%d exceeds maximum %d)".formatted(request.mutations().size(), MAX_CHANGES_PER_COMMIT));
        }

        boolean push = resolveEffectivePush(request.push(), request.session(), spec);
        Instant now = request.timestamp().orElseGet(Instant::now);
        PersonIdent author = writeGuard.resolveAuthor(request.session(), Optional.empty(), Optional.empty(), now);
        PersonIdent committer = writeGuard.resolveCommitter(request.session(), now);
        String commitMessage = writeGuard.formatCommitMessage(request.message(), request.session(), "Notes updated by Trino");

        Map<String, List<NoteMutation>> byNoteRef = new LinkedHashMap<>();
        Set<String> seenPairs = new LinkedHashSet<>();
        long totalPayloadBytes = 0;
        for (NoteMutation mutation : request.mutations()) {
            String noteRef = GitWriteGuard.resolveNotesRef(mutation.noteRef());
            String pairKey = noteRef + "\0" + mutation.targetObjectId().getName();
            if (!seenPairs.add(pairKey)) {
                throw new TrinoException(
                        GIT_CONFLICT,
                        "Duplicate note mutation for target '%s' in '%s'".formatted(mutation.targetObjectId().getName(), noteRef));
            }
            if (mutation.contents().isPresent()) {
                totalPayloadBytes = addPayloadBytes(totalPayloadBytes, mutation.contents().orElseThrow().getBytes(UTF_8).length);
            }
            byNoteRef.computeIfAbsent(noteRef, _ -> new ArrayList<>()).add(mutation);
        }
        writeGuard.validatePayloadBytes(totalPayloadBytes);

        boolean fetchBeforeWrite = spec.mode() == RepositoryMode.REMOTE_CLONE && !push;
        return repositoryManager.executeWrite(request.schemaName(), fetchBeforeWrite, context -> {
            Repository repository = context.repository();
            Repository stagingRepository = context.stagingRepository();
            Map<String, PendingRefState> pending = context.readPendingRefs();
            List<PlannedRefMutation> planned = new ArrayList<>(byNoteRef.size());

            try (ObjectInserter inserter = stagingRepository.newObjectInserter();
                    ObjectReader reader = stagingRepository.newObjectReader();
                    RevWalk revWalk = new RevWalk(stagingRepository)) {
                // validate all notes refs before inserting any blobs or commits
                Map<String, ObjectId> oldOids = new LinkedHashMap<>();
                Map<String, RevCommit> parentCommits = new LinkedHashMap<>();
                for (String noteRef : byNoteRef.keySet()) {
                    rejectSymbolicRef(repository, noteRef);
                    writeGuard.requireWritableRepository(context.spec(), repository, noteRef, false, false);
                    ObjectId actualOldOid = readEffectiveRefObjectId(repository, noteRef, pending);
                    oldOids.put(noteRef, actualOldOid);
                    if (!actualOldOid.equals(ObjectId.zeroId())) {
                        RevObject parsed = revWalk.parseAny(actualOldOid);
                        if (!(parsed instanceof RevCommit commit)) {
                            throw new TrinoException(
                                    NOT_SUPPORTED,
                                    "Notes ref '%s' does not point to a commit; cannot append a notes commit".formatted(noteRef));
                        }
                        parentCommits.put(noteRef, commit);
                    }
                }

                for (Map.Entry<String, List<NoteMutation>> entry : byNoteRef.entrySet()) {
                    String noteRef = entry.getKey();
                    ObjectId actualOldOid = oldOids.get(noteRef);
                    RevCommit parentCommit = parentCommits.get(noteRef);
                    NoteMap noteMap = parentCommit == null ? NoteMap.newEmptyMap() : NoteMap.read(reader, parentCommit);

                    for (NoteMutation mutation : entry.getValue()) {
                        ObjectId targetOid = mutation.targetObjectId();
                        Note existing = noteMap.getNote(targetOid);
                        switch (mutation.action()) {
                            case INSERT -> {
                                if (!stagingRepository.getObjectDatabase().has(targetOid)) {
                                    throw new TrinoException(
                                            INVALID_ARGUMENTS,
                                            "Target object '%s' does not exist in repository '%s'".formatted(targetOid.getName(), request.schemaName()));
                                }
                                if (existing != null) {
                                    throw new TrinoException(
                                            GIT_CONFLICT,
                                            "Note already exists for target '%s' in '%s'".formatted(targetOid.getName(), noteRef));
                                }
                                ObjectId blobId = inserter.insert(OBJ_BLOB, mutation.contents().orElseThrow().getBytes(UTF_8));
                                noteMap.set(targetOid, blobId);
                            }
                            case UPDATE -> {
                                if (!stagingRepository.getObjectDatabase().has(targetOid)) {
                                    throw new TrinoException(
                                            INVALID_ARGUMENTS,
                                            "Target object '%s' does not exist in repository '%s'".formatted(targetOid.getName(), request.schemaName()));
                                }
                                verifyExpectedNote(noteRef, targetOid, existing, mutation.expectedNoteObjectId());
                                ObjectId blobId = inserter.insert(OBJ_BLOB, mutation.contents().orElseThrow().getBytes(UTF_8));
                                noteMap.set(targetOid, blobId);
                            }
                            case DELETE -> {
                                verifyExpectedNote(noteRef, targetOid, existing, mutation.expectedNoteObjectId());
                                noteMap.remove(targetOid);
                            }
                        }
                    }

                    ObjectId newTreeId = noteMap.writeTree(inserter);
                    CommitBuilder commitBuilder = new CommitBuilder();
                    commitBuilder.setTreeId(newTreeId);
                    if (parentCommit != null) {
                        commitBuilder.setParentId(parentCommit);
                    }
                    commitBuilder.setAuthor(author);
                    commitBuilder.setCommitter(committer);
                    commitBuilder.setEncoding(UTF_8);
                    commitBuilder.setMessage(commitMessage);
                    ObjectId newCommitId = inserter.insert(commitBuilder);
                    planned.add(new PlannedRefMutation(noteRef, actualOldOid, newCommitId, false, "trino-git notes update"));
                }
                inserter.flush();
            }

            return completeRefBatchMutations(context, request.schemaName(), planned, push, committer, pending);
        });
    }

    public List<ObjectId> insertObjects(ObjectInsertRequest request)
    {
        requireNonNull(request, "request is null");
        writeGuard.validateRetryMode(request.retryMode());
        RepositorySpec spec = repositoryManager.getRepositorySpec(request.schemaName());
        writeGuard.requireWritable(spec);
        boolean push = resolveEffectivePush(request.push(), request.session(), spec);
        if (spec.mode() == RepositoryMode.REMOTE_CLONE && push) {
            throw new TrinoException(
                    INVALID_ARGUMENTS,
                    "Cannot push unreferenced objects without a ref in remote_clone repository '%s' (set session property push=false to stage locally or use local_direct)".formatted(
                            request.schemaName()));
        }
        if (request.blobs().isEmpty()) {
            return List.of();
        }
        if (request.blobs().size() > MAX_CHANGES_PER_COMMIT) {
            throw new TrinoException(
                    INVALID_ARGUMENTS,
                    "Too many objects in a single insert (%d exceeds maximum %d)".formatted(request.blobs().size(), MAX_CHANGES_PER_COMMIT));
        }
        long totalPayloadBytes = 0;
        for (byte[] blob : request.blobs()) {
            requireNonNull(blob, "blob is null");
            totalPayloadBytes = addPayloadBytes(totalPayloadBytes, blob.length);
        }
        writeGuard.validatePayloadBytes(totalPayloadBytes);

        return repositoryManager.executeWrite(request.schemaName(), false, context -> {
            writeGuard.requireWritableRepositoryWithoutRef(context.spec(), context.repository());
            Repository targetRepository = context.spec().mode() == RepositoryMode.LOCAL_DIRECT
                    ? context.repository()
                    : context.stagingRepository();
            List<ObjectId> inserted = new ArrayList<>(request.blobs().size());
            try (ObjectInserter inserter = targetRepository.newObjectInserter()) {
                for (byte[] blob : request.blobs()) {
                    inserted.add(inserter.insert(OBJ_BLOB, blob));
                }
                inserter.flush();
            }
            if (context.spec().mode() == RepositoryMode.LOCAL_DIRECT) {
                refreshGenerations.refresh(request.schemaName());
            }
            return ImmutableList.copyOf(inserted);
        });
    }

    public List<ObjectId> insertCommits(CommitInsertRequest request)
    {
        requireNonNull(request, "request is null");
        writeGuard.validateRetryMode(request.retryMode());
        RepositorySpec spec = repositoryManager.getRepositorySpec(request.schemaName());
        writeGuard.requireWritable(spec);
        boolean push = resolveEffectivePush(request.push(), request.session(), spec);
        if (spec.mode() == RepositoryMode.REMOTE_CLONE && push) {
            throw new TrinoException(
                    INVALID_ARGUMENTS,
                    "Cannot push unreferenced commits without a ref in remote_clone repository '%s' (set session property push=false to stage locally or use local_direct)".formatted(
                            request.schemaName()));
        }
        if (request.commits().isEmpty()) {
            return List.of();
        }
        if (request.commits().size() > MAX_CHANGES_PER_COMMIT) {
            throw new TrinoException(
                    INVALID_ARGUMENTS,
                    "Too many commits in a single insert (%d exceeds maximum %d)".formatted(request.commits().size(), MAX_CHANGES_PER_COMMIT));
        }

        Instant now = request.timestamp().orElseGet(Instant::now);
        ZoneId sessionZone = ZoneId.of(request.session().getTimeZoneKey().getId());
        long totalMessageBytes = 0;
        List<String> formattedMessages = new ArrayList<>(request.commits().size());
        List<PersonIdent> authors = new ArrayList<>(request.commits().size());
        List<PersonIdent> committers = new ArrayList<>(request.commits().size());
        for (PlumbingCommitSpec commitSpec : request.commits()) {
            if (commitSpec.parents().size() > MAX_ADDITIONAL_PARENTS + 1) {
                throw new TrinoException(
                        INVALID_ARGUMENTS,
                        "Too many parent commits (%d exceeds maximum %d)".formatted(commitSpec.parents().size(), MAX_ADDITIONAL_PARENTS + 1));
            }
            Set<ObjectId> uniqueParents = new LinkedHashSet<>();
            for (ObjectId parent : commitSpec.parents()) {
                if (parent.equals(ObjectId.zeroId())) {
                    throw new TrinoException(INVALID_ARGUMENTS, "Parent commit id must not be zero");
                }
                if (!uniqueParents.add(parent)) {
                    throw new TrinoException(INVALID_ARGUMENTS, "Duplicate parent commit id: " + parent.getName());
                }
            }
            if (commitSpec.message().isBlank()) {
                throw new TrinoException(INVALID_ARGUMENTS, "Commit message must not be blank");
            }
            String formatted = writeGuard.formatCommitMessage(Optional.of(commitSpec.message()), request.session(), "");
            totalMessageBytes = addPayloadBytes(totalMessageBytes, formatted.getBytes(UTF_8).length);
            formattedMessages.add(formatted);
            authors.add(writeGuard.resolveAuthor(
                    request.session(),
                    commitSpec.authorName(),
                    commitSpec.authorEmail(),
                    commitSpec.authorTime().orElse(now),
                    commitSpec.authorZone().orElse(sessionZone)));
            committers.add(writeGuard.resolveCommitter(
                    request.session(),
                    commitSpec.committerName(),
                    commitSpec.committerEmail(),
                    commitSpec.commitTime().orElse(now),
                    commitSpec.commitZone().orElse(sessionZone)));
        }
        writeGuard.validatePayloadBytes(totalMessageBytes);

        boolean fetchBeforeWrite = spec.mode() == RepositoryMode.REMOTE_CLONE && !push;
        return repositoryManager.executeWrite(request.schemaName(), fetchBeforeWrite, context -> {
            writeGuard.requireWritableRepositoryWithoutRef(context.spec(), context.repository());
            Repository targetRepository = context.spec().mode() == RepositoryMode.LOCAL_DIRECT
                    ? context.repository()
                    : context.stagingRepository();
            List<ObjectId> inserted = new ArrayList<>(request.commits().size());
            List<byte[]> validatedCommitBytes = new ArrayList<>(request.commits().size());
            Set<ObjectId> plannedCommitIds = new LinkedHashSet<>(request.commits().size());
            // validate every tree and parent across the entire batch before writing any loose objects to the ODB
            try (ObjectReader reader = targetRepository.newObjectReader();
                    ObjectInserter.Formatter formatter = new ObjectInserter.Formatter()) {
                for (int i = 0; i < request.commits().size(); i++) {
                    PlumbingCommitSpec commitSpec = request.commits().get(i);
                    verifyObjectType(reader, request.schemaName(), commitSpec.treeId(), OBJ_TREE, "tree_id");
                    for (ObjectId parent : commitSpec.parents()) {
                        if (!plannedCommitIds.contains(parent)) {
                            verifyObjectType(reader, request.schemaName(), parent, OBJ_COMMIT, "parent commit");
                        }
                    }
                    CommitBuilder commitBuilder = new CommitBuilder();
                    commitBuilder.setTreeId(commitSpec.treeId());
                    if (!commitSpec.parents().isEmpty()) {
                        commitBuilder.setParentIds(commitSpec.parents());
                    }
                    commitBuilder.setAuthor(authors.get(i));
                    commitBuilder.setCommitter(committers.get(i));
                    commitBuilder.setEncoding(UTF_8);
                    commitBuilder.setMessage(formattedMessages.get(i));
                    byte[] rawCommit = commitBuilder.build();
                    ObjectId computedId = formatter.idFor(OBJ_COMMIT, rawCommit);
                    plannedCommitIds.add(computedId);
                    validatedCommitBytes.add(rawCommit);
                }
            }
            try (ObjectInserter inserter = targetRepository.newObjectInserter()) {
                for (byte[] rawCommit : validatedCommitBytes) {
                    inserted.add(inserter.insert(OBJ_COMMIT, rawCommit));
                }
                inserter.flush();
            }
            if (context.spec().mode() == RepositoryMode.LOCAL_DIRECT) {
                refreshGenerations.refresh(request.schemaName());
            }
            return ImmutableList.copyOf(inserted);
        });
    }

    private BranchHead captureBranchHeadInternal(
            String schemaName,
            ConnectorSession session,
            Optional<String> branchOverride,
            boolean createBranchIfMissing,
            boolean rejectPending)
    {
        requireNonNull(schemaName, "schemaName is null");
        requireNonNull(session, "session is null");
        requireNonNull(branchOverride, "branchOverride is null");

        RepositorySpec spec = repositoryManager.getRepositorySpec(schemaName);
        writeGuard.requireWritable(spec);
        Optional<String> explicitBranch = resolveRequestedBranch(branchOverride, session);

        return repositoryManager.executeWrite(schemaName, true, context -> {
            Repository repository = context.repository();
            String targetFullRef = resolveTargetBranchRef(repository, explicitBranch, schemaName);
            rejectSymbolicRef(repository, targetFullRef);
            writeGuard.requireWritableRepository(context.spec(), repository, targetFullRef);
            writeGuard.checkProtectedBranch(context.spec(), targetFullRef, false, false);

            Map<String, PendingRefState> pending = context.readPendingRefs();
            if (rejectPending && context.spec().mode() == RepositoryMode.REMOTE_CLONE && pending.containsKey(targetFullRef)) {
                throw new TrinoException(
                        GIT_CONFLICT,
                        "Branch '%s' in repository '%s' has unpushed pending writes; push pending changes before running UPDATE, DELETE, or MERGE on 'files'".formatted(
                                targetFullRef,
                                schemaName));
            }
            ObjectId currentOid = readEffectiveRefObjectId(repository, targetFullRef, pending);
            if (currentOid.equals(ObjectId.zeroId()) && !createBranchIfMissing) {
                throw new TrinoException(
                        GIT_INVALID_REF,
                        "Branch '%s' does not exist in repository '%s' (set session property create_branch_if_missing=true to create it)".formatted(
                                targetFullRef,
                                schemaName));
            }
            return new BranchHead(targetFullRef, currentOid);
        });
    }

    private WriteResult completeRefMutation(
            WriteContext context,
            String schemaName,
            String fullRefName,
            ObjectId actualOldOid,
            ObjectId newOid,
            boolean force,
            boolean push,
            PersonIdent committer,
            String refLogMessage,
            Map<String, PendingRefState> pending)
            throws IOException
    {
        List<WriteResult> results = completeRefBatchMutations(
                context,
                schemaName,
                List.of(new PlannedRefMutation(fullRefName, actualOldOid, newOid, force, refLogMessage)),
                push,
                committer,
                pending);
        return results.getFirst();
    }

    private List<WriteResult> completeRefBatchMutations(
            WriteContext context,
            String schemaName,
            List<PlannedRefMutation> mutations,
            boolean push,
            PersonIdent committer,
            Map<String, PendingRefState> pending)
            throws IOException
    {
        if (mutations.isEmpty()) {
            return List.of();
        }
        Repository publishedRepo = context.repository();
        Repository stagingRepo = context.stagingRepository();

        if (context.spec().mode() == RepositoryMode.LOCAL_DIRECT) {
            List<PlannedRefMutation> nonNoOp = mutations.stream()
                    .filter(mutation -> !mutation.isNoOp())
                    .collect(toImmutableList());
            if (nonNoOp.size() == 1) {
                PlannedRefMutation single = nonNoOp.getFirst();
                if (single.isDelete()) {
                    deleteLocalCasRef(publishedRepo, single.fullRefName(), single.actualOldOid(), committer);
                }
                else {
                    applyLocalCasRefUpdate(
                            publishedRepo,
                            single.fullRefName(),
                            single.actualOldOid(),
                            single.newOid(),
                            single.force(),
                            committer,
                            single.refLogMessage());
                }
            }
            else if (nonNoOp.size() > 1) {
                applyLocalAtomicRefBatch(publishedRepo, nonNoOp, committer);
            }
            if (!nonNoOp.isEmpty()) {
                refreshGenerations.refresh(schemaName);
            }
            return mutations.stream()
                    .map(mutation -> WriteResult.builder(mutation.fullRefName(), mutation.actualOldOid(), mutation.newOid())
                            .setPushed(false)
                            .build())
                    .collect(toImmutableList());
        }

        if (!push) {
            Map<String, PendingRefState> updatedPending = new LinkedHashMap<>(pending);
            List<StagedRefBackup> backups = new ArrayList<>(mutations.size());
            try {
                for (PlannedRefMutation mutation : mutations) {
                    if (mutation.isNoOp()) {
                        continue;
                    }
                    String fullRefName = mutation.fullRefName();
                    PendingRefState existingPending = updatedPending.get(fullRefName);
                    ObjectId expectedRemote = existingPending == null ? mutation.actualOldOid() : existingPending.expectedRemoteOid();
                    String stagedRef = pendingRefName(fullRefName);
                    ObjectId previousStagedOid = readExactRefObjectId(stagingRepo, stagedRef);
                    if (mutation.newOid().equals(expectedRemote)) {
                        deletePendingRefChecked(stagingRepo, stagedRef, committer);
                        backups.add(new StagedRefBackup(fullRefName, stagedRef, ObjectId.zeroId(), previousStagedOid));
                        updatedPending.remove(fullRefName);
                    }
                    else {
                        if (mutation.isDelete()) {
                            deletePendingRefChecked(stagingRepo, stagedRef, committer);
                            backups.add(new StagedRefBackup(fullRefName, stagedRef, ObjectId.zeroId(), previousStagedOid));
                        }
                        else {
                            applyLocalCasRefUpdate(
                                    stagingRepo,
                                    stagedRef,
                                    previousStagedOid,
                                    mutation.newOid(),
                                    true,
                                    committer,
                                    mutation.refLogMessage());
                            backups.add(new StagedRefBackup(fullRefName, stagedRef, mutation.newOid(), previousStagedOid));
                        }
                        updatedPending.put(fullRefName, new PendingRefState(expectedRemote, mutation.newOid(), false));
                    }
                }
                if (!backups.isEmpty()) {
                    context.writePendingRefs(updatedPending);
                    pending.clear();
                    pending.putAll(updatedPending);
                }
            }
            catch (Throwable t) {
                for (int i = backups.size() - 1; i >= 0; i--) {
                    StagedRefBackup backup = backups.get(i);
                    rollbackLocalRef(stagingRepo, backup.stagedRef(), backup.writtenOid(), backup.previousStagedOid(), committer);
                }
                throw t;
            }
            return mutations.stream()
                    .map(mutation -> WriteResult.builder(mutation.fullRefName(), mutation.actualOldOid(), mutation.newOid())
                            .setPushed(false)
                            .build())
                    .collect(toImmutableList());
        }

        // remote_clone with push=true: validate batch compatibility before staging anything
        boolean hasDelete = false;
        boolean hasNonDelete = false;
        for (PlannedRefMutation mutation : mutations) {
            if (mutation.isDelete()) {
                hasDelete = true;
            }
            else {
                hasNonDelete = true;
            }
        }
        if (hasDelete && hasNonDelete) {
            throw new TrinoException(
                    NOT_SUPPORTED,
                    "Atomic push batches cannot mix ref deletions with ref creates or updates; push deletions separately");
        }

        List<PlannedPush> plannedPushes = new ArrayList<>(mutations.size());
        Map<String, StagedRefBackup> backupsByRef = new LinkedHashMap<>();
        Map<String, PendingRefState> originalPending = new LinkedHashMap<>(pending);
        try {
            for (PlannedRefMutation mutation : mutations) {
                String fullRefName = mutation.fullRefName();
                PendingRefState existingPending = pending.get(fullRefName);
                ObjectId expectedRemote = existingPending == null ? mutation.actualOldOid() : existingPending.expectedRemoteOid();
                String stagedRef = pendingRefName(fullRefName);
                ObjectId previousStagedOid = readExactRefObjectId(stagingRepo, stagedRef);
                if (!mutation.isDelete()) {
                    applyLocalCasRefUpdate(
                            stagingRepo,
                            stagedRef,
                            previousStagedOid,
                            mutation.newOid(),
                            true,
                            committer,
                            mutation.refLogMessage());
                    backupsByRef.put(fullRefName, new StagedRefBackup(fullRefName, stagedRef, mutation.newOid(), previousStagedOid));
                }
                else {
                    backupsByRef.put(fullRefName, new StagedRefBackup(fullRefName, stagedRef, previousStagedOid, previousStagedOid));
                }
                pending.put(fullRefName, new PendingRefState(expectedRemote, mutation.newOid(), false));
                plannedPushes.add(new PlannedPush(
                        fullRefName,
                        mutation.isDelete() ? null : stagedRef,
                        expectedRemote,
                        mutation.newOid(),
                        mutation.force(),
                        false,
                        false));
            }
            context.writePendingRefs(pending);
        }
        catch (Throwable t) {
            rollbackStagedBatch(context, stagingRepo, pending, originalPending, backupsByRef, Set.of(), committer);
            throw t;
        }

        if (plannedPushes.isEmpty()) {
            return mutations.stream()
                    .map(mutation -> WriteResult.builder(mutation.fullRefName(), mutation.actualOldOid(), mutation.newOid())
                            .setPushed(true)
                            .build())
                    .collect(toImmutableList());
        }

        PushBatchOutcome outcome;
        try {
            outcome = executeAtomicPush(context, plannedPushes);
        }
        catch (Throwable t) {
            rollbackStagedBatch(context, stagingRepo, pending, originalPending, backupsByRef, Set.of(), committer);
            throw t;
        }

        if (outcome.failure() != null) {
            Set<String> succeededRefs = new LinkedHashSet<>();
            if (!outcome.succeeded().isEmpty()) {
                for (PlannedPush pushed : outcome.succeeded()) {
                    succeededRefs.add(pushed.fullRefName());
                }
                try {
                    reconcileAndClearAfterPush(context, schemaName, outcome.succeeded(), pending, committer);
                }
                catch (Throwable reconcileFailure) {
                    outcome.failure().addSuppressed(reconcileFailure);
                }
            }
            rollbackStagedBatch(context, stagingRepo, pending, originalPending, backupsByRef, succeededRefs, committer);
            throw outcome.failure();
        }

        reconcileAndClearAfterPush(context, schemaName, plannedPushes, pending, committer);
        return mutations.stream()
                .map(mutation -> WriteResult.builder(mutation.fullRefName(), mutation.actualOldOid(), mutation.newOid())
                        .setPushed(true)
                        .build())
                .collect(toImmutableList());
    }

    private static void rollbackStagedBatch(
            WriteContext context,
            Repository stagingRepo,
            Map<String, PendingRefState> pending,
            Map<String, PendingRefState> originalPending,
            Map<String, StagedRefBackup> backupsByRef,
            Set<String> succeededRefs,
            PersonIdent committer)
    {
        for (StagedRefBackup backup : backupsByRef.values()) {
            if (succeededRefs.contains(backup.fullRefName())) {
                continue;
            }
            if (!backup.writtenOid().equals(backup.previousStagedOid())) {
                rollbackLocalRef(stagingRepo, backup.stagedRef(), backup.writtenOid(), backup.previousStagedOid(), committer);
            }
            PendingRefState previous = originalPending.get(backup.fullRefName());
            if (previous == null) {
                pending.remove(backup.fullRefName());
            }
            else {
                pending.put(backup.fullRefName(), previous);
            }
        }
        try {
            context.writePendingRefs(pending);
        }
        catch (IOException | RuntimeException e) {
            log.error(e, "Failed to restore pending metadata after rejected batch push");
        }
    }

    private static void verifyExpectedNote(String noteRef, ObjectId targetOid, Note existing, Optional<ObjectId> expectedNoteObjectId)
    {
        if (existing == null) {
            throw new TrinoException(
                    GIT_CONFLICT,
                    "Note for target '%s' in '%s' does not exist or changed concurrently".formatted(targetOid.getName(), noteRef));
        }
        if (expectedNoteObjectId.isPresent() && !existing.getData().equals(expectedNoteObjectId.orElseThrow())) {
            throw new TrinoException(
                    GIT_CONFLICT,
                    "Note for target '%s' in '%s' changed concurrently (expected %s, actual %s)".formatted(
                            targetOid.getName(),
                            noteRef,
                            expectedNoteObjectId.orElseThrow().getName(),
                            existing.getData().getName()));
        }
    }

    private static void verifyObjectType(ObjectReader reader, String schemaName, ObjectId objectId, int expectedType, String label)
            throws IOException
    {
        try {
            ObjectLoader loader = reader.open(objectId);
            if (loader.getType() != expectedType) {
                throw new TrinoException(
                        INVALID_ARGUMENTS,
                        "Expected %s '%s' to be type %d, got %d".formatted(label, objectId.getName(), expectedType, loader.getType()));
            }
        }
        catch (MissingObjectException _) {
            throw new TrinoException(
                    INVALID_ARGUMENTS,
                    "Referenced %s '%s' does not exist in repository '%s'".formatted(label, objectId.getName(), schemaName));
        }
    }

    private static long addPayloadBytes(long current, long delta)
    {
        try {
            return Math.addExact(current, delta);
        }
        catch (ArithmeticException _) {
            throw new TrinoException(INVALID_ARGUMENTS, "Write payload size exceeds git.max-write-payload-bytes");
        }
    }

    private Map<String, FileChange> validateAndIndexChanges(List<FileChange> changes)
    {
        if (changes.size() > MAX_CHANGES_PER_COMMIT) {
            throw new TrinoException(
                    INVALID_ARGUMENTS,
                    "Too many file changes in a single commit (%d exceeds maximum %d)".formatted(changes.size(), MAX_CHANGES_PER_COMMIT));
        }
        Map<String, FileChange> byPath = new LinkedHashMap<>();
        long totalPayloadBytes = 0;
        for (FileChange change : changes) {
            requireNonNull(change, "change is null");
            if (byPath.putIfAbsent(change.path(), change) != null) {
                throw new TrinoException(GIT_CONFLICT, "Duplicate path mutation in the same commit: " + change.path());
            }
            if (change.kind() == FileChange.Kind.UPSERT) {
                try {
                    totalPayloadBytes = Math.addExact(totalPayloadBytes, change.contentLength());
                }
                catch (ArithmeticException _) {
                    throw new TrinoException(INVALID_ARGUMENTS, "Write payload size exceeds git.max-write-payload-bytes");
                }
            }
        }
        writeGuard.validatePayloadBytes(totalPayloadBytes);
        return byPath;
    }

    private boolean resolveEffectivePush(Optional<Boolean> override, ConnectorSession session, RepositorySpec spec)
    {
        if (override.isPresent()) {
            boolean requested = override.orElseThrow();
            if (requested && spec.mode() == RepositoryMode.LOCAL_DIRECT) {
                throw new TrinoException(INVALID_ARGUMENTS, "Cannot push from local_direct repository '%s'".formatted(spec.schemaName()));
            }
            return requested;
        }
        return writeGuard.resolvePush(session, spec);
    }

    private static Optional<String> resolveRequestedBranch(Optional<String> override, ConnectorSession session)
    {
        Optional<String> raw = override.or(() -> GitSessionProperties.getBranch(session));
        return raw.map(GitWriteGuard::resolveBranchRef);
    }

    private static String resolveTargetBranchRef(Repository repository, Optional<String> explicitBranch, String schemaName)
            throws IOException
    {
        if (explicitBranch.isPresent()) {
            return explicitBranch.orElseThrow();
        }
        Optional<String> leafTarget = GitWriteGuard.resolveSymbolicLeafName(repository, HEAD);
        if (leafTarget.isEmpty()) {
            throw new TrinoException(
                    GIT_CONFLICT,
                    "Repository '%s' HEAD is detached; specify a target branch via session property branch".formatted(schemaName));
        }
        return GitWriteGuard.resolveBranchRef(leafTarget.orElseThrow());
    }

    private static void rejectSymbolicRef(Repository repository, String fullRefName)
            throws IOException
    {
        Ref ref = repository.exactRef(fullRefName);
        if (ref != null && ref.isSymbolic()) {
            throw new TrinoException(GIT_CONFLICT, "Cannot directly mutate symbolic ref '%s'".formatted(fullRefName));
        }
    }

    private static ObjectId readEffectiveRefObjectId(Repository repository, String fullRefName, Map<String, PendingRefState> pending)
            throws IOException
    {
        PendingRefState pendingState = pending.get(fullRefName);
        if (pendingState != null) {
            return pendingState.pendingLocalOid();
        }
        return readExactRefObjectId(repository, fullRefName);
    }

    private static ObjectId readExactRefObjectId(Repository repository, String fullRefName)
            throws IOException
    {
        Ref ref = repository.exactRef(fullRefName);
        return ref == null || ref.getObjectId() == null ? ObjectId.zeroId() : ref.getObjectId();
    }

    private static String pendingRefName(String fullRefName)
    {
        return GitWriteGuard.PENDING_REF_PREFIX + fullRefName;
    }

    private static List<ObjectId> buildParentList(Repository repository, ObjectId firstParent, List<ObjectId> additionalParents)
            throws IOException
    {
        if (additionalParents.size() > MAX_ADDITIONAL_PARENTS) {
            throw new TrinoException(
                    INVALID_ARGUMENTS,
                    "Too many additional parent commits (%d exceeds maximum %d)".formatted(additionalParents.size(), MAX_ADDITIONAL_PARENTS));
        }
        List<ObjectId> parents = new ArrayList<>();
        Set<ObjectId> seen = new LinkedHashSet<>();
        if (!firstParent.equals(ObjectId.zeroId())) {
            parents.add(firstParent);
            seen.add(firstParent);
        }
        if (!additionalParents.isEmpty()) {
            try (RevWalk revWalk = new RevWalk(repository)) {
                for (ObjectId parent : additionalParents) {
                    requireNonNull(parent, "additionalParent is null");
                    if (parent.equals(ObjectId.zeroId())) {
                        throw new TrinoException(INVALID_ARGUMENTS, "Additional parent commit id must not be zero");
                    }
                    RevObject parsed = revWalk.parseAny(parent);
                    if (!(parsed instanceof RevCommit)) {
                        throw new TrinoException(INVALID_ARGUMENTS, "Additional parent '%s' is not a commit".formatted(parent.getName()));
                    }
                    if (seen.add(parent)) {
                        parents.add(parent);
                    }
                }
            }
        }
        return parents;
    }

    private static void validateRefTargetObject(Repository repository, String schemaName, String fullRefName, ObjectId targetOid)
            throws IOException
    {
        if (!repository.getObjectDatabase().has(targetOid)) {
            throw new TrinoException(INVALID_ARGUMENTS, "Target object '%s' does not exist in repository '%s'".formatted(targetOid.getName(), schemaName));
        }
        if (fullRefName.startsWith(R_HEADS)) {
            try (RevWalk revWalk = new RevWalk(repository)) {
                RevObject parsed = revWalk.parseAny(targetOid);
                if (!(parsed instanceof RevCommit)) {
                    throw new TrinoException(
                            INVALID_ARGUMENTS,
                            "Branch ref '%s' must point to a commit, got object type %d".formatted(fullRefName, parsed.getType()));
                }
            }
        }
    }

    private static ObjectId buildAndInsertCommit(
            Repository repository,
            ObjectId parentCommitId,
            List<ObjectId> parents,
            Map<String, FileChange> changesByPath,
            boolean allowEmptyCommit,
            PersonIdent author,
            PersonIdent committer,
            String message,
            Optional<Signer> signer)
            throws IOException
    {
        DirCache dirCache = DirCache.newInCore();
        ObjectId parentTreeId = null;

        if (!parentCommitId.equals(ObjectId.zeroId())) {
            try (RevWalk revWalk = new RevWalk(repository);
                    ObjectReader reader = repository.newObjectReader()) {
                RevCommit parentCommit = revWalk.parseCommit(parentCommitId);
                parentTreeId = parentCommit.getTree().getId();
                DirCacheBuilder builder = dirCache.builder();
                builder.addTree(new byte[0], 0, reader, parentTreeId);
                builder.finish();
            }
        }

        List<FileChange> deletes = new ArrayList<>();
        List<FileChange> upserts = new ArrayList<>();
        for (FileChange change : changesByPath.values()) {
            if (change.kind() == FileChange.Kind.DELETE) {
                if (change.requireExists() && dirCache.findEntry(change.path()) < 0) {
                    throw new TrinoException(INVALID_ARGUMENTS, "Path does not exist: " + change.path());
                }
                deletes.add(change);
            }
            else {
                upserts.add(change);
            }
        }

        if (!deletes.isEmpty()) {
            DirCacheEditor deleteEditor = dirCache.editor();
            for (FileChange delete : deletes) {
                deleteEditor.add(new DirCacheEditor.DeletePath(delete.path()));
            }
            deleteEditor.finish();
        }

        for (FileChange upsert : upserts) {
            if (upsert.requireNotExists() && dirCache.findEntry(upsert.path()) >= 0) {
                throw new TrinoException(GIT_CONFLICT, "Path already exists: " + upsert.path());
            }
        }

        validateNoPathCollisions(dirCache, upserts);

        try (ObjectInserter inserter = repository.newObjectInserter();
                ObjectReader reader = repository.newObjectReader()) {
            if (!upserts.isEmpty()) {
                DirCacheEditor upsertEditor = dirCache.editor();
                for (FileChange upsert : upserts) {
                    ObjectId blobId;
                    if (upsert.kind() == FileChange.Kind.COPY_BLOB) {
                        blobId = upsert.existingBlobId();
                        try {
                            ObjectLoader loader = reader.open(blobId);
                            if (loader.getType() != OBJ_BLOB) {
                                throw new TrinoException(
                                        INVALID_ARGUMENTS,
                                        "Existing object '%s' for path '%s' is not a blob".formatted(blobId.getName(), upsert.path()));
                            }
                        }
                        catch (MissingObjectException | IncorrectObjectTypeException _) {
                            throw new TrinoException(
                                    INVALID_ARGUMENTS,
                                    "Existing blob '%s' for path '%s' was not found".formatted(blobId.getName(), upsert.path()));
                        }
                    }
                    else {
                        blobId = inserter.insert(OBJ_BLOB, upsert.content());
                    }
                    FileMode mode = upsert.fileMode();
                    upsertEditor.add(new DirCacheEditor.PathEdit(upsert.path())
                    {
                        @Override
                        public void apply(DirCacheEntry entry)
                        {
                            entry.setFileMode(mode);
                            entry.setObjectId(blobId);
                        }
                    });
                }
                upsertEditor.finish();
            }

            ObjectId newTreeId = dirCache.writeTree(inserter);
            boolean noTreeChange = (parentTreeId != null && newTreeId.equals(parentTreeId))
                    || (parentTreeId == null && dirCache.getEntryCount() == 0);
            if (noTreeChange && parents.size() <= 1 && !allowEmptyCommit) {
                throw new TrinoException(
                        INVALID_ARGUMENTS,
                        "Commit has no tree changes (set session property allow_empty_commit=true to allow empty commits)");
            }

            CommitBuilder commitBuilder = new CommitBuilder();
            commitBuilder.setTreeId(newTreeId);
            if (!parents.isEmpty()) {
                commitBuilder.setParentIds(parents);
            }
            commitBuilder.setAuthor(author);
            commitBuilder.setCommitter(committer);
            commitBuilder.setEncoding(UTF_8);
            commitBuilder.setMessage(message);

            if (signer.isPresent()) {
                try {
                    signer.orElseThrow().signObject(
                            repository,
                            new GpgConfig(repository.getConfig()),
                            commitBuilder,
                            committer,
                            null,
                            null);
                }
                catch (CanceledException | UnsupportedSigningFormatException | IOException | RuntimeException e) {
                    log.warn(e, "Failed to sign commit");
                    throw new TrinoException(GIT_OPEN_ERROR, "Failed to sign commit (%s)".formatted(e.getClass().getSimpleName()));
                }
            }

            ObjectId commitId = inserter.insert(commitBuilder);
            inserter.flush();
            return commitId;
        }
    }

    private static void validateNoPathCollisions(DirCache postDeleteCache, List<FileChange> upserts)
    {
        if (upserts.isEmpty()) {
            return;
        }
        Set<String> upsertPaths = new LinkedHashSet<>(upserts.size());
        for (FileChange upsert : upserts) {
            upsertPaths.add(upsert.path());
        }
        for (FileChange upsert : upserts) {
            String path = upsert.path();
            int slash = path.indexOf('/');
            while (slash >= 0) {
                String ancestor = path.substring(0, slash);
                if (upsertPaths.contains(ancestor) || postDeleteCache.findEntry(ancestor) >= 0) {
                    throw new TrinoException(
                            GIT_CONFLICT,
                            "Path '%s' conflicts with file '%s'".formatted(path, ancestor));
                }
                slash = path.indexOf('/', slash + 1);
            }
            byte[] dirPrefix = (path + "/").getBytes(UTF_8);
            int pos = postDeleteCache.findEntry(dirPrefix, dirPrefix.length);
            int insertionPoint = pos >= 0 ? pos : -(pos + 1);
            if (insertionPoint < postDeleteCache.getEntryCount()) {
                byte[] candidate = postDeleteCache.getEntry(insertionPoint).getRawPath();
                if (startsWithBytes(candidate, dirPrefix)) {
                    throw new TrinoException(
                            GIT_CONFLICT,
                            "Path '%s' conflicts with existing directory '%s/'".formatted(path, path));
                }
            }
        }
    }

    private static boolean startsWithBytes(byte[] value, byte[] prefix)
    {
        if (value.length < prefix.length) {
            return false;
        }
        return Arrays.equals(value, 0, prefix.length, prefix, 0, prefix.length);
    }

    private static void verifyFastForward(Repository repository, String fullRefName, ObjectId oldOid, ObjectId newOid)
            throws IOException
    {
        try (RevWalk revWalk = new RevWalk(repository)) {
            RevObject oldObj = revWalk.parseAny(oldOid);
            RevObject newObj = revWalk.parseAny(newOid);
            if (!(oldObj instanceof RevCommit oldCommit) || !(newObj instanceof RevCommit newCommit)) {
                throw new TrinoException(
                        GIT_NON_FAST_FORWARD,
                        "Ref '%s' update from %s to %s is not a fast-forward commit update".formatted(
                                fullRefName,
                                oldOid.getName(),
                                newOid.getName()));
            }
            if (!revWalk.isMergedInto(oldCommit, newCommit)) {
                throw new TrinoException(
                        GIT_NON_FAST_FORWARD,
                        "Ref '%s' update from %s to %s is not a fast-forward".formatted(
                                fullRefName,
                                oldOid.getName(),
                                newOid.getName()));
            }
        }
    }

    private static void applyLocalCasRefUpdate(
            Repository repository,
            String fullRefName,
            ObjectId expectedOldOid,
            ObjectId newOid,
            boolean force,
            PersonIdent refLogIdent,
            String refLogMessage)
            throws IOException
    {
        // detach=true guarantees a symbolic ref can never silently redirect an update to another ref
        RefUpdate refUpdate = repository.updateRef(fullRefName, true);
        refUpdate.setExpectedOldObjectId(expectedOldOid);
        refUpdate.setNewObjectId(newOid);
        refUpdate.setForceUpdate(force);
        refUpdate.setRefLogIdent(refLogIdent);
        refUpdate.setRefLogMessage(refLogMessage, false);

        RefUpdate.Result result = refUpdate.update();
        boolean ok = result == RefUpdate.Result.NEW
                || result == RefUpdate.Result.FAST_FORWARD
                || result == RefUpdate.Result.NO_CHANGE
                || (force && result == RefUpdate.Result.FORCED);
        if (!ok) {
            if (result == RefUpdate.Result.REJECTED) {
                throw new TrinoException(GIT_NON_FAST_FORWARD, "Non-fast-forward update rejected for ref '%s': %s".formatted(fullRefName, result));
            }
            throw new TrinoException(GIT_CONFLICT, "Failed to update ref '%s': %s".formatted(fullRefName, result));
        }
    }

    private static void applyLocalAtomicRefBatch(
            Repository repository,
            List<PlannedRefMutation> mutations,
            PersonIdent committer)
            throws IOException
    {
        if (!repository.getRefDatabase().performsAtomicTransactions()) {
            throw new TrinoException(
                    NOT_SUPPORTED,
                    "Local repository ref backend does not support atomic multi-ref transactions");
        }
        BatchRefUpdate batch = repository.getRefDatabase().newBatchUpdate();
        batch.setAtomic(true);
        boolean allowNonFastForwards = mutations.stream().anyMatch(mutation -> mutation.force() || mutation.isDelete());
        batch.setAllowNonFastForwards(allowNonFastForwards);
        batch.setRefLogIdent(committer);
        batch.setRefLogMessage(mutations.getFirst().refLogMessage(), false);
        for (PlannedRefMutation mutation : mutations) {
            batch.addCommand(new ReceiveCommand(mutation.actualOldOid(), mutation.newOid(), mutation.fullRefName()));
        }
        try (RevWalk revWalk = new RevWalk(repository)) {
            batch.execute(revWalk, NullProgressMonitor.INSTANCE);
        }
        for (ReceiveCommand command : batch.getCommands()) {
            if (command.getResult() == ReceiveCommand.Result.OK) {
                continue;
            }
            if (command.getResult() == ReceiveCommand.Result.REJECTED_NONFASTFORWARD) {
                throw new TrinoException(
                        GIT_NON_FAST_FORWARD,
                        "Non-fast-forward update rejected for ref '%s': %s".formatted(command.getRefName(), command.getResult()));
            }
            throw new TrinoException(
                    GIT_CONFLICT,
                    "Atomic local ref batch rejected for ref '%s': %s".formatted(command.getRefName(), command.getResult()));
        }
    }

    private static void deleteLocalCasRef(
            Repository repository,
            String fullRefName,
            ObjectId expectedOldOid,
            PersonIdent refLogIdent)
            throws IOException
    {
        RefUpdate refUpdate = repository.updateRef(fullRefName, true);
        refUpdate.setExpectedOldObjectId(expectedOldOid);
        refUpdate.setForceUpdate(true);
        refUpdate.setRefLogIdent(refLogIdent);
        refUpdate.setRefLogMessage("trino-git ref delete", false);

        RefUpdate.Result result = refUpdate.delete();
        if (result != RefUpdate.Result.FORCED && result != RefUpdate.Result.FAST_FORWARD) {
            throw new TrinoException(GIT_CONFLICT, "Failed to delete ref '%s': %s".formatted(fullRefName, result));
        }
    }

    private void reconcileAndClearAfterPush(
            WriteContext context,
            String schemaName,
            List<PlannedPush> pushedRefs,
            Map<String, PendingRefState> pending,
            PersonIdent committer)
            throws IOException
    {
        List<String> nonDeletedRefs = new ArrayList<>();
        List<String> deletedRefs = new ArrayList<>();
        for (PlannedPush pushed : pushedRefs) {
            if (pushed.isDelete()) {
                deletedRefs.add(pushed.fullRefName());
            }
            else {
                nonDeletedRefs.add(pushed.fullRefName());
            }
        }
        try {
            // persist remoteAccepted=true before local reconciliation so even accepted deletions can recover idempotently
            for (PlannedPush pushed : pushedRefs) {
                pending.put(pushed.fullRefName(), new PendingRefState(pushed.expectedRemoteOid(), pushed.newOid(), true));
            }
            context.writePendingRefs(pending);
            context.syncPublishedRefsFromOrigin(nonDeletedRefs, deletedRefs, committer);
            for (PlannedPush pushed : pushedRefs) {
                deletePendingRefChecked(context.stagingRepository(), pendingRefName(pushed.fullRefName()), committer);
                pending.remove(pushed.fullRefName());
            }
            context.writePendingRefs(pending);
        }
        catch (Throwable t) {
            context.invalidateFreshness();
            throw t;
        }
        finally {
            refreshGenerations.refresh(schemaName);
        }
    }

    private static void deletePendingRefChecked(Repository repository, String stagedRef, PersonIdent refLogIdent)
            throws IOException
    {
        Ref ref = repository.exactRef(stagedRef);
        if (ref == null) {
            return;
        }
        RefUpdate delete = repository.updateRef(stagedRef, true);
        delete.setForceUpdate(true);
        delete.setRefLogIdent(refLogIdent);
        delete.setRefLogMessage("trino-git clear pending ref", false);
        RefUpdate.Result result = delete.delete();
        if (result != RefUpdate.Result.FORCED
                && result != RefUpdate.Result.FAST_FORWARD
                && result != RefUpdate.Result.NO_CHANGE) {
            throw new TrinoException(GIT_OPEN_ERROR, "Failed to clean up pending staging ref '%s': %s".formatted(stagedRef, result));
        }
    }

    private static PushBatchOutcome executeAtomicPush(WriteContext context, List<PlannedPush> plannedPushes)
    {
        Repository stagingRepository = context.stagingRepository();
        try (Transport transport = context.openPushTransport();
                PushConnection connection = transport.openPush()) {
            if (!(connection instanceof BasePackPushConnection)) {
                throw new TrinoException(
                        NOT_SUPPORTED,
                        "Remote transport does not support Git pack-protocol atomic compare-and-swap pushes");
            }

            Map<String, Ref> advertised = connection.getRefsMap();
            Map<String, RemoteRefUpdate> toSend = new LinkedHashMap<>();
            Map<String, PlannedPush> byRef = new LinkedHashMap<>();
            List<PlannedPush> alreadySatisfied = new ArrayList<>();
            boolean hasDelete = false;
            boolean hasNonDelete = false;

            // validate every target, lease, and fast-forward requirement against advertised remote refs before sending any command
            for (PlannedPush planned : plannedPushes) {
                Ref remoteRef = advertised.get(planned.fullRefName());
                if (remoteRef != null && remoteRef.isSymbolic()) {
                    return new PushBatchOutcome(
                            List.of(),
                            new TrinoException(
                                    GIT_CONFLICT,
                                    "Cannot mutate symbolic remote ref '%s'".formatted(planned.fullRefName())));
                }
                ObjectId actualRemoteOid = (remoteRef == null || remoteRef.getObjectId() == null)
                        ? ObjectId.zeroId()
                        : remoteRef.getObjectId();
                if (planned.remoteAccepted()) {
                    if (actualRemoteOid.equals(planned.newOid())) {
                        alreadySatisfied.add(planned);
                        continue;
                    }
                    return new PushBatchOutcome(
                            List.of(),
                            new TrinoException(
                                    GIT_NON_FAST_FORWARD,
                                    "Remote ref '%s' diverged after prior accepted push (expected %s, actual %s)".formatted(
                                            planned.fullRefName(),
                                            planned.newOid().getName(),
                                            actualRemoteOid.getName())));
                }
                if (planned.allowRecoveryMatch() && !planned.isDelete() && actualRemoteOid.equals(planned.newOid())) {
                    // pending-push recovery: remote already has this exact target object (for example after an interrupted prior push cleanup)
                    alreadySatisfied.add(planned);
                    continue;
                }
                if (!actualRemoteOid.equals(planned.expectedRemoteOid())) {
                    return new PushBatchOutcome(
                            List.of(),
                            new TrinoException(
                                    GIT_NON_FAST_FORWARD,
                                    "Remote ref '%s' changed (expected %s, actual %s)".formatted(
                                            planned.fullRefName(),
                                            planned.expectedRemoteOid().getName(),
                                            actualRemoteOid.getName())));
                }
                if (actualRemoteOid.equals(planned.newOid())) {
                    alreadySatisfied.add(planned);
                    continue;
                }
                if (!planned.isDelete() && !planned.force() && !actualRemoteOid.equals(ObjectId.zeroId())) {
                    if (!isFastForwardLocally(stagingRepository, actualRemoteOid, planned.newOid())) {
                        return new PushBatchOutcome(
                                List.of(),
                                new TrinoException(
                                        GIT_NON_FAST_FORWARD,
                                        "Remote push for ref '%s' is not a fast-forward".formatted(planned.fullRefName())));
                    }
                }
                if (planned.isDelete()) {
                    hasDelete = true;
                }
                else {
                    hasNonDelete = true;
                }
                RemoteRefUpdate update = new RemoteRefUpdate(
                        stagingRepository,
                        planned.srcRefName(),
                        planned.newOid(),
                        planned.fullRefName(),
                        planned.force(),
                        null,
                        planned.expectedRemoteOid());
                toSend.put(planned.fullRefName(), update);
                byRef.put(planned.fullRefName(), planned);
            }

            if (hasDelete && hasNonDelete) {
                return new PushBatchOutcome(
                        List.of(),
                        new TrinoException(
                                NOT_SUPPORTED,
                                "Atomic push batches cannot mix ref deletions with ref creates or updates; push deletions separately"));
            }
            if (toSend.isEmpty()) {
                return new PushBatchOutcome(ImmutableList.copyOf(alreadySatisfied), null);
            }

            connection.push(NullProgressMonitor.INSTANCE, toSend);

            List<PlannedPush> succeeded = new ArrayList<>(alreadySatisfied);
            RemoteRefUpdate nonFastForwardFailure = null;
            RemoteRefUpdate otherFailure = null;
            for (Map.Entry<String, RemoteRefUpdate> entry : toSend.entrySet()) {
                RemoteRefUpdate update = entry.getValue();
                RemoteRefUpdate.Status status = update.getStatus();
                if (status == RemoteRefUpdate.Status.OK || status == RemoteRefUpdate.Status.UP_TO_DATE) {
                    succeeded.add(byRef.get(entry.getKey()));
                }
                else if (status == RemoteRefUpdate.Status.REJECTED_NONFASTFORWARD || status == RemoteRefUpdate.Status.REJECTED_REMOTE_CHANGED) {
                    if (nonFastForwardFailure == null) {
                        nonFastForwardFailure = update;
                    }
                }
                else if (otherFailure == null) {
                    otherFailure = update;
                }
            }

            if (nonFastForwardFailure != null) {
                return new PushBatchOutcome(
                        ImmutableList.copyOf(succeeded),
                        new TrinoException(
                                GIT_NON_FAST_FORWARD,
                                "Remote rejected push for ref '%s': %s".formatted(
                                        nonFastForwardFailure.getRemoteName(),
                                        nonFastForwardFailure.getStatus())));
            }
            if (otherFailure != null) {
                return new PushBatchOutcome(
                        ImmutableList.copyOf(succeeded),
                        new TrinoException(
                                GIT_PUSH_ERROR,
                                "Remote rejected push for ref '%s': %s".formatted(
                                        otherFailure.getRemoteName(),
                                        otherFailure.getStatus())));
            }
            return new PushBatchOutcome(ImmutableList.copyOf(succeeded), null);
        }
        catch (TrinoException e) {
            throw e;
        }
        catch (NotSupportedException e) {
            log.warn(e, "Remote transport does not support atomic pack push");
            throw new TrinoException(NOT_SUPPORTED, "Remote transport does not support Git pack-protocol atomic pushes");
        }
        catch (Exception e) {
            throw context.translatePushError(e);
        }
    }

    private static boolean isFastForwardLocally(Repository repository, ObjectId oldOid, ObjectId newOid)
            throws IOException
    {
        if (!repository.getObjectDatabase().has(oldOid)) {
            return false;
        }
        try (RevWalk revWalk = new RevWalk(repository)) {
            RevObject oldObj = revWalk.parseAny(oldOid);
            RevObject newObj = revWalk.parseAny(newOid);
            return oldObj instanceof RevCommit oldCommit
                    && newObj instanceof RevCommit newCommit
                    && revWalk.isMergedInto(oldCommit, newCommit);
        }
    }

    private static void rollbackLocalRef(
            Repository repository,
            String fullRefName,
            ObjectId expectedCurrentOid,
            ObjectId restoreOid,
            PersonIdent refLogIdent)
    {
        try {
            RefUpdate rollback = repository.updateRef(fullRefName, true);
            rollback.setExpectedOldObjectId(expectedCurrentOid);
            rollback.setForceUpdate(true);
            rollback.setRefLogIdent(refLogIdent);
            rollback.setRefLogMessage("trino-git rollback failed push", false);

            RefUpdate.Result result;
            if (restoreOid.equals(ObjectId.zeroId())) {
                result = rollback.delete();
            }
            else {
                rollback.setNewObjectId(restoreOid);
                result = rollback.update();
            }
            if (result != RefUpdate.Result.FORCED
                    && result != RefUpdate.Result.NEW
                    && result != RefUpdate.Result.FAST_FORWARD
                    && result != RefUpdate.Result.NO_CHANGE) {
                log.error("Failed to roll back local ref %s to %s after push failure: %s", fullRefName, restoreOid.getName(), result);
            }
        }
        catch (IOException | RuntimeException rollbackError) {
            log.error(rollbackError, "Exception while rolling back local ref %s after push failure", fullRefName);
        }
    }

    private record PlannedRefMutation(
            String fullRefName,
            ObjectId actualOldOid,
            ObjectId newOid,
            boolean force,
            String refLogMessage)
    {
        boolean isDelete()
        {
            return newOid.equals(ObjectId.zeroId());
        }

        boolean isNoOp()
        {
            return actualOldOid.equals(newOid);
        }
    }

    private record StagedRefBackup(
            String fullRefName,
            String stagedRef,
            ObjectId writtenOid,
            ObjectId previousStagedOid) {}

    private record PlannedPush(
            String fullRefName,
            String srcRefName,
            ObjectId expectedRemoteOid,
            ObjectId newOid,
            boolean force,
            boolean remoteAccepted,
            boolean allowRecoveryMatch)
    {
        boolean isDelete()
        {
            return newOid.equals(ObjectId.zeroId());
        }
    }

    private record PushBatchOutcome(List<PlannedPush> succeeded, TrinoException failure) {}

    public record BranchHead(String fullRefName, ObjectId objectId)
    {
        public BranchHead
        {
            requireNonNull(fullRefName, "fullRefName is null");
            objectId = requireNonNull(objectId, "objectId is null").copy();
        }
    }

    public static final class FileChange
    {
        public enum Kind
        {
            UPSERT,
            COPY_BLOB,
            DELETE,
        }

        private final String path;
        private final Kind kind;
        private final FileMode fileMode;
        private final byte[] content;
        private final ObjectId existingBlobId;
        private final boolean requireExists;
        private final boolean requireNotExists;

        private FileChange(
                String path,
                Kind kind,
                FileMode fileMode,
                byte[] content,
                ObjectId existingBlobId,
                boolean requireExists,
                boolean requireNotExists)
        {
            GitWriteGuard.validatePath(path);
            this.path = path;
            this.kind = requireNonNull(kind, "kind is null");
            this.fileMode = fileMode;
            this.content = content;
            this.existingBlobId = existingBlobId;
            this.requireExists = requireExists;
            this.requireNotExists = requireNotExists;
        }

        public static FileChange upsert(String path, byte[] content)
        {
            return upsert(path, FileMode.REGULAR_FILE, content);
        }

        public static FileChange upsert(String path, FileMode fileMode, byte[] content)
        {
            GitWriteGuard.validateBlobFileMode(fileMode);
            requireNonNull(content, "content is null");
            return new FileChange(path, Kind.UPSERT, fileMode, content.clone(), null, false, false);
        }

        public static FileChange create(String path, FileMode fileMode, byte[] content)
        {
            GitWriteGuard.validateBlobFileMode(fileMode);
            requireNonNull(content, "content is null");
            return new FileChange(path, Kind.UPSERT, fileMode, content.clone(), null, false, true);
        }

        public static FileChange copyBlob(String path, FileMode fileMode, ObjectId existingBlobId, boolean requireNotExists)
        {
            GitWriteGuard.validateBlobFileMode(fileMode);
            requireNonNull(existingBlobId, "existingBlobId is null");
            if (existingBlobId.equals(ObjectId.zeroId())) {
                throw new TrinoException(INVALID_ARGUMENTS, "Existing blob id must not be zero");
            }
            return new FileChange(path, Kind.COPY_BLOB, fileMode, null, existingBlobId.copy(), false, requireNotExists);
        }

        public static FileChange delete(String path)
        {
            return new FileChange(path, Kind.DELETE, null, null, null, true, false);
        }

        public static FileChange deleteIfExists(String path)
        {
            return new FileChange(path, Kind.DELETE, null, null, null, false, false);
        }

        public String path()
        {
            return path;
        }

        public Kind kind()
        {
            return kind;
        }

        public FileMode fileMode()
        {
            return fileMode;
        }

        public byte[] content()
        {
            return content == null ? null : content.clone();
        }

        public ObjectId existingBlobId()
        {
            return existingBlobId;
        }

        public int contentLength()
        {
            return content == null ? 0 : content.length;
        }

        public boolean requireExists()
        {
            return requireExists;
        }

        public boolean requireNotExists()
        {
            return requireNotExists;
        }
    }

    public static final class CommitRequest
    {
        private final String schemaName;
        private final ConnectorSession session;
        private final Optional<String> branch;
        private final Optional<ObjectId> expectedOldOid;
        private final List<FileChange> changes;
        private final Optional<String> message;
        private final Optional<String> authorName;
        private final Optional<String> authorEmail;
        private final Optional<Boolean> push;
        private final Optional<Boolean> allowEmptyCommit;
        private final Optional<Boolean> createBranchIfMissing;
        private final List<ObjectId> additionalParents;
        private final RetryMode retryMode;
        private final Optional<Signer> signer;
        private final Optional<Instant> timestamp;

        private CommitRequest(Builder builder)
        {
            this.schemaName = builder.schemaName;
            this.session = builder.session;
            this.branch = builder.branch;
            this.expectedOldOid = builder.expectedOldOid;
            this.changes = ImmutableList.copyOf(builder.changes);
            this.message = builder.message;
            this.authorName = builder.authorName;
            this.authorEmail = builder.authorEmail;
            this.push = builder.push;
            this.allowEmptyCommit = builder.allowEmptyCommit;
            this.createBranchIfMissing = builder.createBranchIfMissing;
            this.additionalParents = ImmutableList.copyOf(builder.additionalParents);
            this.retryMode = builder.retryMode;
            this.signer = builder.signer;
            this.timestamp = builder.timestamp;
        }

        public static Builder builder(String schemaName, ConnectorSession session)
        {
            return new Builder(schemaName, session);
        }

        public String schemaName()
        {
            return schemaName;
        }

        public ConnectorSession session()
        {
            return session;
        }

        public Optional<String> branch()
        {
            return branch;
        }

        public Optional<ObjectId> expectedOldOid()
        {
            return expectedOldOid;
        }

        public List<FileChange> changes()
        {
            return changes;
        }

        public Optional<String> message()
        {
            return message;
        }

        public Optional<String> authorName()
        {
            return authorName;
        }

        public Optional<String> authorEmail()
        {
            return authorEmail;
        }

        public Optional<Boolean> push()
        {
            return push;
        }

        public Optional<Boolean> allowEmptyCommit()
        {
            return allowEmptyCommit;
        }

        public Optional<Boolean> createBranchIfMissing()
        {
            return createBranchIfMissing;
        }

        public List<ObjectId> additionalParents()
        {
            return additionalParents;
        }

        public RetryMode retryMode()
        {
            return retryMode;
        }

        public Optional<Signer> signer()
        {
            return signer;
        }

        public Optional<Instant> timestamp()
        {
            return timestamp;
        }

        public static final class Builder
        {
            private final String schemaName;
            private final ConnectorSession session;
            private Optional<String> branch = Optional.empty();
            private Optional<ObjectId> expectedOldOid = Optional.empty();
            private List<FileChange> changes = List.of();
            private Optional<String> message = Optional.empty();
            private Optional<String> authorName = Optional.empty();
            private Optional<String> authorEmail = Optional.empty();
            private Optional<Boolean> push = Optional.empty();
            private Optional<Boolean> allowEmptyCommit = Optional.empty();
            private Optional<Boolean> createBranchIfMissing = Optional.empty();
            private List<ObjectId> additionalParents = List.of();
            private RetryMode retryMode = RetryMode.NO_RETRIES;
            private Optional<Signer> signer = Optional.empty();
            private Optional<Instant> timestamp = Optional.empty();

            private Builder(String schemaName, ConnectorSession session)
            {
                this.schemaName = requireNonNull(schemaName, "schemaName is null");
                this.session = requireNonNull(session, "session is null");
            }

            public Builder setBranch(String branch)
            {
                this.branch = Optional.ofNullable(branch);
                return this;
            }

            public Builder setExpectedOldOid(ObjectId expectedOldOid)
            {
                this.expectedOldOid = Optional.ofNullable(expectedOldOid);
                return this;
            }

            public Builder setBranchHead(BranchHead branchHead)
            {
                requireNonNull(branchHead, "branchHead is null");
                this.branch = Optional.of(branchHead.fullRefName());
                this.expectedOldOid = Optional.of(branchHead.objectId());
                return this;
            }

            public Builder setChanges(List<FileChange> changes)
            {
                this.changes = requireNonNull(changes, "changes is null");
                return this;
            }

            public Builder setMessage(String message)
            {
                this.message = Optional.ofNullable(message);
                return this;
            }

            public Builder setAuthorName(String authorName)
            {
                this.authorName = Optional.ofNullable(authorName);
                return this;
            }

            public Builder setAuthorEmail(String authorEmail)
            {
                this.authorEmail = Optional.ofNullable(authorEmail);
                return this;
            }

            public Builder setPush(boolean push)
            {
                this.push = Optional.of(push);
                return this;
            }

            public Builder setAllowEmptyCommit(boolean allowEmptyCommit)
            {
                this.allowEmptyCommit = Optional.of(allowEmptyCommit);
                return this;
            }

            public Builder setCreateBranchIfMissing(boolean createBranchIfMissing)
            {
                this.createBranchIfMissing = Optional.of(createBranchIfMissing);
                return this;
            }

            public Builder setAdditionalParents(List<ObjectId> additionalParents)
            {
                this.additionalParents = requireNonNull(additionalParents, "additionalParents is null");
                return this;
            }

            public Builder setRetryMode(RetryMode retryMode)
            {
                this.retryMode = requireNonNull(retryMode, "retryMode is null");
                return this;
            }

            public Builder setSigner(Signer signer)
            {
                this.signer = Optional.ofNullable(signer);
                return this;
            }

            public Builder setTimestamp(Instant timestamp)
            {
                this.timestamp = Optional.ofNullable(timestamp);
                return this;
            }

            public CommitRequest build()
            {
                return new CommitRequest(this);
            }
        }
    }

    public static final class RefUpdateRequest
    {
        private final String schemaName;
        private final String fullRefName;
        private final ConnectorSession session;
        private final Optional<ObjectId> expectedOldOid;
        private final Optional<ObjectId> newOid;
        private final boolean force;
        private final Optional<Boolean> push;
        private final RetryMode retryMode;

        private RefUpdateRequest(Builder builder)
        {
            this.schemaName = builder.schemaName;
            this.fullRefName = builder.fullRefName;
            this.session = builder.session;
            this.expectedOldOid = builder.expectedOldOid;
            this.newOid = builder.newOid;
            this.force = builder.force;
            this.push = builder.push;
            this.retryMode = builder.retryMode;
        }

        public static Builder builder(String schemaName, String fullRefName, ConnectorSession session)
        {
            return new Builder(schemaName, fullRefName, session);
        }

        public String schemaName()
        {
            return schemaName;
        }

        public String fullRefName()
        {
            return fullRefName;
        }

        public ConnectorSession session()
        {
            return session;
        }

        public Optional<ObjectId> expectedOldOid()
        {
            return expectedOldOid;
        }

        public Optional<ObjectId> newOid()
        {
            return newOid;
        }

        public boolean force()
        {
            return force;
        }

        public Optional<Boolean> push()
        {
            return push;
        }

        public RetryMode retryMode()
        {
            return retryMode;
        }

        public static final class Builder
        {
            private final String schemaName;
            private final String fullRefName;
            private final ConnectorSession session;
            private Optional<ObjectId> expectedOldOid = Optional.empty();
            private Optional<ObjectId> newOid = Optional.empty();
            private boolean force;
            private Optional<Boolean> push = Optional.empty();
            private RetryMode retryMode = RetryMode.NO_RETRIES;

            private Builder(String schemaName, String fullRefName, ConnectorSession session)
            {
                this.schemaName = requireNonNull(schemaName, "schemaName is null");
                this.fullRefName = requireNonNull(fullRefName, "fullRefName is null");
                this.session = requireNonNull(session, "session is null");
            }

            public Builder setExpectedOldOid(ObjectId expectedOldOid)
            {
                this.expectedOldOid = Optional.ofNullable(expectedOldOid);
                return this;
            }

            public Builder setNewOid(ObjectId newOid)
            {
                this.newOid = Optional.ofNullable(newOid);
                return this;
            }

            public Builder setForce(boolean force)
            {
                this.force = force;
                return this;
            }

            public Builder setPush(boolean push)
            {
                this.push = Optional.of(push);
                return this;
            }

            public Builder setRetryMode(RetryMode retryMode)
            {
                this.retryMode = requireNonNull(retryMode, "retryMode is null");
                return this;
            }

            public RefUpdateRequest build()
            {
                return new RefUpdateRequest(this);
            }
        }
    }

    public static final class WriteResult
    {
        private final String fullRefName;
        private final ObjectId oldOid;
        private final ObjectId newOid;
        private final boolean pushed;

        private WriteResult(Builder builder)
        {
            this.fullRefName = builder.fullRefName;
            this.oldOid = builder.oldOid;
            this.newOid = builder.newOid;
            this.pushed = builder.pushed;
        }

        public static Builder builder(String fullRefName, ObjectId oldOid, ObjectId newOid)
        {
            return new Builder(fullRefName, oldOid, newOid);
        }

        public String fullRefName()
        {
            return fullRefName;
        }

        public ObjectId oldOid()
        {
            return oldOid;
        }

        public ObjectId newOid()
        {
            return newOid;
        }

        public boolean pushed()
        {
            return pushed;
        }

        public static final class Builder
        {
            private final String fullRefName;
            private final ObjectId oldOid;
            private final ObjectId newOid;
            private boolean pushed;

            private Builder(String fullRefName, ObjectId oldOid, ObjectId newOid)
            {
                this.fullRefName = requireNonNull(fullRefName, "fullRefName is null");
                this.oldOid = requireNonNull(oldOid, "oldOid is null").copy();
                this.newOid = requireNonNull(newOid, "newOid is null").copy();
            }

            public Builder setPushed(boolean pushed)
            {
                this.pushed = pushed;
                return this;
            }

            public WriteResult build()
            {
                return new WriteResult(this);
            }
        }
    }

    public static final class RefBatchEntry
    {
        public enum RefAction
        {
            CREATE,
            UPDATE,
            DELETE,
        }

        private final String fullRefName;
        private final RefAction action;
        private final Optional<ObjectId> expectedOldOid;
        private final Optional<ObjectId> newOid;
        private final boolean allowForce;

        private RefBatchEntry(Builder builder)
        {
            this.fullRefName = builder.fullRefName;
            this.action = builder.action;
            this.expectedOldOid = builder.expectedOldOid;
            this.newOid = builder.newOid;
            this.allowForce = builder.allowForce;
        }

        public static Builder builder(String fullRefName, RefAction action)
        {
            return new Builder(fullRefName, action);
        }

        public String fullRefName()
        {
            return fullRefName;
        }

        public RefAction action()
        {
            return action;
        }

        public Optional<ObjectId> expectedOldOid()
        {
            return expectedOldOid;
        }

        public Optional<ObjectId> newOid()
        {
            return newOid;
        }

        public boolean allowForce()
        {
            return allowForce;
        }

        public static final class Builder
        {
            private final String fullRefName;
            private final RefAction action;
            private Optional<ObjectId> expectedOldOid = Optional.empty();
            private Optional<ObjectId> newOid = Optional.empty();
            private boolean allowForce;

            private Builder(String fullRefName, RefAction action)
            {
                this.fullRefName = requireNonNull(fullRefName, "fullRefName is null");
                this.action = requireNonNull(action, "action is null");
            }

            public Builder setExpectedOldOid(ObjectId expectedOldOid)
            {
                this.expectedOldOid = Optional.ofNullable(expectedOldOid).map(ObjectId::copy);
                return this;
            }

            public Builder setNewOid(ObjectId newOid)
            {
                this.newOid = Optional.ofNullable(newOid).map(ObjectId::copy);
                return this;
            }

            public Builder setAllowForce(boolean allowForce)
            {
                this.allowForce = allowForce;
                return this;
            }

            public RefBatchEntry build()
            {
                return new RefBatchEntry(this);
            }
        }
    }

    public static final class RefBatchRequest
    {
        private final String schemaName;
        private final ConnectorSession session;
        private final List<RefBatchEntry> entries;
        private final Optional<Boolean> push;
        private final RetryMode retryMode;

        private RefBatchRequest(Builder builder)
        {
            this.schemaName = builder.schemaName;
            this.session = builder.session;
            this.entries = ImmutableList.copyOf(builder.entries);
            this.push = builder.push;
            this.retryMode = builder.retryMode;
        }

        public static Builder builder(String schemaName, ConnectorSession session)
        {
            return new Builder(schemaName, session);
        }

        public String schemaName()
        {
            return schemaName;
        }

        public ConnectorSession session()
        {
            return session;
        }

        public List<RefBatchEntry> entries()
        {
            return entries;
        }

        public Optional<Boolean> push()
        {
            return push;
        }

        public RetryMode retryMode()
        {
            return retryMode;
        }

        public static final class Builder
        {
            private final String schemaName;
            private final ConnectorSession session;
            private List<RefBatchEntry> entries = List.of();
            private Optional<Boolean> push = Optional.empty();
            private RetryMode retryMode = RetryMode.NO_RETRIES;

            private Builder(String schemaName, ConnectorSession session)
            {
                this.schemaName = requireNonNull(schemaName, "schemaName is null");
                this.session = requireNonNull(session, "session is null");
            }

            public Builder setEntries(List<RefBatchEntry> entries)
            {
                this.entries = requireNonNull(entries, "entries is null");
                return this;
            }

            public Builder setPush(boolean push)
            {
                this.push = Optional.of(push);
                return this;
            }

            public Builder setRetryMode(RetryMode retryMode)
            {
                this.retryMode = requireNonNull(retryMode, "retryMode is null");
                return this;
            }

            public RefBatchRequest build()
            {
                return new RefBatchRequest(this);
            }
        }
    }

    public static final class AnnotatedTagSpec
    {
        private final String message;
        private final Optional<String> taggerName;
        private final Optional<String> taggerEmail;
        private final Optional<Instant> tagTime;
        private final Optional<ZoneId> tagZone;

        private AnnotatedTagSpec(Builder builder)
        {
            this.message = builder.message;
            this.taggerName = builder.taggerName;
            this.taggerEmail = builder.taggerEmail;
            this.tagTime = builder.tagTime;
            this.tagZone = builder.tagZone;
        }

        public static Builder builder(String message)
        {
            return new Builder(message);
        }

        public String message()
        {
            return message;
        }

        public Optional<String> taggerName()
        {
            return taggerName;
        }

        public Optional<String> taggerEmail()
        {
            return taggerEmail;
        }

        public Optional<Instant> tagTime()
        {
            return tagTime;
        }

        public Optional<ZoneId> tagZone()
        {
            return tagZone;
        }

        public static final class Builder
        {
            private final String message;
            private Optional<String> taggerName = Optional.empty();
            private Optional<String> taggerEmail = Optional.empty();
            private Optional<Instant> tagTime = Optional.empty();
            private Optional<ZoneId> tagZone = Optional.empty();

            private Builder(String message)
            {
                this.message = requireNonNull(message, "message is null");
            }

            public Builder setTaggerName(String taggerName)
            {
                this.taggerName = Optional.ofNullable(taggerName);
                return this;
            }

            public Builder setTaggerEmail(String taggerEmail)
            {
                this.taggerEmail = Optional.ofNullable(taggerEmail);
                return this;
            }

            public Builder setTagTime(Instant tagTime)
            {
                this.tagTime = Optional.ofNullable(tagTime);
                return this;
            }

            public Builder setTagZone(ZoneId tagZone)
            {
                this.tagZone = Optional.ofNullable(tagZone);
                return this;
            }

            public AnnotatedTagSpec build()
            {
                return new AnnotatedTagSpec(this);
            }
        }
    }

    public static final class TagMutation
    {
        public enum TagAction
        {
            CREATE,
            UPDATE,
            DELETE,
        }

        private final String fullRefName;
        private final TagAction action;
        private final Optional<ObjectId> expectedOldOid;
        private final Optional<ObjectId> explicitTargetOid;
        private final Optional<AnnotatedTagSpec> annotatedTag;

        private TagMutation(Builder builder)
        {
            this.fullRefName = builder.fullRefName;
            this.action = builder.action;
            this.expectedOldOid = builder.expectedOldOid;
            this.explicitTargetOid = builder.explicitTargetOid;
            this.annotatedTag = builder.annotatedTag;
        }

        public static Builder builder(String fullRefName, TagAction action)
        {
            return new Builder(fullRefName, action);
        }

        public String fullRefName()
        {
            return fullRefName;
        }

        public TagAction action()
        {
            return action;
        }

        public Optional<ObjectId> expectedOldOid()
        {
            return expectedOldOid;
        }

        public Optional<ObjectId> explicitTargetOid()
        {
            return explicitTargetOid;
        }

        public Optional<AnnotatedTagSpec> annotatedTag()
        {
            return annotatedTag;
        }

        public static final class Builder
        {
            private final String fullRefName;
            private final TagAction action;
            private Optional<ObjectId> expectedOldOid = Optional.empty();
            private Optional<ObjectId> explicitTargetOid = Optional.empty();
            private Optional<AnnotatedTagSpec> annotatedTag = Optional.empty();

            private Builder(String fullRefName, TagAction action)
            {
                this.fullRefName = requireNonNull(fullRefName, "fullRefName is null");
                this.action = requireNonNull(action, "action is null");
            }

            public Builder setExpectedOldOid(ObjectId expectedOldOid)
            {
                this.expectedOldOid = Optional.ofNullable(expectedOldOid).map(ObjectId::copy);
                return this;
            }

            public Builder setExplicitTargetOid(ObjectId explicitTargetOid)
            {
                this.explicitTargetOid = Optional.ofNullable(explicitTargetOid).map(ObjectId::copy);
                return this;
            }

            public Builder setAnnotatedTag(AnnotatedTagSpec annotatedTag)
            {
                this.annotatedTag = Optional.ofNullable(annotatedTag);
                return this;
            }

            public TagMutation build()
            {
                return new TagMutation(this);
            }
        }
    }

    public static final class TagBatchRequest
    {
        private final String schemaName;
        private final ConnectorSession session;
        private final List<TagMutation> mutations;
        private final Optional<Boolean> push;
        private final RetryMode retryMode;
        private final Optional<Instant> timestamp;

        private TagBatchRequest(Builder builder)
        {
            this.schemaName = builder.schemaName;
            this.session = builder.session;
            this.mutations = ImmutableList.copyOf(builder.mutations);
            this.push = builder.push;
            this.retryMode = builder.retryMode;
            this.timestamp = builder.timestamp;
        }

        public static Builder builder(String schemaName, ConnectorSession session)
        {
            return new Builder(schemaName, session);
        }

        public String schemaName()
        {
            return schemaName;
        }

        public ConnectorSession session()
        {
            return session;
        }

        public List<TagMutation> mutations()
        {
            return mutations;
        }

        public Optional<Boolean> push()
        {
            return push;
        }

        public RetryMode retryMode()
        {
            return retryMode;
        }

        public Optional<Instant> timestamp()
        {
            return timestamp;
        }

        public static final class Builder
        {
            private final String schemaName;
            private final ConnectorSession session;
            private List<TagMutation> mutations = List.of();
            private Optional<Boolean> push = Optional.empty();
            private RetryMode retryMode = RetryMode.NO_RETRIES;
            private Optional<Instant> timestamp = Optional.empty();

            private Builder(String schemaName, ConnectorSession session)
            {
                this.schemaName = requireNonNull(schemaName, "schemaName is null");
                this.session = requireNonNull(session, "session is null");
            }

            public Builder setMutations(List<TagMutation> mutations)
            {
                this.mutations = requireNonNull(mutations, "mutations is null");
                return this;
            }

            public Builder setPush(boolean push)
            {
                this.push = Optional.of(push);
                return this;
            }

            public Builder setRetryMode(RetryMode retryMode)
            {
                this.retryMode = requireNonNull(retryMode, "retryMode is null");
                return this;
            }

            public Builder setTimestamp(Instant timestamp)
            {
                this.timestamp = Optional.ofNullable(timestamp);
                return this;
            }

            public TagBatchRequest build()
            {
                return new TagBatchRequest(this);
            }
        }
    }

    public static final class NoteMutation
    {
        public enum NoteAction
        {
            INSERT,
            UPDATE,
            DELETE,
        }

        private final String noteRef;
        private final ObjectId targetObjectId;
        private final NoteAction action;
        private final Optional<ObjectId> expectedNoteObjectId;
        private final Optional<String> contents;

        private NoteMutation(Builder builder)
        {
            this.noteRef = builder.noteRef;
            this.targetObjectId = builder.targetObjectId;
            this.action = builder.action;
            this.expectedNoteObjectId = builder.expectedNoteObjectId;
            this.contents = builder.contents;
        }

        public static Builder builder(String noteRef, ObjectId targetObjectId, NoteAction action)
        {
            return new Builder(noteRef, targetObjectId, action);
        }

        public String noteRef()
        {
            return noteRef;
        }

        public ObjectId targetObjectId()
        {
            return targetObjectId;
        }

        public NoteAction action()
        {
            return action;
        }

        public Optional<ObjectId> expectedNoteObjectId()
        {
            return expectedNoteObjectId;
        }

        public Optional<String> contents()
        {
            return contents;
        }

        public static final class Builder
        {
            private final String noteRef;
            private final ObjectId targetObjectId;
            private final NoteAction action;
            private Optional<ObjectId> expectedNoteObjectId = Optional.empty();
            private Optional<String> contents = Optional.empty();

            private Builder(String noteRef, ObjectId targetObjectId, NoteAction action)
            {
                this.noteRef = requireNonNull(noteRef, "noteRef is null");
                this.targetObjectId = requireNonNull(targetObjectId, "targetObjectId is null").copy();
                this.action = requireNonNull(action, "action is null");
            }

            public Builder setExpectedNoteObjectId(ObjectId expectedNoteObjectId)
            {
                this.expectedNoteObjectId = Optional.ofNullable(expectedNoteObjectId).map(ObjectId::copy);
                return this;
            }

            public Builder setContents(String contents)
            {
                this.contents = Optional.ofNullable(contents);
                return this;
            }

            public NoteMutation build()
            {
                if (action != NoteAction.DELETE && contents.isEmpty()) {
                    throw new TrinoException(INVALID_ARGUMENTS, "Note contents must not be null");
                }
                return new NoteMutation(this);
            }
        }
    }

    public static final class NoteBatchRequest
    {
        private final String schemaName;
        private final ConnectorSession session;
        private final List<NoteMutation> mutations;
        private final Optional<String> message;
        private final Optional<Boolean> push;
        private final RetryMode retryMode;
        private final Optional<Instant> timestamp;

        private NoteBatchRequest(Builder builder)
        {
            this.schemaName = builder.schemaName;
            this.session = builder.session;
            this.mutations = ImmutableList.copyOf(builder.mutations);
            this.message = builder.message;
            this.push = builder.push;
            this.retryMode = builder.retryMode;
            this.timestamp = builder.timestamp;
        }

        public static Builder builder(String schemaName, ConnectorSession session)
        {
            return new Builder(schemaName, session);
        }

        public String schemaName()
        {
            return schemaName;
        }

        public ConnectorSession session()
        {
            return session;
        }

        public List<NoteMutation> mutations()
        {
            return mutations;
        }

        public Optional<String> message()
        {
            return message;
        }

        public Optional<Boolean> push()
        {
            return push;
        }

        public RetryMode retryMode()
        {
            return retryMode;
        }

        public Optional<Instant> timestamp()
        {
            return timestamp;
        }

        public static final class Builder
        {
            private final String schemaName;
            private final ConnectorSession session;
            private List<NoteMutation> mutations = List.of();
            private Optional<String> message = Optional.empty();
            private Optional<Boolean> push = Optional.empty();
            private RetryMode retryMode = RetryMode.NO_RETRIES;
            private Optional<Instant> timestamp = Optional.empty();

            private Builder(String schemaName, ConnectorSession session)
            {
                this.schemaName = requireNonNull(schemaName, "schemaName is null");
                this.session = requireNonNull(session, "session is null");
            }

            public Builder setMutations(List<NoteMutation> mutations)
            {
                this.mutations = requireNonNull(mutations, "mutations is null");
                return this;
            }

            public Builder setMessage(String message)
            {
                this.message = Optional.ofNullable(message);
                return this;
            }

            public Builder setPush(boolean push)
            {
                this.push = Optional.of(push);
                return this;
            }

            public Builder setRetryMode(RetryMode retryMode)
            {
                this.retryMode = requireNonNull(retryMode, "retryMode is null");
                return this;
            }

            public Builder setTimestamp(Instant timestamp)
            {
                this.timestamp = Optional.ofNullable(timestamp);
                return this;
            }

            public NoteBatchRequest build()
            {
                return new NoteBatchRequest(this);
            }
        }
    }

    public static final class ObjectInsertRequest
    {
        private final String schemaName;
        private final ConnectorSession session;
        private final List<byte[]> blobs;
        private final Optional<Boolean> push;
        private final RetryMode retryMode;

        private ObjectInsertRequest(Builder builder)
        {
            this.schemaName = builder.schemaName;
            this.session = builder.session;
            this.blobs = builder.blobs.stream()
                    .map(bytes -> requireNonNull(bytes, "blob is null").clone())
                    .collect(toImmutableList());
            this.push = builder.push;
            this.retryMode = builder.retryMode;
        }

        public static Builder builder(String schemaName, ConnectorSession session)
        {
            return new Builder(schemaName, session);
        }

        public String schemaName()
        {
            return schemaName;
        }

        public ConnectorSession session()
        {
            return session;
        }

        public List<byte[]> blobs()
        {
            return blobs;
        }

        public Optional<Boolean> push()
        {
            return push;
        }

        public RetryMode retryMode()
        {
            return retryMode;
        }

        public static final class Builder
        {
            private final String schemaName;
            private final ConnectorSession session;
            private List<byte[]> blobs = List.of();
            private Optional<Boolean> push = Optional.empty();
            private RetryMode retryMode = RetryMode.NO_RETRIES;

            private Builder(String schemaName, ConnectorSession session)
            {
                this.schemaName = requireNonNull(schemaName, "schemaName is null");
                this.session = requireNonNull(session, "session is null");
            }

            public Builder setBlobs(List<byte[]> blobs)
            {
                this.blobs = requireNonNull(blobs, "blobs is null");
                return this;
            }

            public Builder setPush(boolean push)
            {
                this.push = Optional.of(push);
                return this;
            }

            public Builder setRetryMode(RetryMode retryMode)
            {
                this.retryMode = requireNonNull(retryMode, "retryMode is null");
                return this;
            }

            public ObjectInsertRequest build()
            {
                return new ObjectInsertRequest(this);
            }
        }
    }

    public static final class PlumbingCommitSpec
    {
        private final ObjectId treeId;
        private final List<ObjectId> parents;
        private final String message;
        private final Optional<String> authorName;
        private final Optional<String> authorEmail;
        private final Optional<Instant> authorTime;
        private final Optional<ZoneId> authorZone;
        private final Optional<String> committerName;
        private final Optional<String> committerEmail;
        private final Optional<Instant> commitTime;
        private final Optional<ZoneId> commitZone;

        private PlumbingCommitSpec(Builder builder)
        {
            this.treeId = builder.treeId;
            this.parents = ImmutableList.copyOf(builder.parents);
            this.message = builder.message;
            this.authorName = builder.authorName;
            this.authorEmail = builder.authorEmail;
            this.authorTime = builder.authorTime;
            this.authorZone = builder.authorZone;
            this.committerName = builder.committerName;
            this.committerEmail = builder.committerEmail;
            this.commitTime = builder.commitTime;
            this.commitZone = builder.commitZone;
        }

        public static Builder builder(ObjectId treeId, String message)
        {
            return new Builder(treeId, message);
        }

        public ObjectId treeId()
        {
            return treeId;
        }

        public List<ObjectId> parents()
        {
            return parents;
        }

        public String message()
        {
            return message;
        }

        public Optional<String> authorName()
        {
            return authorName;
        }

        public Optional<String> authorEmail()
        {
            return authorEmail;
        }

        public Optional<Instant> authorTime()
        {
            return authorTime;
        }

        public Optional<ZoneId> authorZone()
        {
            return authorZone;
        }

        public Optional<String> committerName()
        {
            return committerName;
        }

        public Optional<String> committerEmail()
        {
            return committerEmail;
        }

        public Optional<Instant> commitTime()
        {
            return commitTime;
        }

        public Optional<ZoneId> commitZone()
        {
            return commitZone;
        }

        public static final class Builder
        {
            private final ObjectId treeId;
            private final String message;
            private List<ObjectId> parents = List.of();
            private Optional<String> authorName = Optional.empty();
            private Optional<String> authorEmail = Optional.empty();
            private Optional<Instant> authorTime = Optional.empty();
            private Optional<ZoneId> authorZone = Optional.empty();
            private Optional<String> committerName = Optional.empty();
            private Optional<String> committerEmail = Optional.empty();
            private Optional<Instant> commitTime = Optional.empty();
            private Optional<ZoneId> commitZone = Optional.empty();

            private Builder(ObjectId treeId, String message)
            {
                this.treeId = requireNonNull(treeId, "treeId is null").copy();
                this.message = requireNonNull(message, "message is null");
            }

            public Builder setParents(List<ObjectId> parents)
            {
                this.parents = requireNonNull(parents, "parents is null").stream()
                        .map(parent -> requireNonNull(parent, "parent is null").copy())
                        .collect(toImmutableList());
                return this;
            }

            public Builder setAuthorName(String authorName)
            {
                this.authorName = Optional.ofNullable(authorName);
                return this;
            }

            public Builder setAuthorEmail(String authorEmail)
            {
                this.authorEmail = Optional.ofNullable(authorEmail);
                return this;
            }

            public Builder setAuthorTime(Instant authorTime)
            {
                this.authorTime = Optional.ofNullable(authorTime);
                return this;
            }

            public Builder setAuthorZone(ZoneId authorZone)
            {
                this.authorZone = Optional.ofNullable(authorZone);
                return this;
            }

            public Builder setCommitterName(String committerName)
            {
                this.committerName = Optional.ofNullable(committerName);
                return this;
            }

            public Builder setCommitterEmail(String committerEmail)
            {
                this.committerEmail = Optional.ofNullable(committerEmail);
                return this;
            }

            public Builder setCommitTime(Instant commitTime)
            {
                this.commitTime = Optional.ofNullable(commitTime);
                return this;
            }

            public Builder setCommitZone(ZoneId commitZone)
            {
                this.commitZone = Optional.ofNullable(commitZone);
                return this;
            }

            public PlumbingCommitSpec build()
            {
                return new PlumbingCommitSpec(this);
            }
        }
    }

    public static final class CommitInsertRequest
    {
        private final String schemaName;
        private final ConnectorSession session;
        private final List<PlumbingCommitSpec> commits;
        private final Optional<Boolean> push;
        private final RetryMode retryMode;
        private final Optional<Instant> timestamp;

        private CommitInsertRequest(Builder builder)
        {
            this.schemaName = builder.schemaName;
            this.session = builder.session;
            this.commits = ImmutableList.copyOf(builder.commits);
            this.push = builder.push;
            this.retryMode = builder.retryMode;
            this.timestamp = builder.timestamp;
        }

        public static Builder builder(String schemaName, ConnectorSession session)
        {
            return new Builder(schemaName, session);
        }

        public String schemaName()
        {
            return schemaName;
        }

        public ConnectorSession session()
        {
            return session;
        }

        public List<PlumbingCommitSpec> commits()
        {
            return commits;
        }

        public Optional<Boolean> push()
        {
            return push;
        }

        public RetryMode retryMode()
        {
            return retryMode;
        }

        public Optional<Instant> timestamp()
        {
            return timestamp;
        }

        public static final class Builder
        {
            private final String schemaName;
            private final ConnectorSession session;
            private List<PlumbingCommitSpec> commits = List.of();
            private Optional<Boolean> push = Optional.empty();
            private RetryMode retryMode = RetryMode.NO_RETRIES;
            private Optional<Instant> timestamp = Optional.empty();

            private Builder(String schemaName, ConnectorSession session)
            {
                this.schemaName = requireNonNull(schemaName, "schemaName is null");
                this.session = requireNonNull(session, "session is null");
            }

            public Builder setCommits(List<PlumbingCommitSpec> commits)
            {
                this.commits = requireNonNull(commits, "commits is null");
                return this;
            }

            public Builder setPush(boolean push)
            {
                this.push = Optional.of(push);
                return this;
            }

            public Builder setRetryMode(RetryMode retryMode)
            {
                this.retryMode = requireNonNull(retryMode, "retryMode is null");
                return this;
            }

            public Builder setTimestamp(Instant timestamp)
            {
                this.timestamp = Optional.ofNullable(timestamp);
                return this;
            }

            public CommitInsertRequest build()
            {
                return new CommitInsertRequest(this);
            }
        }
    }
}
