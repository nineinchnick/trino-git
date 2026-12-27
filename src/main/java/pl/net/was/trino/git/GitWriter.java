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
import org.eclipse.jgit.errors.NotSupportedException;
import org.eclipse.jgit.lib.CommitBuilder;
import org.eclipse.jgit.lib.FileMode;
import org.eclipse.jgit.lib.GpgConfig;
import org.eclipse.jgit.lib.NullProgressMonitor;
import org.eclipse.jgit.lib.ObjectId;
import org.eclipse.jgit.lib.ObjectInserter;
import org.eclipse.jgit.lib.ObjectReader;
import org.eclipse.jgit.lib.PersonIdent;
import org.eclipse.jgit.lib.Ref;
import org.eclipse.jgit.lib.RefUpdate;
import org.eclipse.jgit.lib.Repository;
import org.eclipse.jgit.lib.Signer;
import org.eclipse.jgit.revwalk.RevCommit;
import org.eclipse.jgit.revwalk.RevObject;
import org.eclipse.jgit.revwalk.RevWalk;
import org.eclipse.jgit.transport.BasePackPushConnection;
import org.eclipse.jgit.transport.PushConnection;
import org.eclipse.jgit.transport.RemoteRefUpdate;
import org.eclipse.jgit.transport.Transport;
import pl.net.was.trino.git.GitRepositoryManager.PendingRefState;
import pl.net.was.trino.git.GitRepositoryManager.WriteContext;

import java.io.IOException;
import java.time.Instant;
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
import static org.eclipse.jgit.lib.Constants.R_HEADS;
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
                        state.remoteAccepted()));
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
        Repository publishedRepo = context.repository();
        Repository stagingRepo = context.stagingRepository();
        boolean isDelete = newOid.equals(ObjectId.zeroId());

        if (context.spec().mode() == RepositoryMode.LOCAL_DIRECT) {
            if (isDelete) {
                deleteLocalCasRef(publishedRepo, fullRefName, actualOldOid, committer);
            }
            else if (!actualOldOid.equals(newOid)) {
                applyLocalCasRefUpdate(publishedRepo, fullRefName, actualOldOid, newOid, force, committer, refLogMessage);
            }
            refreshGenerations.refresh(schemaName);
            return WriteResult.builder(fullRefName, actualOldOid, newOid)
                    .setPushed(false)
                    .build();
        }

        if (!push) {
            if (actualOldOid.equals(newOid)) {
                return WriteResult.builder(fullRefName, actualOldOid, newOid)
                        .setPushed(false)
                        .build();
            }
            PendingRefState existingPending = pending.get(fullRefName);
            ObjectId expectedRemote = existingPending == null ? actualOldOid : existingPending.expectedRemoteOid();
            String stagedRef = pendingRefName(fullRefName);
            if (newOid.equals(expectedRemote)) {
                deletePendingRefChecked(stagingRepo, stagedRef, committer);
                pending.remove(fullRefName);
            }
            else {
                if (isDelete) {
                    deletePendingRefChecked(stagingRepo, stagedRef, committer);
                }
                else {
                    applyLocalCasRefUpdate(
                            stagingRepo,
                            stagedRef,
                            readExactRefObjectId(stagingRepo, stagedRef),
                            newOid,
                            true,
                            committer,
                            refLogMessage);
                }
                pending.put(fullRefName, new PendingRefState(expectedRemote, newOid, false));
            }
            context.writePendingRefs(pending);
            return WriteResult.builder(fullRefName, actualOldOid, newOid)
                    .setPushed(false)
                    .build();
        }

        // remote_clone with push=true: stage and persist intended mutation BEFORE pushing so crash recovery never loses the target OID
        PendingRefState existingPending = pending.get(fullRefName);
        ObjectId expectedRemote = existingPending == null ? actualOldOid : existingPending.expectedRemoteOid();
        String stagedRef = pendingRefName(fullRefName);
        ObjectId previousStagedOid = readExactRefObjectId(stagingRepo, stagedRef);
        if (!isDelete) {
            applyLocalCasRefUpdate(stagingRepo, stagedRef, previousStagedOid, newOid, true, committer, refLogMessage);
        }
        pending.put(fullRefName, new PendingRefState(expectedRemote, newOid, false));
        context.writePendingRefs(pending);

        PlannedPush planned = new PlannedPush(
                fullRefName,
                isDelete ? null : stagedRef,
                expectedRemote,
                newOid,
                force,
                false);
        try {
            PushBatchOutcome outcome = executeAtomicPush(context, List.of(planned));
            if (outcome.failure() != null) {
                throw outcome.failure();
            }
        }
        catch (Throwable t) {
            if (!isDelete) {
                rollbackLocalRef(stagingRepo, stagedRef, newOid, previousStagedOid, committer);
            }
            restorePendingEntryQuietly(context, pending, fullRefName, existingPending);
            throw t;
        }
        reconcileAndClearAfterPush(context, schemaName, List.of(planned), pending, committer);
        return WriteResult.builder(fullRefName, actualOldOid, newOid)
                .setPushed(true)
                .build();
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

        validateNoPathCollisions(dirCache, upserts);

        try (ObjectInserter inserter = repository.newObjectInserter()) {
            if (!upserts.isEmpty()) {
                DirCacheEditor upsertEditor = dirCache.editor();
                for (FileChange upsert : upserts) {
                    ObjectId blobId = inserter.insert(OBJ_BLOB, upsert.content());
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

    private static void restorePendingEntryQuietly(
            WriteContext context,
            Map<String, PendingRefState> pending,
            String fullRefName,
            PendingRefState previous)
    {
        if (previous == null) {
            pending.remove(fullRefName);
        }
        else {
            pending.put(fullRefName, previous);
        }
        try {
            context.writePendingRefs(pending);
        }
        catch (IOException | RuntimeException e) {
            log.error(e, "Failed to restore pending metadata for ref %s after rejected push", fullRefName);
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
                if (!planned.isDelete() && actualRemoteOid.equals(planned.newOid())) {
                    // remote already has this exact target object (for example after an interrupted prior push cleanup)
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

    private record PlannedPush(
            String fullRefName,
            String srcRefName,
            ObjectId expectedRemoteOid,
            ObjectId newOid,
            boolean force,
            boolean remoteAccepted)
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
            DELETE,
        }

        private final String path;
        private final Kind kind;
        private final FileMode fileMode;
        private final byte[] content;
        private final boolean requireExists;

        private FileChange(String path, Kind kind, FileMode fileMode, byte[] content, boolean requireExists)
        {
            GitWriteGuard.validatePath(path);
            this.path = path;
            this.kind = requireNonNull(kind, "kind is null");
            this.fileMode = fileMode;
            this.content = content;
            this.requireExists = requireExists;
        }

        public static FileChange upsert(String path, byte[] content)
        {
            return upsert(path, FileMode.REGULAR_FILE, content);
        }

        public static FileChange upsert(String path, FileMode fileMode, byte[] content)
        {
            GitWriteGuard.validateBlobFileMode(fileMode);
            requireNonNull(content, "content is null");
            return new FileChange(path, Kind.UPSERT, fileMode, content.clone(), false);
        }

        public static FileChange delete(String path)
        {
            return new FileChange(path, Kind.DELETE, null, null, true);
        }

        public static FileChange deleteIfExists(String path)
        {
            return new FileChange(path, Kind.DELETE, null, null, false);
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

        public int contentLength()
        {
            return content == null ? 0 : content.length;
        }

        public boolean requireExists()
        {
            return requireExists;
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
}
