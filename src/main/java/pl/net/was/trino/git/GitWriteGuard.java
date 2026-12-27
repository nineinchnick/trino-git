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
import io.trino.spi.TrinoException;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.RetryMode;
import org.eclipse.jgit.errors.CorruptObjectException;
import org.eclipse.jgit.lib.FileMode;
import org.eclipse.jgit.lib.ObjectChecker;
import org.eclipse.jgit.lib.ObjectId;
import org.eclipse.jgit.lib.PersonIdent;
import org.eclipse.jgit.lib.Ref;
import org.eclipse.jgit.lib.Repository;
import org.eclipse.jgit.revwalk.FooterLine;
import org.eclipse.jgit.transport.RefSpec;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.attribute.BasicFileAttributes;
import java.time.Instant;
import java.time.ZoneId;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Stream;

import static io.trino.spi.StandardErrorCode.INVALID_ARGUMENTS;
import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.nio.file.LinkOption.NOFOLLOW_LINKS;
import static java.util.Locale.ENGLISH;
import static java.util.Objects.requireNonNull;
import static org.eclipse.jgit.lib.Constants.HEAD;
import static org.eclipse.jgit.lib.Constants.R_HEADS;
import static org.eclipse.jgit.lib.Constants.R_NOTES;
import static org.eclipse.jgit.lib.Constants.R_REFS;
import static org.eclipse.jgit.lib.Constants.R_TAGS;
import static pl.net.was.trino.git.GitErrorCode.GIT_CONFLICT;
import static pl.net.was.trino.git.GitErrorCode.GIT_INVALID_PATH;
import static pl.net.was.trino.git.GitErrorCode.GIT_INVALID_REF;
import static pl.net.was.trino.git.GitErrorCode.GIT_NON_FAST_FORWARD;
import static pl.net.was.trino.git.GitErrorCode.GIT_OPEN_ERROR;
import static pl.net.was.trino.git.GitErrorCode.GIT_PROTECTED_BRANCH;
import static pl.net.was.trino.git.GitErrorCode.GIT_READ_ERROR;
import static pl.net.was.trino.git.GitErrorCode.GIT_WRITE_DISABLED;

public final class GitWriteGuard
{
    static final String PENDING_REF_PREFIX = "refs/trino-pending/";
    static final int MAX_PATH_BYTES = 4096;
    static final int MAX_REF_NAME_BYTES = 4096;
    static final int MAX_IDENTITY_BYTES = 1024;
    static final int MAX_ZONE_ID_BYTES = 128;
    static final int MAX_COMMIT_MESSAGE_BYTES = 1_048_576;

    private static final String QUERY_ID_TRAILER_KEY = "Trino-Query-Id";
    private static final String SYMREF_PREFIX = "ref:";

    private final boolean allowWrites;
    private final boolean allowProtectedBranchWrites;
    private final boolean allowForcePush;
    private final String authorEmailTemplate;
    private final boolean allowAutoCommitMessage;
    private final boolean includeQueryIdTrailer;
    private final long maxWritePayloadBytes;
    private final GitBranchAccessControl branchAccessControl;

    @Inject
    public GitWriteGuard(GitConfig config, GitBranchAccessControl branchAccessControl)
    {
        requireNonNull(config, "config is null");
        this.allowWrites = config.isAllowWrites();
        this.allowProtectedBranchWrites = config.isAllowProtectedBranchWrites();
        this.allowForcePush = config.isAllowForcePush();
        this.authorEmailTemplate = config.getAuthorEmailTemplate();
        this.allowAutoCommitMessage = config.isAllowAutoCommitMessage();
        this.includeQueryIdTrailer = config.isIncludeQueryIdTrailer();
        this.maxWritePayloadBytes = config.getMaxWritePayloadBytes().toBytes();
        this.branchAccessControl = requireNonNull(branchAccessControl, "branchAccessControl is null");
    }

    GitWriteGuard(GitConfig config)
    {
        this(config, new GitBranchAccessControl(requireNonNull(config, "config is null")));
    }

    public void requireWritable(RepositorySpec spec)
    {
        requireNonNull(spec, "spec is null");
        if (!allowWrites) {
            throw new TrinoException(
                    GIT_WRITE_DISABLED,
                    "Write operations are disabled for this catalog (set git.allow-writes=true)");
        }
        if (!spec.writable()) {
            throw new TrinoException(
                    GIT_WRITE_DISABLED,
                    "Write operations are disabled for repository '%s' (set writable=true)".formatted(spec.schemaName()));
        }
        if (spec.mode() == RepositoryMode.PARTIAL_CLONE || spec.cloneDepth().isPresent() || spec.filter().isPresent()) {
            throw new TrinoException(
                    NOT_SUPPORTED,
                    "Write operations are not supported on shallow or partial-clone repository '%s'".formatted(spec.schemaName()));
        }
    }

    public void requireWritableRepository(RepositorySpec spec, Repository repository, String targetFullRef)
    {
        requireWritableRepository(spec, repository, targetFullRef, false, false);
    }

    public void requireWritableRepository(
            RepositorySpec spec,
            Repository repository,
            String targetFullRef,
            boolean isDelete,
            boolean isForce)
    {
        requireWritable(spec);
        GitRepositoryManager.RepositoryCapabilities capabilities = inspectCapabilitiesForWrite(repository, spec);
        if (capabilities.effectiveFilter().isPresent() || capabilities.shallow()) {
            throw new TrinoException(
                    NOT_SUPPORTED,
                    "Write operations are not supported on shallow or partial-clone repository '%s'".formatted(spec.schemaName()));
        }
        if (!isCoveredByFetchRefspecs(spec, targetFullRef, isDelete, isForce)) {
            throw new TrinoException(
                    NOT_SUPPORTED,
                    "Target ref '%s' is not compatibly covered by git.fetch-refspecs for repository '%s'".formatted(
                            targetFullRef,
                            spec.schemaName()));
        }
        if (spec.mode() == RepositoryMode.LOCAL_DIRECT && targetFullRef.startsWith(R_HEADS)) {
            checkNoCheckedOutWorktreeConflict(spec, repository, targetFullRef);
        }
    }

    public void requireWritableRepositoryWithoutRef(RepositorySpec spec, Repository repository)
    {
        requireWritable(spec);
        GitRepositoryManager.RepositoryCapabilities capabilities = inspectCapabilitiesForWrite(repository, spec);
        if (capabilities.effectiveFilter().isPresent() || capabilities.shallow()) {
            throw new TrinoException(
                    NOT_SUPPORTED,
                    "Write operations are not supported on shallow or partial-clone repository '%s'".formatted(spec.schemaName()));
        }
    }

    public void checkBranchAccess(
            ConnectorSession session,
            RepositorySpec spec,
            String fullRefName,
            boolean isDelete,
            boolean isForce)
    {
        requireNonNull(session, "session is null");
        requireNonNull(spec, "spec is null");
        validateFullRefName(fullRefName);
        branchAccessControl.checkCanMutateBranch(session, spec.schemaName(), fullRefName, isDelete, isForce);
        checkProtectedBranch(spec, fullRefName, isDelete, isForce);
    }

    public void checkProtectedBranch(RepositorySpec spec, String fullRefName, boolean isDelete, boolean isForce)
    {
        requireNonNull(spec, "spec is null");
        validateFullRefName(fullRefName);
        if (!fullRefName.startsWith(R_HEADS)) {
            return;
        }
        String shortName = fullRefName.substring(R_HEADS.length());
        for (String pattern : spec.protectedBranches()) {
            boolean matched = pattern.startsWith(R_HEADS)
                    ? GlobMatcher.compile(pattern).matches(fullRefName)
                    : GlobMatcher.compile(pattern).matches(shortName);
            if (!matched) {
                continue;
            }
            if (isDelete) {
                throw new TrinoException(
                        GIT_PROTECTED_BRANCH,
                        "Cannot delete protected branch '%s' in repository '%s' (matched pattern '%s')".formatted(
                                shortName,
                                spec.schemaName(),
                                pattern));
            }
            if (isForce) {
                throw new TrinoException(
                        GIT_PROTECTED_BRANCH,
                        "Cannot force-update protected branch '%s' in repository '%s' (matched pattern '%s')".formatted(
                                shortName,
                                spec.schemaName(),
                                pattern));
            }
            if (!allowProtectedBranchWrites) {
                throw new TrinoException(
                        GIT_PROTECTED_BRANCH,
                        "Branch '%s' is protected in repository '%s' (matched pattern '%s'; set git.allow-protected-branch-writes=true to allow fast-forward writes)".formatted(
                                shortName,
                                spec.schemaName(),
                                pattern));
            }
        }
    }

    public void checkForceUpdateAllowed(boolean forceRequested, boolean sessionAllowForceUpdate)
    {
        if (!forceRequested) {
            return;
        }
        if (!allowForcePush) {
            throw new TrinoException(
                    GIT_NON_FAST_FORWARD,
                    "Force ref updates and force pushes are disabled for this catalog (set git.allow-force-push=true)");
        }
        if (!sessionAllowForceUpdate) {
            throw new TrinoException(
                    GIT_NON_FAST_FORWARD,
                    "Force ref updates require session property allow_force_update=true");
        }
    }

    public boolean resolvePush(ConnectorSession session, RepositorySpec spec)
    {
        requireNonNull(session, "session is null");
        requireNonNull(spec, "spec is null");
        Optional<Boolean> sessionPush = GitSessionProperties.getPush(session);
        if (spec.mode() == RepositoryMode.LOCAL_DIRECT) {
            if (Boolean.TRUE.equals(sessionPush.orElse(false))) {
                throw new TrinoException(
                        INVALID_ARGUMENTS,
                        "Cannot push from local_direct repository '%s' (set session property push=false or leave it unset)".formatted(spec.schemaName()));
            }
            return false;
        }
        return sessionPush.orElse(true);
    }

    public void validateRetryMode(RetryMode retryMode)
    {
        requireNonNull(retryMode, "retryMode is null");
        if (retryMode == RetryMode.RETRIES_ENABLED) {
            throw new TrinoException(
                    NOT_SUPPORTED,
                    "Git write operations do not support query retries (RetryMode.RETRIES_ENABLED)");
        }
    }

    public void validatePayloadBytes(long totalBytes)
    {
        if (totalBytes < 0) {
            throw new TrinoException(INVALID_ARGUMENTS, "Write payload size must not be negative");
        }
        if (totalBytes > maxWritePayloadBytes) {
            throw new TrinoException(
                    INVALID_ARGUMENTS,
                    "Write payload size (%d bytes) exceeds git.max-write-payload-bytes (%d bytes)".formatted(
                            totalBytes,
                            maxWritePayloadBytes));
        }
    }

    public long getMaxWritePayloadBytes()
    {
        return maxWritePayloadBytes;
    }

    public PersonIdent resolveAuthor(
            ConnectorSession session,
            Optional<String> explicitName,
            Optional<String> explicitEmail,
            Instant timestamp)
    {
        return resolveAuthor(session, explicitName, explicitEmail, timestamp, ZoneId.of(session.getTimeZoneKey().getId()));
    }

    public PersonIdent resolveAuthor(
            ConnectorSession session,
            Optional<String> explicitName,
            Optional<String> explicitEmail,
            Instant timestamp,
            ZoneId zoneId)
    {
        requireNonNull(session, "session is null");
        requireNonNull(explicitName, "explicitName is null");
        requireNonNull(explicitEmail, "explicitEmail is null");
        requireNonNull(timestamp, "timestamp is null");
        requireNonNull(zoneId, "zoneId is null");

        String name = explicitName
                .or(() -> GitSessionProperties.getAuthorName(session))
                .orElse(session.getUser());
        String email = explicitEmail
                .or(() -> GitSessionProperties.getAuthorEmail(session))
                .orElseGet(() -> renderDefaultEmail(session.getUser()));
        validateIdentity("author name", name);
        validateIdentity("author email", email);
        return new PersonIdent(name, email, timestamp, zoneId);
    }

    public PersonIdent resolveCommitter(ConnectorSession session, Instant timestamp)
    {
        return resolveCommitter(session, Optional.empty(), Optional.empty(), timestamp, ZoneId.of(session.getTimeZoneKey().getId()));
    }

    public PersonIdent resolveCommitter(
            ConnectorSession session,
            Optional<String> explicitName,
            Optional<String> explicitEmail,
            Instant timestamp,
            ZoneId zoneId)
    {
        requireNonNull(session, "session is null");
        requireNonNull(explicitName, "explicitName is null");
        requireNonNull(explicitEmail, "explicitEmail is null");
        requireNonNull(timestamp, "timestamp is null");
        requireNonNull(zoneId, "zoneId is null");

        String name = explicitName.orElse(session.getUser());
        String email = explicitEmail.orElseGet(() -> renderDefaultEmail(session.getUser()));
        validateIdentity("committer name", name);
        validateIdentity("committer email", email);
        return new PersonIdent(name, email, timestamp, zoneId);
    }

    public String formatCommitMessage(Optional<String> explicitMessage, ConnectorSession session, String autoSummary)
    {
        requireNonNull(explicitMessage, "explicitMessage is null");
        requireNonNull(session, "session is null");
        requireNonNull(autoSummary, "autoSummary is null");

        String baseMessage = explicitMessage
                .or(() -> GitSessionProperties.getCommitMessage(session))
                .map(String::stripTrailing)
                .filter(message -> !message.isBlank())
                .orElse(null);

        if (baseMessage == null) {
            if (!allowAutoCommitMessage) {
                throw new TrinoException(
                        INVALID_ARGUMENTS,
                        "Commit message is required (set session property commit_message or enable git.allow-auto-commit-message)");
            }
            baseMessage = autoSummary.strip();
            if (baseMessage.isEmpty()) {
                baseMessage = "Trino write";
            }
        }
        if (baseMessage.indexOf('\0') >= 0) {
            throw new TrinoException(INVALID_ARGUMENTS, "Commit message must not contain NUL bytes");
        }
        String normalized = baseMessage.replace("\r\n", "\n").replace('\r', '\n');
        if (normalized.getBytes(UTF_8).length > MAX_COMMIT_MESSAGE_BYTES) {
            throw new TrinoException(
                    INVALID_ARGUMENTS,
                    "Commit message exceeds maximum length of %d bytes".formatted(MAX_COMMIT_MESSAGE_BYTES));
        }
        if (!includeQueryIdTrailer) {
            return normalized + "\n";
        }
        String queryId = session.getQueryId();
        if (queryId == null || queryId.isBlank() || queryId.indexOf('\n') >= 0 || queryId.indexOf('\r') >= 0 || queryId.indexOf('\0') >= 0) {
            return normalized + "\n";
        }
        String trailerLine = QUERY_ID_TRAILER_KEY + ": " + queryId;
        List<FooterLine> footers = FooterLine.fromMessage(normalized + "\n");
        if (!footers.isEmpty()) {
            boolean alreadyPresent = false;
            for (FooterLine footer : footers) {
                if (QUERY_ID_TRAILER_KEY.equalsIgnoreCase(footer.getKey())) {
                    if (!queryId.equals(footer.getValue())) {
                        throw new TrinoException(
                                INVALID_ARGUMENTS,
                                "Commit message must not contain a conflicting %s trailer".formatted(QUERY_ID_TRAILER_KEY));
                    }
                    alreadyPresent = true;
                }
            }
            if (alreadyPresent) {
                return normalized + "\n";
            }
            return normalized + "\n" + trailerLine + "\n";
        }
        return normalized + "\n\n" + trailerLine + "\n";
    }

    static String stripQueryIdTrailers(String message)
    {
        if (message == null || message.isEmpty()) {
            return "";
        }
        String normalized = message.replace("\r\n", "\n").replace('\r', '\n');
        List<FooterLine> footers = FooterLine.fromMessage(normalized.endsWith("\n") ? normalized : normalized + "\n");
        boolean hasQueryIdFooter = footers.stream()
                .anyMatch(footer -> QUERY_ID_TRAILER_KEY.equalsIgnoreCase(footer.getKey()));
        if (!hasQueryIdFooter) {
            return normalized.stripTrailing();
        }
        String[] lines = normalized.split("\n", -1);
        int end = lines.length;
        while (end > 0 && lines[end - 1].isEmpty()) {
            end--;
        }
        // walk backwards over the footer block only
        int footerStart = end;
        while (footerStart > 0 && !lines[footerStart - 1].isEmpty()) {
            footerStart--;
        }
        StringBuilder result = new StringBuilder();
        for (int i = 0; i < footerStart; i++) {
            if (i > 0) {
                result.append('\n');
            }
            result.append(lines[i]);
        }
        for (int i = footerStart; i < end; i++) {
            String line = lines[i];
            int colon = line.indexOf(':');
            if (colon > 0 && QUERY_ID_TRAILER_KEY.equalsIgnoreCase(line.substring(0, colon).strip())) {
                continue;
            }
            if (!result.isEmpty()) {
                result.append('\n');
            }
            result.append(line);
        }
        return result.toString().stripTrailing();
    }

    public static void validatePath(String path)
    {
        if (path == null || path.isEmpty()) {
            throw new TrinoException(GIT_INVALID_PATH, "Path must not be empty");
        }
        if (path.indexOf('\0') >= 0) {
            throw new TrinoException(GIT_INVALID_PATH, "Path must not contain NUL bytes");
        }
        if (path.indexOf('\\') >= 0) {
            throw new TrinoException(GIT_INVALID_PATH, "Path must not contain backslash separators: " + path);
        }
        if (path.getBytes(UTF_8).length > MAX_PATH_BYTES) {
            throw new TrinoException(GIT_INVALID_PATH, "Path exceeds maximum length of %d bytes".formatted(MAX_PATH_BYTES));
        }
        if (path.startsWith("/") || path.endsWith("/")) {
            throw new TrinoException(GIT_INVALID_PATH, "Path must not start or end with '/': " + path);
        }
        int start = 0;
        int length = path.length();
        while (start <= length) {
            int slash = path.indexOf('/', start);
            int end = slash < 0 ? length : slash;
            if (end == start) {
                throw new TrinoException(GIT_INVALID_PATH, "Path must not contain empty segments ('//'): " + path);
            }
            String component = path.substring(start, end);
            if (component.equals(".") || component.equals("..")) {
                throw new TrinoException(GIT_INVALID_PATH, "Path must not contain '.' or '..' segments: " + path);
            }
            if (isForbiddenGitComponent(component)) {
                throw new TrinoException(GIT_INVALID_PATH, "Path must not contain a '.git' component: " + path);
            }
            if (slash < 0) {
                break;
            }
            start = slash + 1;
        }
        try {
            new ObjectChecker()
                    .setSafeForWindows(true)
                    .setSafeForMacOS(true)
                    .checkPath(path);
        }
        catch (CorruptObjectException _) {
            throw new TrinoException(GIT_INVALID_PATH, "Path is not safe across Git filesystems: " + path);
        }
    }

    public static void validateBlobFileMode(FileMode fileMode)
    {
        if (fileMode == null
                || (fileMode != FileMode.REGULAR_FILE
                && fileMode != FileMode.EXECUTABLE_FILE
                && fileMode != FileMode.SYMLINK)) {
            throw new TrinoException(
                    INVALID_ARGUMENTS,
                    "Unsupported file mode for file content: %s (expected 100644, 100755, or 120000)".formatted(fileMode));
        }
    }

    public static void validateFullRefName(String fullRefName)
    {
        if (fullRefName == null || fullRefName.isBlank()) {
            throw new TrinoException(GIT_INVALID_REF, "Ref name must not be empty");
        }
        if (!fullRefName.startsWith(R_REFS)
                || fullRefName.startsWith(PENDING_REF_PREFIX)
                || fullRefName.equals("refs/trino-pending")
                || fullRefName.getBytes(UTF_8).length > MAX_REF_NAME_BYTES
                || containsControlOrEdgeWhitespace(fullRefName)
                || !Repository.isValidRefName(fullRefName)) {
            throw new TrinoException(GIT_INVALID_REF, "Invalid Git ref name: " + fullRefName);
        }
        int start = 0;
        int length = fullRefName.length();
        while (start <= length) {
            int slash = fullRefName.indexOf('/', start);
            int end = slash < 0 ? length : slash;
            String component = fullRefName.substring(start, end);
            if (component.endsWith(".lock")) {
                throw new TrinoException(GIT_INVALID_REF, "Invalid Git ref name (component ends with '.lock'): " + fullRefName);
            }
            if (slash < 0) {
                break;
            }
            start = slash + 1;
        }
        if (fullRefName.startsWith(R_HEADS)) {
            String shortName = fullRefName.substring(R_HEADS.length());
            if (shortName.isEmpty() || HEAD.equals(shortName) || shortName.startsWith("-")) {
                throw new TrinoException(GIT_INVALID_REF, "Invalid branch ref name: " + fullRefName);
            }
        }
    }

    public static String resolveBranchRef(String branch)
    {
        if (branch == null || branch.isBlank()) {
            throw new TrinoException(GIT_INVALID_REF, "Branch name must not be empty");
        }
        if (containsControlOrEdgeWhitespace(branch)) {
            throw new TrinoException(GIT_INVALID_REF, "Invalid branch name: " + branch);
        }
        String fullRef;
        if (branch.startsWith(R_HEADS)) {
            fullRef = branch;
        }
        else if (branch.startsWith(R_REFS)) {
            throw new TrinoException(GIT_INVALID_REF, "Branch name must not target non-branch ref namespace: " + branch);
        }
        else {
            fullRef = R_HEADS + branch;
        }
        validateFullRefName(fullRef);
        return fullRef;
    }

    public static String resolveTagRef(String tag)
    {
        if (tag == null || tag.isBlank()) {
            throw new TrinoException(GIT_INVALID_REF, "Tag name must not be empty");
        }
        if (containsControlOrEdgeWhitespace(tag)) {
            throw new TrinoException(GIT_INVALID_REF, "Invalid tag name: " + tag);
        }
        String fullRef;
        if (tag.startsWith(R_TAGS)) {
            fullRef = tag;
        }
        else if (tag.startsWith(R_REFS)) {
            throw new TrinoException(GIT_INVALID_REF, "Tag name must not target non-tag ref namespace: " + tag);
        }
        else {
            fullRef = R_TAGS + tag;
        }
        if (fullRef.length() == R_TAGS.length()) {
            throw new TrinoException(GIT_INVALID_REF, "Tag name must not be empty");
        }
        validateFullRefName(fullRef);
        return fullRef;
    }

    public static String resolveNotesRef(String noteRef)
    {
        if (noteRef == null || noteRef.isBlank()) {
            throw new TrinoException(GIT_INVALID_REF, "Notes ref name must not be empty");
        }
        if (containsControlOrEdgeWhitespace(noteRef)) {
            throw new TrinoException(GIT_INVALID_REF, "Invalid notes ref name: " + noteRef);
        }
        String fullRef;
        if (noteRef.startsWith(R_NOTES)) {
            fullRef = noteRef;
        }
        else if (noteRef.startsWith(R_REFS)) {
            throw new TrinoException(GIT_INVALID_REF, "Notes ref must not target non-notes ref namespace: " + noteRef);
        }
        else {
            fullRef = R_NOTES + noteRef;
        }
        if (fullRef.length() == R_NOTES.length()) {
            throw new TrinoException(GIT_INVALID_REF, "Notes ref name must not be empty");
        }
        validateFullRefName(fullRef);
        return fullRef;
    }

    public static FileMode parseFileMode(Optional<String> rawMode, Optional<String> rawFileMode)
    {
        requireNonNull(rawMode, "rawMode is null");
        requireNonNull(rawFileMode, "rawFileMode is null");
        FileMode fromMode = rawMode.map(GitWriteGuard::parseOctalFileMode).orElse(null);
        FileMode fromName = rawFileMode.map(GitWriteGuard::parseNamedFileMode).orElse(null);
        if (fromMode != null && fromName != null && fromMode != fromName) {
            throw new TrinoException(
                    INVALID_ARGUMENTS,
                    "Conflicting mode '%s' and file_mode '%s'".formatted(rawMode.orElseThrow(), rawFileMode.orElseThrow()));
        }
        if (fromMode != null) {
            return fromMode;
        }
        if (fromName != null) {
            return fromName;
        }
        return FileMode.REGULAR_FILE;
    }

    public static ObjectId parseObjectId(String value, String label)
    {
        requireNonNull(label, "label is null");
        if (value == null || !ObjectId.isId(value)) {
            throw new TrinoException(INVALID_ARGUMENTS, "Invalid %s: expected 40-character hexadecimal object id".formatted(label));
        }
        return ObjectId.fromString(value);
    }

    public static ObjectId parseNonZeroObjectId(String value, String label)
    {
        ObjectId parsed = parseObjectId(value, label);
        if (parsed.equals(ObjectId.zeroId())) {
            throw new TrinoException(INVALID_ARGUMENTS, "Invalid %s: object id must not be zero".formatted(label));
        }
        return parsed;
    }

    public static void validateIdentityValue(String label, String value)
    {
        validateIdentity(label, value);
    }

    public static String normalizeMessageText(String label, String message)
    {
        requireNonNull(label, "label is null");
        if (message == null) {
            throw new TrinoException(INVALID_ARGUMENTS, label + " must not be null");
        }
        if (message.indexOf('\0') >= 0) {
            throw new TrinoException(INVALID_ARGUMENTS, label + " must not contain NUL bytes");
        }
        String normalized = message.replace("\r\n", "\n").replace('\r', '\n');
        if (normalized.getBytes(UTF_8).length > MAX_COMMIT_MESSAGE_BYTES) {
            throw new TrinoException(
                    INVALID_ARGUMENTS,
                    "%s exceeds maximum length of %d bytes".formatted(label, MAX_COMMIT_MESSAGE_BYTES));
        }
        return normalized;
    }

    static boolean isPublishedRef(Ref ref)
    {
        return ref != null && isPublishedRefName(ref.getName());
    }

    static boolean isPublishedRefName(String refName)
    {
        return refName != null
                && !refName.startsWith(PENDING_REF_PREFIX)
                && !refName.equals("refs/trino-pending");
    }

    static boolean isCoveredByFetchRefspecs(RepositorySpec spec, String fullRefName, boolean isDelete, boolean isForce)
    {
        if (spec.mode() == RepositoryMode.LOCAL_DIRECT) {
            return true;
        }
        // JGit FetchProcess validates explicit source existence before deduplication, so deleting any explicit source breaks fetches
        if (isDelete) {
            for (String raw : spec.fetchRefspecs()) {
                RefSpec refSpec = new RefSpec(raw);
                if (!refSpec.isWildcard() && refSpec.matchSource(fullRefName)) {
                    return false;
                }
            }
        }
        // JGit FetchProcess deduplicates matching sources in declaration order; inspect the first matching refspec
        for (String raw : spec.fetchRefspecs()) {
            RefSpec refSpec = new RefSpec(raw);
            if (!refSpec.matchSource(fullRefName)) {
                continue;
            }
            RefSpec expanded = refSpec.expandFromSource(fullRefName);
            if (!fullRefName.equals(expanded.getDestination())) {
                return false;
            }
            return !isForce || refSpec.isForceUpdate();
        }
        return false;
    }

    static Optional<String> resolveSymbolicLeafName(Repository repository, String refName)
            throws IOException
    {
        Ref current = repository.exactRef(refName);
        if (current == null || !current.isSymbolic()) {
            return Optional.empty();
        }
        Set<String> visited = new HashSet<>();
        while (current != null && current.isSymbolic()) {
            if (!visited.add(current.getName())) {
                throw new TrinoException(GIT_CONFLICT, "Symbolic ref cycle detected starting at '%s'".formatted(refName));
            }
            Ref target = current.getTarget();
            String targetName = target.getName();
            Ref reloaded = repository.exactRef(targetName);
            if (reloaded == null) {
                return Optional.of(targetName);
            }
            current = reloaded;
        }
        return Optional.of(current.getName());
    }

    static boolean isValidIdentityValue(String value)
    {
        if (value == null || value.isBlank() || value.getBytes(UTF_8).length > MAX_IDENTITY_BYTES) {
            return false;
        }
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            if (c < 0x20 || c == 0x7F || c == '<' || c == '>') {
                return false;
            }
        }
        return true;
    }

    private static GitRepositoryManager.RepositoryCapabilities inspectCapabilitiesForWrite(Repository repository, RepositorySpec spec)
    {
        GitRepositoryManager.RepositoryCapabilities base = GitRepositoryManager.inspectRepository(repository, spec);
        if (base.shallow()) {
            return base;
        }
        try {
            boolean shallow = !repository.getObjectDatabase().getShallowCommits().isEmpty();
            return new GitRepositoryManager.RepositoryCapabilities(base.effectiveFilter(), shallow);
        }
        catch (IOException _) {
            throw new TrinoException(
                    GIT_OPEN_ERROR,
                    "Failed to verify shallow repository state for '%s'".formatted(spec.schemaName()));
        }
    }

    private static void checkNoCheckedOutWorktreeConflict(RepositorySpec spec, Repository repository, String targetFullRef)
    {
        if (!repository.isBare()) {
            try {
                Optional<String> headTarget = resolveSymbolicLeafName(repository, HEAD);
                if (headTarget.isPresent() && targetFullRef.equals(headTarget.orElseThrow())) {
                    throw new TrinoException(
                            GIT_CONFLICT,
                            "Cannot modify checked-out branch '%s' in non-bare local_direct repository '%s'".formatted(
                                    targetFullRef,
                                    spec.schemaName()));
                }
            }
            catch (IOException _) {
                throw new TrinoException(GIT_READ_ERROR, "Failed to read HEAD for repository '%s'".formatted(spec.schemaName()));
            }
        }
        if (repository.getCommonDirectory() == null) {
            return;
        }
        Path worktreesDir = repository.getCommonDirectory().toPath().resolve("worktrees");
        BasicFileAttributes worktreesAttrs;
        try {
            worktreesAttrs = Files.readAttributes(worktreesDir, BasicFileAttributes.class, NOFOLLOW_LINKS);
        }
        catch (NoSuchFileException _) {
            return;
        }
        catch (IOException _) {
            throw new TrinoException(
                    GIT_CONFLICT,
                    "Failed to inspect linked worktrees for local_direct repository '%s'".formatted(spec.schemaName()));
        }
        if (worktreesAttrs.isSymbolicLink() || !worktreesAttrs.isDirectory()) {
            throw new TrinoException(
                    GIT_CONFLICT,
                    "Cannot verify linked worktrees for local_direct repository '%s'".formatted(spec.schemaName()));
        }
        try (Stream<Path> entries = Files.list(worktreesDir)) {
            for (Path entry : entries.toList()) {
                BasicFileAttributes entryAttrs = Files.readAttributes(entry, BasicFileAttributes.class, NOFOLLOW_LINKS);
                if (entryAttrs.isSymbolicLink() || !entryAttrs.isDirectory()) {
                    throw new TrinoException(
                            GIT_CONFLICT,
                            "Cannot verify linked worktree '%s' for local_direct repository '%s'".formatted(
                                    entry.getFileName(),
                                    spec.schemaName()));
                }
                Path worktreeHead = entry.resolve(HEAD);
                BasicFileAttributes headAttrs = Files.readAttributes(worktreeHead, BasicFileAttributes.class, NOFOLLOW_LINKS);
                if (headAttrs.isSymbolicLink() || !headAttrs.isRegularFile()) {
                    throw new TrinoException(
                            GIT_CONFLICT,
                            "Cannot verify HEAD of linked worktree '%s' for local_direct repository '%s'".formatted(
                                    entry.getFileName(),
                                    spec.schemaName()));
                }
                String content = Files.readString(worktreeHead, UTF_8).strip();
                if (content.startsWith(SYMREF_PREFIX)) {
                    String symTarget = content.substring(SYMREF_PREFIX.length()).strip();
                    if (symTarget.isEmpty()) {
                        throw new TrinoException(
                                GIT_CONFLICT,
                                "Malformed HEAD in linked worktree '%s' of repository '%s'".formatted(
                                        entry.getFileName(),
                                        spec.schemaName()));
                    }
                    String leafTarget = resolveSymbolicLeafName(repository, symTarget).orElse(symTarget);
                    if (targetFullRef.equals(leafTarget)) {
                        throw new TrinoException(
                                GIT_CONFLICT,
                                "Cannot modify branch '%s' checked out in linked worktree '%s' of repository '%s'".formatted(
                                        targetFullRef,
                                        entry.getFileName(),
                                        spec.schemaName()));
                    }
                }
                else if (!ObjectId.isId(content)) {
                    throw new TrinoException(
                            GIT_CONFLICT,
                            "Malformed HEAD in linked worktree '%s' of repository '%s'".formatted(
                                    entry.getFileName(),
                                    spec.schemaName()));
                }
            }
        }
        catch (IOException | UncheckedIOException _) {
            throw new TrinoException(
                    GIT_CONFLICT,
                    "Failed to inspect linked worktrees for local_direct repository '%s'".formatted(spec.schemaName()));
        }
    }

    private String renderDefaultEmail(String user)
    {
        validateIdentity("user", user);
        return authorEmailTemplate.replace("${user}", user);
    }

    private static void validateIdentity(String label, String value)
    {
        if (!isValidIdentityValue(value)) {
            throw new TrinoException(
                    INVALID_ARGUMENTS,
                    "Invalid %s: must be non-blank, at most %d bytes, and must not contain angle brackets or control characters".formatted(
                            label,
                            MAX_IDENTITY_BYTES));
        }
    }

    private static boolean isForbiddenGitComponent(String component)
    {
        int end = component.length();
        while (end > 0) {
            char c = component.charAt(end - 1);
            if (c == '.' || c == ' ') {
                end--;
            }
            else {
                break;
            }
        }
        return component.substring(0, end).equalsIgnoreCase(".git");
    }

    private static boolean containsControlOrEdgeWhitespace(String value)
    {
        if (Character.isWhitespace(value.charAt(0)) || Character.isWhitespace(value.charAt(value.length() - 1))) {
            return true;
        }
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            if (c < 0x20 || c == 0x7F) {
                return true;
            }
        }
        return false;
    }

    private static FileMode parseOctalFileMode(String rawMode)
    {
        return switch (rawMode) {
            case "100644" -> FileMode.REGULAR_FILE;
            case "100755" -> FileMode.EXECUTABLE_FILE;
            case "120000" -> FileMode.SYMLINK;
            default -> throw new TrinoException(
                    INVALID_ARGUMENTS,
                    "Unsupported file mode '%s' (expected 100644, 100755, or 120000)".formatted(rawMode));
        };
    }

    private static FileMode parseNamedFileMode(String rawFileMode)
    {
        return switch (rawFileMode.toLowerCase(ENGLISH)) {
            case "file" -> FileMode.REGULAR_FILE;
            case "executable" -> FileMode.EXECUTABLE_FILE;
            case "symlink" -> FileMode.SYMLINK;
            default -> throw new TrinoException(
                    INVALID_ARGUMENTS,
                    "Unsupported file_mode '%s' (expected file, executable, or symlink)".formatted(rawFileMode));
        };
    }
}
