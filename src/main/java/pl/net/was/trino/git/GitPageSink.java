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
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.spi.Page;
import io.trino.spi.TrinoException;
import io.trino.spi.block.Block;
import io.trino.spi.connector.ConnectorPageSink;
import io.trino.spi.type.ArrayType;
import org.eclipse.jgit.lib.FileMode;
import org.eclipse.jgit.lib.ObjectId;
import pl.net.was.trino.git.GitWriteFragmentCodec.BranchAction;
import pl.net.was.trino.git.GitWriteFragmentCodec.BranchFragmentMutation;
import pl.net.was.trino.git.GitWriteFragmentCodec.CommitFragmentRecord;
import pl.net.was.trino.git.GitWriteFragmentCodec.FileAction;
import pl.net.was.trino.git.GitWriteFragmentCodec.FileFragmentMutation;
import pl.net.was.trino.git.GitWriteFragmentCodec.NoteAction;
import pl.net.was.trino.git.GitWriteFragmentCodec.NoteFragmentMutation;
import pl.net.was.trino.git.GitWriteFragmentCodec.TagAction;
import pl.net.was.trino.git.GitWriteFragmentCodec.TagFragmentMutation;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.CompletableFuture;

import static io.trino.spi.StandardErrorCode.INVALID_ARGUMENTS;
import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static io.trino.spi.type.DateTimeEncoding.unpackMillisUtc;
import static io.trino.spi.type.DateTimeEncoding.unpackZoneKey;
import static io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_SECONDS;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.CompletableFuture.completedFuture;

final class GitPageSink
        implements ConnectorPageSink
{
    static final String DEFAULT_NOTES_REF = "refs/notes/commits";
    private static final ArrayType VARCHAR_ARRAY_TYPE = new ArrayType(VARCHAR);
    private static final long ESTIMATED_ENTRY_OVERHEAD = 192L;

    private final GitClient.Table table;
    private final Map<String, Integer> columnChannels;
    private final long maxWritePayloadBytes;

    private final List<BranchFragmentMutation> branchMutations = new ArrayList<>();
    private final List<TagFragmentMutation> tagMutations = new ArrayList<>();
    private final List<NoteFragmentMutation> noteMutations = new ArrayList<>();
    private final List<FileFragmentMutation> fileMutations = new ArrayList<>();
    private final List<byte[]> objectBlobs = new ArrayList<>();
    private final List<CommitFragmentRecord> commitRecords = new ArrayList<>();

    private long payloadBytes;
    private long retainedBytes;
    private long completedBytes;
    private int rowCount;

    GitPageSink(GitInsertTableHandle handle)
    {
        requireNonNull(handle, "handle is null");
        this.table = GitClient.Table.fromName(handle.tableName());
        this.maxWritePayloadBytes = handle.maxWritePayloadBytes();
        Map<String, Integer> channels = new HashMap<>();
        List<GitColumnHandle> columns = handle.inputColumns();
        for (int i = 0; i < columns.size(); i++) {
            channels.put(columns.get(i).columnName(), i);
        }
        this.columnChannels = Map.copyOf(channels);
    }

    @Override
    public long getCompletedBytes()
    {
        return completedBytes;
    }

    @Override
    public long getMemoryUsage()
    {
        return retainedBytes;
    }

    @Override
    public CompletableFuture<?> appendPage(Page page)
    {
        requireNonNull(page, "page is null");
        int positions = page.getPositionCount();
        for (int position = 0; position < positions; position++) {
            switch (table) {
                case BRANCHES -> appendBranchRow(page, position);
                case TAGS -> appendTagRow(page, position);
                case NOTES -> appendNoteRow(page, position);
                case FILES -> appendFileRow(page, position);
                case OBJECTS -> appendObjectRow(page, position);
                case COMMITS -> appendCommitRow(page, position);
                default -> throw new TrinoException(NOT_SUPPORTED, "Table '%s' does not support INSERT".formatted(table.getName()));
            }
        }
        return NOT_BLOCKED;
    }

    @Override
    public CompletableFuture<Collection<Slice>> finish()
    {
        if (rowCount == 0) {
            clear();
            return completedFuture(List.of());
        }
        List<Slice> fragments = switch (table) {
            case BRANCHES -> GitWriteFragmentCodec.encodeBranches(branchMutations);
            case TAGS -> GitWriteFragmentCodec.encodeTags(tagMutations);
            case NOTES -> GitWriteFragmentCodec.encodeNotes(noteMutations);
            case FILES -> GitWriteFragmentCodec.encodeFiles(fileMutations);
            case OBJECTS -> GitWriteFragmentCodec.encodeObjects(objectBlobs);
            case COMMITS -> GitWriteFragmentCodec.encodeCommits(commitRecords);
            default -> throw new TrinoException(NOT_SUPPORTED, "Table '%s' does not support INSERT".formatted(table.getName()));
        };
        long bytes = 0;
        for (Slice fragment : fragments) {
            bytes += fragment.length();
        }
        completedBytes = bytes;
        clear();
        return completedFuture(fragments);
    }

    @Override
    public void abort()
    {
        clear();
    }

    static BranchFragmentMutation parseBranchInsertRow(Page page, int position, Map<String, Integer> channels)
    {
        rejectNonNullColumns(page, position, channels, "branches", List.of("is_merged", "is_head", "ahead_of_head", "behind_head"));
        Optional<String> name = readOptionalVarchar(page, position, channels, "name");
        Optional<String> shortName = readOptionalVarchar(page, position, channels, "short_name");
        String fullRefName;
        if (name.isPresent() && shortName.isPresent()) {
            String fromName = GitWriteGuard.resolveBranchRef(name.orElseThrow());
            String fromShort = GitWriteGuard.resolveBranchRef(shortName.orElseThrow());
            if (!fromName.equals(fromShort)) {
                throw new TrinoException(
                        INVALID_ARGUMENTS,
                        "Conflicting branch name '%s' and short_name '%s'".formatted(name.orElseThrow(), shortName.orElseThrow()));
            }
            fullRefName = fromName;
        }
        else if (name.isPresent()) {
            fullRefName = GitWriteGuard.resolveBranchRef(name.orElseThrow());
        }
        else if (shortName.isPresent()) {
            fullRefName = GitWriteGuard.resolveBranchRef(shortName.orElseThrow());
        }
        else {
            throw new TrinoException(INVALID_ARGUMENTS, "Branch 'name' (or 'short_name') must not be null when inserting into 'branches'");
        }
        String rawObjectId = readOptionalVarchar(page, position, channels, "object_id")
                .orElseThrow(() -> new TrinoException(INVALID_ARGUMENTS, "Column 'object_id' must not be null when inserting into 'branches'"));
        ObjectId objectId = GitWriteGuard.parseNonZeroObjectId(rawObjectId, "object_id");
        return new BranchFragmentMutation(
                BranchAction.INSERT,
                fullRefName,
                Optional.of(ObjectId.zeroId().getName()),
                Optional.of(objectId.getName()));
    }

    static TagFragmentMutation parseTagInsertRow(Page page, int position, Map<String, Integer> channels)
    {
        rejectNonNullColumns(page, position, channels, "tags", List.of("commit_id", "is_annotated", "target_type", "is_signed", "signature"));
        String rawName = readOptionalVarchar(page, position, channels, "name")
                .orElseThrow(() -> new TrinoException(INVALID_ARGUMENTS, "Column 'name' must not be null when inserting into 'tags'"));
        String fullRefName = GitWriteGuard.resolveTagRef(rawName);
        String rawObjectId = readOptionalVarchar(page, position, channels, "object_id")
                .orElseThrow(() -> new TrinoException(INVALID_ARGUMENTS, "Column 'object_id' must not be null when inserting into 'tags'"));
        ObjectId targetOid = GitWriteGuard.parseNonZeroObjectId(rawObjectId, "object_id");

        Optional<String> message = readOptionalVarchar(page, position, channels, "message")
                .map(raw -> GitWriteGuard.normalizeMessageText("Tag message", raw));
        Optional<String> taggerName = readOptionalVarchar(page, position, channels, "tagger_name");
        Optional<String> taggerEmail = readOptionalVarchar(page, position, channels, "tagger_email");
        TimestampValue tagTime = readOptionalTimestamp(page, position, channels, "tag_time");

        if (message.isEmpty()) {
            if (taggerName.isPresent() || taggerEmail.isPresent() || tagTime.epochMillis().isPresent()) {
                throw new TrinoException(
                        INVALID_ARGUMENTS,
                        "Tagger metadata ('tagger_name', 'tagger_email', 'tag_time') requires a non-null 'message' for an annotated tag");
            }
            return new TagFragmentMutation(
                    TagAction.CREATE,
                    fullRefName,
                    Optional.of(ObjectId.zeroId().getName()),
                    Optional.of(targetOid.getName()),
                    false,
                    Optional.empty(),
                    Optional.empty(),
                    Optional.empty(),
                    OptionalLong.empty(),
                    Optional.empty());
        }
        taggerName.ifPresent(value -> GitWriteGuard.validateIdentityValue("tagger name", value));
        taggerEmail.ifPresent(value -> GitWriteGuard.validateIdentityValue("tagger email", value));

        return new TagFragmentMutation(
                TagAction.CREATE,
                fullRefName,
                Optional.of(ObjectId.zeroId().getName()),
                Optional.of(targetOid.getName()),
                true,
                message,
                taggerName,
                taggerEmail,
                tagTime.epochMillis(),
                tagTime.zoneId());
    }

    static NoteFragmentMutation parseNoteInsertRow(Page page, int position, Map<String, Integer> channels)
    {
        rejectNonNullColumns(page, position, channels, "notes", List.of("note_object_id"));
        String noteRef = readOptionalVarchar(page, position, channels, "note_ref")
                .map(GitWriteGuard::resolveNotesRef)
                .orElse(DEFAULT_NOTES_REF);
        String rawTargetId = readOptionalVarchar(page, position, channels, "target_object_id")
                .orElseThrow(() -> new TrinoException(INVALID_ARGUMENTS, "Column 'target_object_id' must not be null when inserting into 'notes'"));
        ObjectId targetId = GitWriteGuard.parseNonZeroObjectId(rawTargetId, "target_object_id");
        String contents = readOptionalVarchar(page, position, channels, "contents")
                .orElseThrow(() -> new TrinoException(INVALID_ARGUMENTS, "Column 'contents' must not be null when inserting into 'notes'"));
        return new NoteFragmentMutation(
                NoteAction.INSERT,
                noteRef,
                targetId.getName(),
                Optional.empty(),
                Optional.of(contents));
    }

    static FileFragmentMutation parseFileInsertRow(Page page, int position, Map<String, Integer> channels)
    {
        rejectNonNullColumns(
                page,
                position,
                channels,
                "files",
                List.of("file_name", "directory", "object_id", "size", "is_binary", "attributes", "depth"));
        String path = readOptionalVarchar(page, position, channels, "path")
                .orElseThrow(() -> new TrinoException(INVALID_ARGUMENTS, "Column 'path' must not be null when inserting into 'files'"));
        GitWriteGuard.validatePath(path);
        FileMode mode = GitWriteGuard.parseFileMode(
                readOptionalVarchar(page, position, channels, "mode"),
                readOptionalVarchar(page, position, channels, "file_mode"));
        byte[] content = resolveBinaryOrTextContent(
                readOptionalVarbinary(page, position, channels, "contents"),
                readOptionalVarchar(page, position, channels, "text"),
                "files");
        return new FileFragmentMutation(FileAction.CREATE, path, mode.getBits(), Optional.of(Slices.wrappedBuffer(content)), Optional.empty(), Optional.empty());
    }

    static byte[] resolveBinaryOrTextContent(Optional<byte[]> contents, Optional<String> text, String tableName)
    {
        if (contents.isPresent() && text.isPresent()) {
            byte[] textBytes = text.orElseThrow().getBytes(UTF_8);
            if (!Arrays.equals(contents.orElseThrow(), textBytes)) {
                throw new TrinoException(
                        INVALID_ARGUMENTS,
                        "Both 'contents' and 'text' were provided with different bytes when writing to '%s'".formatted(tableName));
            }
            return contents.orElseThrow();
        }
        if (contents.isPresent()) {
            return contents.orElseThrow();
        }
        if (text.isPresent()) {
            return text.orElseThrow().getBytes(UTF_8);
        }
        throw new TrinoException(
                INVALID_ARGUMENTS,
                "Either 'contents' or 'text' must be non-null when writing to '%s'".formatted(tableName));
    }

    static Optional<String> readOptionalVarchar(Page page, int position, Map<String, Integer> channels, String columnName)
    {
        Integer channel = channels.get(columnName);
        if (channel == null) {
            return Optional.empty();
        }
        Block block = page.getBlock(channel);
        if (block.isNull(position)) {
            return Optional.empty();
        }
        return Optional.of(VARCHAR.getSlice(block, position).toStringUtf8());
    }

    static Optional<byte[]> readOptionalVarbinary(Page page, int position, Map<String, Integer> channels, String columnName)
    {
        Integer channel = channels.get(columnName);
        if (channel == null) {
            return Optional.empty();
        }
        Block block = page.getBlock(channel);
        if (block.isNull(position)) {
            return Optional.empty();
        }
        return Optional.of(VARBINARY.getSlice(block, position).getBytes());
    }

    static TimestampValue readOptionalTimestamp(Page page, int position, Map<String, Integer> channels, String columnName)
    {
        Integer channel = channels.get(columnName);
        if (channel == null) {
            return TimestampValue.EMPTY;
        }
        Block block = page.getBlock(channel);
        if (block.isNull(position)) {
            return TimestampValue.EMPTY;
        }
        long packed = TIMESTAMP_TZ_SECONDS.getLong(block, position);
        return new TimestampValue(
                OptionalLong.of(unpackMillisUtc(packed)),
                Optional.of(unpackZoneKey(packed).getId()));
    }

    static void rejectNonNullColumns(Page page, int position, Map<String, Integer> channels, String tableName, List<String> readOnlyColumns)
    {
        for (String columnName : readOnlyColumns) {
            Integer channel = channels.get(columnName);
            if (channel != null && !page.getBlock(channel).isNull(position)) {
                throw new TrinoException(
                        INVALID_ARGUMENTS,
                        "Column '%s' in table '%s' is read-only and must be omitted or NULL on INSERT".formatted(columnName, tableName));
            }
        }
    }

    static long stringRetainedBytes(String value)
    {
        return value == null ? 0L : 48L + (long) value.length() * 2L;
    }

    static long optionalStringRetainedBytes(Optional<String> value)
    {
        return value.map(GitPageSink::stringRetainedBytes).orElse(0L);
    }

    private void appendBranchRow(Page page, int position)
    {
        BranchFragmentMutation mutation = parseBranchInsertRow(page, position, columnChannels);
        long metadataBytes = stringRetainedBytes(mutation.fullRefName())
                + optionalStringRetainedBytes(mutation.expectedOldOid())
                + optionalStringRetainedBytes(mutation.newOid());
        recordRow(0, metadataBytes);
        branchMutations.add(mutation);
    }

    private void appendTagRow(Page page, int position)
    {
        TagFragmentMutation mutation = parseTagInsertRow(page, position, columnChannels);
        long payload = mutation.message().map(m -> (long) m.getBytes(UTF_8).length).orElse(0L);
        long metadataBytes = stringRetainedBytes(mutation.fullRefName())
                + optionalStringRetainedBytes(mutation.expectedOldOid())
                + optionalStringRetainedBytes(mutation.explicitTargetOid())
                + optionalStringRetainedBytes(mutation.message())
                + optionalStringRetainedBytes(mutation.taggerName())
                + optionalStringRetainedBytes(mutation.taggerEmail())
                + optionalStringRetainedBytes(mutation.tagZoneId());
        recordRow(payload, metadataBytes);
        tagMutations.add(mutation);
    }

    private void appendNoteRow(Page page, int position)
    {
        NoteFragmentMutation mutation = parseNoteInsertRow(page, position, columnChannels);
        String contents = mutation.contents().orElseThrow();
        long payload = contents.getBytes(UTF_8).length;
        long metadataBytes = stringRetainedBytes(mutation.noteRef())
                + stringRetainedBytes(mutation.targetObjectId())
                + stringRetainedBytes(contents);
        recordRow(payload, metadataBytes);
        noteMutations.add(mutation);
    }

    private void appendFileRow(Page page, int position)
    {
        FileFragmentMutation mutation = parseFileInsertRow(page, position, columnChannels);
        long payload = mutation.bytes().orElseThrow().length();
        long metadataBytes = stringRetainedBytes(mutation.path()) + payload;
        recordRow(payload, metadataBytes);
        fileMutations.add(mutation);
    }

    private void appendObjectRow(Page page, int position)
    {
        rejectNonNullColumns(page, position, columnChannels, "objects", List.of("object_id", "size", "is_binary", "line_count"));
        byte[] content = resolveBinaryOrTextContent(
                readOptionalVarbinary(page, position, columnChannels, "contents"),
                readOptionalVarchar(page, position, columnChannels, "text"),
                "objects");
        recordRow(content.length, content.length);
        objectBlobs.add(content);
    }

    private void appendCommitRow(Page page, int position)
    {
        rejectNonNullColumns(
                page,
                position,
                columnChannels,
                "commits",
                List.of(
                        "object_id",
                        "subject",
                        "parent_count",
                        "is_merge",
                        "encoding",
                        "trailers",
                        "is_signed",
                        "signature_type",
                        "signature",
                        "author_tz_offset_minutes",
                        "committer_tz_offset_minutes"));
        String rawTreeId = readOptionalVarchar(page, position, columnChannels, "tree_id")
                .orElseThrow(() -> new TrinoException(INVALID_ARGUMENTS, "Column 'tree_id' must not be null when inserting into 'commits'"));
        ObjectId treeId = GitWriteGuard.parseNonZeroObjectId(rawTreeId, "tree_id");
        String rawMessage = readOptionalVarchar(page, position, columnChannels, "message")
                .orElseThrow(() -> new TrinoException(INVALID_ARGUMENTS, "Column 'message' must not be null when inserting into 'commits'"));
        if (rawMessage.isBlank()) {
            throw new TrinoException(INVALID_ARGUMENTS, "Column 'message' must not be blank when inserting into 'commits'");
        }
        String message = GitWriteGuard.normalizeMessageText("Commit message", rawMessage);
        List<String> parents = readParents(page, position);

        Optional<String> authorName = readOptionalVarchar(page, position, columnChannels, "author_name");
        Optional<String> authorEmail = readOptionalVarchar(page, position, columnChannels, "author_email");
        TimestampValue authorTime = readOptionalTimestamp(page, position, columnChannels, "author_time");
        Optional<String> committerName = readOptionalVarchar(page, position, columnChannels, "committer_name");
        Optional<String> committerEmail = readOptionalVarchar(page, position, columnChannels, "committer_email");
        TimestampValue commitTime = readOptionalTimestamp(page, position, columnChannels, "commit_time");

        authorName.ifPresent(value -> GitWriteGuard.validateIdentityValue("author name", value));
        authorEmail.ifPresent(value -> GitWriteGuard.validateIdentityValue("author email", value));
        committerName.ifPresent(value -> GitWriteGuard.validateIdentityValue("committer name", value));
        committerEmail.ifPresent(value -> GitWriteGuard.validateIdentityValue("committer email", value));

        long metadataBytes = stringRetainedBytes(treeId.getName())
                + stringRetainedBytes(message)
                + optionalStringRetainedBytes(authorName)
                + optionalStringRetainedBytes(authorEmail)
                + optionalStringRetainedBytes(authorTime.zoneId())
                + optionalStringRetainedBytes(committerName)
                + optionalStringRetainedBytes(committerEmail)
                + optionalStringRetainedBytes(commitTime.zoneId())
                + (long) parents.size() * 128L;
        recordRow(message.getBytes(UTF_8).length, metadataBytes);
        commitRecords.add(new CommitFragmentRecord(
                treeId.getName(),
                parents,
                message,
                authorName,
                authorEmail,
                authorTime.epochMillis(),
                authorTime.zoneId(),
                committerName,
                committerEmail,
                commitTime.epochMillis(),
                commitTime.zoneId()));
    }

    private List<String> readParents(Page page, int position)
    {
        Integer channel = columnChannels.get("parents");
        if (channel == null) {
            return List.of();
        }
        Block block = page.getBlock(channel);
        if (block.isNull(position)) {
            return List.of();
        }
        Block elements = VARCHAR_ARRAY_TYPE.getObject(block, position);
        int count = elements.getPositionCount();
        if (count > GitWriter.MAX_ADDITIONAL_PARENTS + 1) {
            throw new TrinoException(
                    INVALID_ARGUMENTS,
                    "Too many parent commits (%d exceeds maximum %d)".formatted(count, GitWriter.MAX_ADDITIONAL_PARENTS + 1));
        }
        ImmutableList.Builder<String> parents = ImmutableList.builderWithExpectedSize(count);
        Set<String> seen = new LinkedHashSet<>(count);
        for (int i = 0; i < count; i++) {
            if (elements.isNull(i)) {
                throw new TrinoException(INVALID_ARGUMENTS, "Parent commit id array must not contain NULL elements");
            }
            ObjectId parentId = GitWriteGuard.parseNonZeroObjectId(VARCHAR.getSlice(elements, i).toStringUtf8(), "parent commit id");
            if (!seen.add(parentId.getName())) {
                throw new TrinoException(INVALID_ARGUMENTS, "Duplicate parent commit id: " + parentId.getName());
            }
            parents.add(parentId.getName());
        }
        return parents.build();
    }

    private void recordRow(long additionalPayloadBytes, long additionalRetainedBytes)
    {
        rowCount++;
        if (rowCount > GitWriter.MAX_CHANGES_PER_COMMIT) {
            throw new TrinoException(
                    INVALID_ARGUMENTS,
                    "Too many rows in a single write statement (%d exceeds maximum %d)".formatted(rowCount, GitWriter.MAX_CHANGES_PER_COMMIT));
        }
        long nextPayload;
        try {
            nextPayload = Math.addExact(payloadBytes, additionalPayloadBytes);
        }
        catch (ArithmeticException _) {
            throw new TrinoException(INVALID_ARGUMENTS, "Write payload size exceeds git.max-write-payload-bytes");
        }
        if (nextPayload > maxWritePayloadBytes) {
            throw new TrinoException(
                    INVALID_ARGUMENTS,
                    "Write payload size (%d bytes) exceeds git.max-write-payload-bytes (%d bytes)".formatted(
                            nextPayload,
                            maxWritePayloadBytes));
        }
        payloadBytes = nextPayload;
        retainedBytes += additionalRetainedBytes + ESTIMATED_ENTRY_OVERHEAD;
    }

    private void clear()
    {
        branchMutations.clear();
        tagMutations.clear();
        noteMutations.clear();
        fileMutations.clear();
        objectBlobs.clear();
        commitRecords.clear();
        payloadBytes = 0;
        retainedBytes = 0;
        rowCount = 0;
    }

    record TimestampValue(OptionalLong epochMillis, Optional<String> zoneId)
    {
        static final TimestampValue EMPTY = new TimestampValue(OptionalLong.empty(), Optional.empty());
    }
}
