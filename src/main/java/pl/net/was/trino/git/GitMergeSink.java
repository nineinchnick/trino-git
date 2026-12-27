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

import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.spi.Page;
import io.trino.spi.TrinoException;
import io.trino.spi.block.Block;
import io.trino.spi.block.SqlRow;
import io.trino.spi.connector.ConnectorMergeSink;
import io.trino.spi.connector.MemoryContext;
import io.trino.spi.type.RowType;
import org.eclipse.jgit.lib.FileMode;
import org.eclipse.jgit.lib.ObjectId;
import pl.net.was.trino.git.GitPageSink.TimestampValue;
import pl.net.was.trino.git.GitWriteFragmentCodec.BranchAction;
import pl.net.was.trino.git.GitWriteFragmentCodec.BranchFragmentMutation;
import pl.net.was.trino.git.GitWriteFragmentCodec.FileAction;
import pl.net.was.trino.git.GitWriteFragmentCodec.FileFragmentMutation;
import pl.net.was.trino.git.GitWriteFragmentCodec.NoteAction;
import pl.net.was.trino.git.GitWriteFragmentCodec.NoteFragmentMutation;
import pl.net.was.trino.git.GitWriteFragmentCodec.TagAction;
import pl.net.was.trino.git.GitWriteFragmentCodec.TagFragmentMutation;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.CompletableFuture;

import static io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR;
import static io.trino.spi.StandardErrorCode.INVALID_ARGUMENTS;
import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.TinyintType.TINYINT;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.CompletableFuture.completedFuture;
import static pl.net.was.trino.git.GitPageSink.optionalStringRetainedBytes;
import static pl.net.was.trino.git.GitPageSink.stringRetainedBytes;

final class GitMergeSink
        implements ConnectorMergeSink
{
    private static final long ESTIMATED_ENTRY_OVERHEAD = 192L;

    private final GitClient.Table table;
    private final int dataColumnCount;
    private final Map<String, Integer> columnChannels;
    private final RowType rowIdType;
    private final Map<Integer, Set<String>> updateCaseColumns;
    private final long maxWritePayloadBytes;
    private final MemoryContext memoryContext;

    private final List<BranchFragmentMutation> branchMutations = new ArrayList<>();
    private final List<TagFragmentMutation> tagMutations = new ArrayList<>();
    private final List<NoteFragmentMutation> noteMutations = new ArrayList<>();
    private final List<FileFragmentMutation> fileMutations = new ArrayList<>();

    private long payloadBytes;
    private long retainedBytes;
    private long completedBytes;
    private int mutationCount;

    GitMergeSink(GitMergeTableHandle handle, MemoryContext memoryContext)
    {
        requireNonNull(handle, "handle is null");
        this.memoryContext = requireNonNull(memoryContext, "memoryContext is null");
        this.table = GitClient.Table.fromName(handle.getTableHandle().tableName());
        this.dataColumnCount = handle.dataColumns().size();
        this.rowIdType = (RowType) handle.mergeRowIdColumn().columnType();
        this.maxWritePayloadBytes = handle.maxWritePayloadBytes();

        Map<String, Integer> channels = new HashMap<>();
        for (int i = 0; i < dataColumnCount; i++) {
            channels.put(handle.dataColumns().get(i).columnName(), i);
        }
        this.columnChannels = Map.copyOf(channels);

        Map<Integer, Set<String>> caseColumns = new HashMap<>();
        handle.updateCaseColumnNames().forEach((caseNumber, names) -> caseColumns.put(caseNumber, Set.copyOf(names)));
        this.updateCaseColumns = Map.copyOf(caseColumns);
    }

    @Override
    public long getCompletedBytes()
    {
        return completedBytes;
    }

    @Override
    public void storeMergedRows(Page page)
    {
        requireNonNull(page, "page is null");
        int operationChannel = dataColumnCount;
        int caseNumberChannel = dataColumnCount + 1;
        int rowIdChannel = dataColumnCount + 2;

        Block operationBlock = page.getBlock(operationChannel);
        Block caseNumberBlock = page.getBlock(caseNumberChannel);
        Block rowIdBlock = page.getBlock(rowIdChannel);

        int positions = page.getPositionCount();
        for (int position = 0; position < positions; position++) {
            byte operation = TINYINT.getByte(operationBlock, position);
            int caseNumber = INTEGER.getInt(caseNumberBlock, position);
            switch (table) {
                case BRANCHES -> storeBranchRow(page, position, operation, rowIdBlock);
                case TAGS -> storeTagRow(page, position, operation, caseNumber, rowIdBlock);
                case NOTES -> storeNoteRow(page, position, operation, rowIdBlock);
                case FILES -> storeFileRow(page, position, operation, caseNumber, rowIdBlock);
                default -> throw new TrinoException(NOT_SUPPORTED, "Table '%s' does not support UPDATE, DELETE, or MERGE".formatted(table.getName()));
            }
        }
        memoryContext.setBytes(retainedBytes);
    }

    @Override
    public CompletableFuture<Collection<Slice>> finish()
    {
        if (mutationCount == 0) {
            clear();
            return completedFuture(List.of());
        }
        List<Slice> fragments = switch (table) {
            case BRANCHES -> GitWriteFragmentCodec.encodeBranches(branchMutations);
            case TAGS -> GitWriteFragmentCodec.encodeTags(tagMutations);
            case NOTES -> GitWriteFragmentCodec.encodeNotes(noteMutations);
            case FILES -> GitWriteFragmentCodec.encodeFiles(fileMutations);
            default -> throw new TrinoException(NOT_SUPPORTED, "Table '%s' does not support UPDATE, DELETE, or MERGE".formatted(table.getName()));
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

    private void storeBranchRow(Page page, int position, byte operation, Block rowIdBlock)
    {
        switch (operation) {
            case INSERT_OPERATION_NUMBER -> {
                BranchFragmentMutation mutation = GitPageSink.parseBranchInsertRow(page, position, columnChannels);
                recordMutation(0, branchRetainedBytes(mutation));
                branchMutations.add(mutation);
            }
            case DELETE_OPERATION_NUMBER -> {
                String[] rowId = readVarcharRowIdFields(rowIdBlock, position, 2);
                BranchFragmentMutation mutation = new BranchFragmentMutation(
                        BranchAction.DELETE,
                        rowId[0],
                        Optional.of(rowId[1]),
                        Optional.empty());
                recordMutation(0, branchRetainedBytes(mutation));
                branchMutations.add(mutation);
            }
            case UPDATE_OPERATION_NUMBER -> {
                String[] rowId = readVarcharRowIdFields(rowIdBlock, position, 2);
                String rawNewOid = GitPageSink.readOptionalVarchar(page, position, columnChannels, "object_id")
                        .orElseThrow(() -> new TrinoException(INVALID_ARGUMENTS, "Column 'object_id' must not be null when updating 'branches'"));
                ObjectId newOid = GitWriteGuard.parseNonZeroObjectId(rawNewOid, "object_id");
                BranchFragmentMutation mutation = new BranchFragmentMutation(
                        BranchAction.UPDATE,
                        rowId[0],
                        Optional.of(rowId[1]),
                        Optional.of(newOid.getName()));
                recordMutation(0, branchRetainedBytes(mutation));
                branchMutations.add(mutation);
            }
            default -> throw unexpectedOperation(operation);
        }
    }

    private void storeTagRow(Page page, int position, byte operation, int caseNumber, Block rowIdBlock)
    {
        switch (operation) {
            case INSERT_OPERATION_NUMBER -> {
                TagFragmentMutation mutation = GitPageSink.parseTagInsertRow(page, position, columnChannels);
                long payload = mutation.message().map(m -> (long) m.getBytes(UTF_8).length).orElse(0L);
                recordMutation(payload, tagRetainedBytes(mutation));
                tagMutations.add(mutation);
            }
            case DELETE_OPERATION_NUMBER -> {
                String[] rowId = readVarcharRowIdFields(rowIdBlock, position, 2);
                TagFragmentMutation mutation = new TagFragmentMutation(
                        TagAction.DELETE,
                        rowId[0],
                        Optional.of(rowId[1]),
                        Optional.empty(),
                        false,
                        Optional.empty(),
                        Optional.empty(),
                        Optional.empty(),
                        OptionalLong.empty(),
                        Optional.empty());
                recordMutation(0, tagRetainedBytes(mutation));
                tagMutations.add(mutation);
            }
            case UPDATE_OPERATION_NUMBER -> {
                String[] rowId = readVarcharRowIdFields(rowIdBlock, position, 2);
                Set<String> updatedCols = getUpdateColumns(caseNumber);
                Optional<String> explicitTargetOid = Optional.empty();
                if (updatedCols.contains("object_id")) {
                    String rawTarget = GitPageSink.readOptionalVarchar(page, position, columnChannels, "object_id")
                            .orElseThrow(() -> new TrinoException(INVALID_ARGUMENTS, "Column 'object_id' must not be null when updating 'tags'"));
                    ObjectId parsed = GitWriteGuard.parseNonZeroObjectId(rawTarget, "object_id");
                    // keep unchanged annotated-tag OID as omitted so GitWriter preserves the underlying target instead of nesting tags
                    if (!parsed.getName().equals(rowId[1])) {
                        explicitTargetOid = Optional.of(parsed.getName());
                    }
                }
                Optional<String> message = GitPageSink.readOptionalVarchar(page, position, columnChannels, "message")
                        .map(raw -> GitWriteGuard.normalizeMessageText("Tag message", raw));
                boolean messageExplicitlyCleared = updatedCols.contains("message") && message.isEmpty();

                Optional<String> taggerName = updatedCols.contains("tagger_name") || !messageExplicitlyCleared
                        ? GitPageSink.readOptionalVarchar(page, position, columnChannels, "tagger_name")
                        : Optional.empty();
                Optional<String> taggerEmail = updatedCols.contains("tagger_email") || !messageExplicitlyCleared
                        ? GitPageSink.readOptionalVarchar(page, position, columnChannels, "tagger_email")
                        : Optional.empty();
                TimestampValue tagTime = updatedCols.contains("tag_time") || !messageExplicitlyCleared
                        ? GitPageSink.readOptionalTimestamp(page, position, columnChannels, "tag_time")
                        : TimestampValue.EMPTY;

                if (message.isEmpty()) {
                    if ((updatedCols.contains("tagger_name") && taggerName.isPresent())
                            || (updatedCols.contains("tagger_email") && taggerEmail.isPresent())
                            || (updatedCols.contains("tag_time") && tagTime.epochMillis().isPresent())) {
                        throw new TrinoException(
                                INVALID_ARGUMENTS,
                                "Tagger metadata ('tagger_name', 'tagger_email', 'tag_time') requires a non-null 'message' for an annotated tag");
                    }
                    TagFragmentMutation mutation = new TagFragmentMutation(
                            TagAction.UPDATE,
                            rowId[0],
                            Optional.of(rowId[1]),
                            explicitTargetOid,
                            false,
                            Optional.empty(),
                            Optional.empty(),
                            Optional.empty(),
                            OptionalLong.empty(),
                            Optional.empty());
                    recordMutation(0, tagRetainedBytes(mutation));
                    tagMutations.add(mutation);
                    return;
                }

                taggerName.ifPresent(value -> GitWriteGuard.validateIdentityValue("tagger name", value));
                taggerEmail.ifPresent(value -> GitWriteGuard.validateIdentityValue("tagger email", value));
                TagFragmentMutation mutation = new TagFragmentMutation(
                        TagAction.UPDATE,
                        rowId[0],
                        Optional.of(rowId[1]),
                        explicitTargetOid,
                        true,
                        message,
                        taggerName,
                        taggerEmail,
                        tagTime.epochMillis(),
                        tagTime.zoneId());
                long payload = message.orElseThrow().getBytes(UTF_8).length;
                recordMutation(payload, tagRetainedBytes(mutation));
                tagMutations.add(mutation);
            }
            default -> throw unexpectedOperation(operation);
        }
    }

    private void storeNoteRow(Page page, int position, byte operation, Block rowIdBlock)
    {
        switch (operation) {
            case INSERT_OPERATION_NUMBER -> {
                NoteFragmentMutation mutation = GitPageSink.parseNoteInsertRow(page, position, columnChannels);
                long payload = mutation.contents().orElseThrow().getBytes(UTF_8).length;
                recordMutation(payload, noteRetainedBytes(mutation));
                noteMutations.add(mutation);
            }
            case DELETE_OPERATION_NUMBER -> {
                String[] rowId = readVarcharRowIdFields(rowIdBlock, position, 3);
                NoteFragmentMutation mutation = new NoteFragmentMutation(
                        NoteAction.DELETE,
                        rowId[0],
                        rowId[1],
                        Optional.of(rowId[2]),
                        Optional.empty());
                recordMutation(0, noteRetainedBytes(mutation));
                noteMutations.add(mutation);
            }
            case UPDATE_OPERATION_NUMBER -> {
                String[] rowId = readVarcharRowIdFields(rowIdBlock, position, 3);
                String contents = GitPageSink.readOptionalVarchar(page, position, columnChannels, "contents")
                        .orElseThrow(() -> new TrinoException(INVALID_ARGUMENTS, "Column 'contents' must not be null when updating 'notes'"));
                NoteFragmentMutation mutation = new NoteFragmentMutation(
                        NoteAction.UPDATE,
                        rowId[0],
                        rowId[1],
                        Optional.of(rowId[2]),
                        Optional.of(contents));
                recordMutation(contents.getBytes(UTF_8).length, noteRetainedBytes(mutation));
                noteMutations.add(mutation);
            }
            default -> throw unexpectedOperation(operation);
        }
    }

    private void storeFileRow(Page page, int position, byte operation, int caseNumber, Block rowIdBlock)
    {
        switch (operation) {
            case INSERT_OPERATION_NUMBER -> {
                FileFragmentMutation mutation = GitPageSink.parseFileInsertRow(page, position, columnChannels);
                long payload = mutation.bytes().orElseThrow().length();
                recordMutation(payload, fileRetainedBytes(mutation));
                fileMutations.add(mutation);
            }
            case DELETE_OPERATION_NUMBER -> {
                FileRowId rowId = readFileRowId(rowIdBlock, position);
                requireMutableFile(rowId);
                FileFragmentMutation mutation = new FileFragmentMutation(
                        FileAction.DELETE,
                        rowId.path(),
                        0,
                        Optional.empty(),
                        Optional.empty(),
                        Optional.of(rowId.path()));
                recordMutation(0, fileRetainedBytes(mutation));
                fileMutations.add(mutation);
            }
            case UPDATE_OPERATION_NUMBER -> {
                FileRowId rowId = readFileRowId(rowIdBlock, position);
                requireMutableFile(rowId);

                Set<String> updatedCols = getUpdateColumns(caseNumber);
                String newPath = rowId.path();
                if (updatedCols.contains("path")) {
                    newPath = GitPageSink.readOptionalVarchar(page, position, columnChannels, "path")
                            .orElseThrow(() -> new TrinoException(INVALID_ARGUMENTS, "Column 'path' must not be null when updating 'files'"));
                    GitWriteGuard.validatePath(newPath);
                }

                FileMode newMode;
                boolean updatedMode = updatedCols.contains("mode");
                boolean updatedFileMode = updatedCols.contains("file_mode");
                if (updatedMode || updatedFileMode) {
                    Optional<String> rawMode = updatedMode
                            ? GitPageSink.readOptionalVarchar(page, position, columnChannels, "mode")
                            : Optional.empty();
                    Optional<String> rawFileMode = updatedFileMode
                            ? GitPageSink.readOptionalVarchar(page, position, columnChannels, "file_mode")
                            : Optional.empty();
                    if (rawMode.isEmpty() && rawFileMode.isEmpty()) {
                        throw new TrinoException(INVALID_ARGUMENTS, "Updated 'mode' or 'file_mode' must not be null in 'files'");
                    }
                    newMode = GitWriteGuard.parseFileMode(rawMode, rawFileMode);
                }
                else {
                    newMode = GitWriteGuard.parseFileMode(Optional.of(rowId.mode()), Optional.empty());
                }

                boolean updatedText = updatedCols.contains("text");
                boolean updatedContents = updatedCols.contains("contents");
                if (updatedText || updatedContents) {
                    Optional<byte[]> contents = updatedContents
                            ? GitPageSink.readOptionalVarbinary(page, position, columnChannels, "contents")
                            : Optional.empty();
                    Optional<String> text = updatedText
                            ? GitPageSink.readOptionalVarchar(page, position, columnChannels, "text")
                            : Optional.empty();
                    if (updatedText && text.isEmpty()) {
                        throw new TrinoException(INVALID_ARGUMENTS, "Updated 'text' must not be null in 'files'");
                    }
                    if (updatedContents && contents.isEmpty()) {
                        throw new TrinoException(INVALID_ARGUMENTS, "Updated 'contents' must not be null in 'files'");
                    }
                    byte[] bytes = GitPageSink.resolveBinaryOrTextContent(contents, text, "files");
                    FileFragmentMutation mutation = new FileFragmentMutation(
                            FileAction.UPSERT,
                            newPath,
                            newMode.getBits(),
                            Optional.of(Slices.wrappedBuffer(bytes)),
                            Optional.empty(),
                            Optional.of(rowId.path()));
                    recordMutation(bytes.length, fileRetainedBytes(mutation));
                    fileMutations.add(mutation);
                }
                else {
                    ObjectId existingBlobId = GitWriteGuard.parseNonZeroObjectId(rowId.objectId(), "object_id");
                    FileFragmentMutation mutation = new FileFragmentMutation(
                            FileAction.COPY_BLOB,
                            newPath,
                            newMode.getBits(),
                            Optional.empty(),
                            Optional.of(existingBlobId.getName()),
                            Optional.of(rowId.path()));
                    recordMutation(0, fileRetainedBytes(mutation));
                    fileMutations.add(mutation);
                }
            }
            default -> throw unexpectedOperation(operation);
        }
    }

    private static void requireMutableFile(FileRowId rowId)
    {
        if (!rowId.rawPath().equals(Slices.utf8Slice(rowId.path()))) {
            throw new TrinoException(
                    NOT_SUPPORTED,
                    "Cannot modify file with non-UTF-8 raw path bytes via SQL 'files' table: " + rowId.path());
        }
        if ("160000".equals(rowId.mode())) {
            throw new TrinoException(NOT_SUPPORTED, "Cannot modify submodule entry via 'files' table: " + rowId.path());
        }
    }

    private FileRowId readFileRowId(Block rowIdBlock, int position)
    {
        if (rowIdBlock.isNull(position)) {
            throw new TrinoException(GENERIC_INTERNAL_ERROR, "Unexpected null merge row id");
        }
        SqlRow row = rowIdType.getObject(rowIdBlock, position);
        if (row.getFieldCount() != 4) {
            throw new TrinoException(GENERIC_INTERNAL_ERROR, "Expected 4 fields in file merge row id, got " + row.getFieldCount());
        }
        int rawIndex = row.getRawIndex();
        String path = readRequiredVarcharField(row, 0, rawIndex);
        String objectId = readRequiredVarcharField(row, 1, rawIndex);
        String mode = readRequiredVarcharField(row, 2, rawIndex);
        Block rawPathBlock = row.getRawFieldBlock(3);
        if (rawPathBlock.isNull(rawIndex)) {
            throw new TrinoException(GENERIC_INTERNAL_ERROR, "Unexpected null raw_path in file merge row id");
        }
        Slice rawPath = VARBINARY.getSlice(rawPathBlock, rawIndex);
        return new FileRowId(path, objectId, mode, rawPath);
    }

    private static String readRequiredVarcharField(SqlRow row, int fieldIndex, int rawIndex)
    {
        Block fieldBlock = row.getRawFieldBlock(fieldIndex);
        if (fieldBlock.isNull(rawIndex)) {
            throw new TrinoException(GENERIC_INTERNAL_ERROR, "Unexpected null field %d in merge row id".formatted(fieldIndex));
        }
        return VARCHAR.getSlice(fieldBlock, rawIndex).toStringUtf8();
    }

    private Set<String> getUpdateColumns(int caseNumber)
    {
        Set<String> columns = updateCaseColumns.get(caseNumber);
        if (columns == null) {
            throw new TrinoException(GENERIC_INTERNAL_ERROR, "Unknown merge update case number: " + caseNumber);
        }
        return columns;
    }

    private String[] readVarcharRowIdFields(Block rowIdBlock, int position, int expectedFieldCount)
    {
        if (rowIdBlock.isNull(position)) {
            throw new TrinoException(GENERIC_INTERNAL_ERROR, "Unexpected null merge row id");
        }
        SqlRow row = rowIdType.getObject(rowIdBlock, position);
        if (row.getFieldCount() != expectedFieldCount) {
            throw new TrinoException(
                    GENERIC_INTERNAL_ERROR,
                    "Expected %d fields in merge row id, got %d".formatted(expectedFieldCount, row.getFieldCount()));
        }
        int rawIndex = row.getRawIndex();
        String[] values = new String[expectedFieldCount];
        for (int i = 0; i < expectedFieldCount; i++) {
            values[i] = readRequiredVarcharField(row, i, rawIndex);
        }
        return values;
    }

    private static long branchRetainedBytes(BranchFragmentMutation mutation)
    {
        return stringRetainedBytes(mutation.fullRefName())
                + optionalStringRetainedBytes(mutation.expectedOldOid())
                + optionalStringRetainedBytes(mutation.newOid());
    }

    private static long tagRetainedBytes(TagFragmentMutation mutation)
    {
        return stringRetainedBytes(mutation.fullRefName())
                + optionalStringRetainedBytes(mutation.expectedOldOid())
                + optionalStringRetainedBytes(mutation.explicitTargetOid())
                + optionalStringRetainedBytes(mutation.message())
                + optionalStringRetainedBytes(mutation.taggerName())
                + optionalStringRetainedBytes(mutation.taggerEmail())
                + optionalStringRetainedBytes(mutation.tagZoneId());
    }

    private static long noteRetainedBytes(NoteFragmentMutation mutation)
    {
        return stringRetainedBytes(mutation.noteRef())
                + stringRetainedBytes(mutation.targetObjectId())
                + optionalStringRetainedBytes(mutation.expectedNoteObjectId())
                + optionalStringRetainedBytes(mutation.contents());
    }

    private static long fileRetainedBytes(FileFragmentMutation mutation)
    {
        return stringRetainedBytes(mutation.path())
                + optionalStringRetainedBytes(mutation.existingBlobId())
                + optionalStringRetainedBytes(mutation.sourcePath())
                + mutation.bytes().map(slice -> (long) slice.length()).orElse(0L);
    }

    private static TrinoException unexpectedOperation(byte operation)
    {
        return new TrinoException(GENERIC_INTERNAL_ERROR, "Unexpected merge operation number: " + operation);
    }

    private void recordMutation(long additionalPayloadBytes, long additionalRetainedBytes)
    {
        mutationCount++;
        if (mutationCount > GitWriter.MAX_CHANGES_PER_COMMIT) {
            throw new TrinoException(
                    INVALID_ARGUMENTS,
                    "Too many mutations in a single statement (%d exceeds maximum %d)".formatted(mutationCount, GitWriter.MAX_CHANGES_PER_COMMIT));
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
        payloadBytes = 0;
        retainedBytes = 0;
        mutationCount = 0;
        memoryContext.setBytes(0);
    }

    private record FileRowId(String path, String objectId, String mode, Slice rawPath) {}
}
