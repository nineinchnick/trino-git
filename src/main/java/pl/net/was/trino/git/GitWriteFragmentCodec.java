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
import io.trino.spi.TrinoException;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.UUID;
import java.util.zip.GZIPInputStream;
import java.util.zip.GZIPOutputStream;

import static io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR;
import static io.trino.spi.StandardErrorCode.INVALID_ARGUMENTS;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.Objects.requireNonNull;

final class GitWriteFragmentCodec
{
    static final int MAX_FRAGMENT_SLICE_BYTES = 4 * 1024 * 1024;

    private static final int MAGIC = 0x47495457; // "GITW"
    private static final byte VERSION = 1;

    private static final byte KIND_BRANCHES = 1;
    private static final byte KIND_TAGS = 2;
    private static final byte KIND_NOTES = 3;
    private static final byte KIND_FILES = 4;
    private static final byte KIND_OBJECTS = 5;
    private static final byte KIND_COMMITS = 6;
    private static final byte KIND_CHUNK = 7;

    private static final int CHUNK_HEADER_MAGIC_BYTES = 6; // int magic + byte version + byte kind
    private static final int CHUNK_HEADER_TOTAL_BYTES = 34; // magic(4) + version(1) + kind(1) + uuid(16) + index(4) + total(4) + length(4)
    private static final int MAX_CHUNKS_PER_GROUP = 512;
    private static final long MAX_METADATA_OVERHEAD_PER_ENTRY = 16_384L;
    private static final long BASE_DECOMPRESSED_OVERHEAD = 65_536L;

    private GitWriteFragmentCodec() {}

    static List<Slice> encodeBranches(List<BranchFragmentMutation> mutations)
    {
        return encodeChunked(KIND_BRANCHES, MAX_FRAGMENT_SLICE_BYTES, out -> {
            out.writeInt(mutations.size());
            for (BranchFragmentMutation mutation : mutations) {
                out.writeByte(mutation.action().code());
                writeString(out, mutation.fullRefName());
                writeOptionalString(out, mutation.expectedOldOid());
                writeOptionalString(out, mutation.newOid());
            }
        });
    }

    static List<BranchFragmentMutation> decodeBranches(Collection<Slice> fragments, long maxPayloadBytes, int maxMutations)
    {
        List<BranchFragmentMutation> result = new ArrayList<>();
        BudgetTracker tracker = new BudgetTracker(maxPayloadBytes, maxMutations);
        for (byte[] stream : reassembleStreams(fragments, tracker.decompressedCap())) {
            decode(stream, KIND_BRANCHES, tracker.decompressedCap(), in -> {
                int count = readEntryCount(in, tracker);
                for (int i = 0; i < count; i++) {
                    BranchAction action = BranchAction.fromCode(in.readUnsignedByte());
                    String fullRefName = readString(in, GitWriteGuard.MAX_REF_NAME_BYTES);
                    Optional<String> expectedOldOid = readOptionalString(in, 64);
                    Optional<String> newOid = readOptionalString(in, 64);
                    result.add(new BranchFragmentMutation(action, fullRefName, expectedOldOid, newOid));
                }
            });
        }
        return ImmutableList.copyOf(result);
    }

    static List<Slice> encodeTags(List<TagFragmentMutation> mutations)
    {
        return encodeChunked(KIND_TAGS, MAX_FRAGMENT_SLICE_BYTES, out -> {
            out.writeInt(mutations.size());
            for (TagFragmentMutation mutation : mutations) {
                out.writeByte(mutation.action().code());
                writeString(out, mutation.fullRefName());
                writeOptionalString(out, mutation.expectedOldOid());
                writeOptionalString(out, mutation.explicitTargetOid());
                out.writeBoolean(mutation.annotated());
                writeOptionalString(out, mutation.message());
                writeOptionalString(out, mutation.taggerName());
                writeOptionalString(out, mutation.taggerEmail());
                writeOptionalLong(out, mutation.tagTimeMillis());
                writeOptionalString(out, mutation.tagZoneId());
            }
        });
    }

    static List<TagFragmentMutation> decodeTags(Collection<Slice> fragments, long maxPayloadBytes, int maxMutations)
    {
        List<TagFragmentMutation> result = new ArrayList<>();
        BudgetTracker tracker = new BudgetTracker(maxPayloadBytes, maxMutations);
        for (byte[] stream : reassembleStreams(fragments, tracker.decompressedCap())) {
            decode(stream, KIND_TAGS, tracker.decompressedCap(), in -> {
                int count = readEntryCount(in, tracker);
                for (int i = 0; i < count; i++) {
                    TagAction action = TagAction.fromCode(in.readUnsignedByte());
                    String fullRefName = readString(in, GitWriteGuard.MAX_REF_NAME_BYTES);
                    Optional<String> expectedOldOid = readOptionalString(in, 64);
                    Optional<String> explicitTargetOid = readOptionalString(in, 64);
                    boolean annotated = in.readBoolean();
                    Optional<String> message = readOptionalBudgetedString(in, tracker, GitWriteGuard.MAX_COMMIT_MESSAGE_BYTES);
                    Optional<String> taggerName = readOptionalString(in, GitWriteGuard.MAX_IDENTITY_BYTES);
                    Optional<String> taggerEmail = readOptionalString(in, GitWriteGuard.MAX_IDENTITY_BYTES);
                    OptionalLong tagTimeMillis = readOptionalLong(in);
                    Optional<String> tagZoneId = readOptionalString(in, GitWriteGuard.MAX_ZONE_ID_BYTES);
                    result.add(new TagFragmentMutation(
                            action,
                            fullRefName,
                            expectedOldOid,
                            explicitTargetOid,
                            annotated,
                            message,
                            taggerName,
                            taggerEmail,
                            tagTimeMillis,
                            tagZoneId));
                }
            });
        }
        return ImmutableList.copyOf(result);
    }

    static List<Slice> encodeNotes(List<NoteFragmentMutation> mutations)
    {
        return encodeChunked(KIND_NOTES, MAX_FRAGMENT_SLICE_BYTES, out -> {
            out.writeInt(mutations.size());
            for (NoteFragmentMutation mutation : mutations) {
                out.writeByte(mutation.action().code());
                writeString(out, mutation.noteRef());
                writeString(out, mutation.targetObjectId());
                writeOptionalString(out, mutation.expectedNoteObjectId());
                writeOptionalString(out, mutation.contents());
            }
        });
    }

    static List<NoteFragmentMutation> decodeNotes(Collection<Slice> fragments, long maxPayloadBytes, int maxMutations)
    {
        List<NoteFragmentMutation> result = new ArrayList<>();
        BudgetTracker tracker = new BudgetTracker(maxPayloadBytes, maxMutations);
        for (byte[] stream : reassembleStreams(fragments, tracker.decompressedCap())) {
            decode(stream, KIND_NOTES, tracker.decompressedCap(), in -> {
                int count = readEntryCount(in, tracker);
                for (int i = 0; i < count; i++) {
                    NoteAction action = NoteAction.fromCode(in.readUnsignedByte());
                    String noteRef = readString(in, GitWriteGuard.MAX_REF_NAME_BYTES);
                    String targetObjectId = readString(in, 64);
                    Optional<String> expectedNoteObjectId = readOptionalString(in, 64);
                    Optional<String> contents = readOptionalBudgetedString(in, tracker, (int) Math.min(Integer.MAX_VALUE, maxPayloadBytes));
                    result.add(new NoteFragmentMutation(action, noteRef, targetObjectId, expectedNoteObjectId, contents));
                }
            });
        }
        return ImmutableList.copyOf(result);
    }

    static List<Slice> encodeFiles(List<FileFragmentMutation> mutations)
    {
        return encodeChunked(KIND_FILES, MAX_FRAGMENT_SLICE_BYTES, out -> {
            out.writeInt(mutations.size());
            for (FileFragmentMutation mutation : mutations) {
                out.writeByte(mutation.action().code());
                writeString(out, mutation.path());
                out.writeInt(mutation.fileModeBits());
                writeOptionalBytes(out, mutation.bytes().map(Slice::getBytes).orElse(null));
                writeOptionalString(out, mutation.existingBlobId());
                writeOptionalString(out, mutation.sourcePath());
            }
        });
    }

    static List<FileFragmentMutation> decodeFiles(Collection<Slice> fragments, long maxPayloadBytes, int maxMutations)
    {
        List<FileFragmentMutation> result = new ArrayList<>();
        BudgetTracker tracker = new BudgetTracker(maxPayloadBytes, maxMutations);
        for (byte[] stream : reassembleStreams(fragments, tracker.decompressedCap())) {
            decode(stream, KIND_FILES, tracker.decompressedCap(), in -> {
                int count = readEntryCount(in, tracker);
                for (int i = 0; i < count; i++) {
                    FileAction action = FileAction.fromCode(in.readUnsignedByte());
                    String path = readString(in, GitWriteGuard.MAX_PATH_BYTES);
                    int fileModeBits = in.readInt();
                    byte[] bytes = readOptionalBytes(in, tracker);
                    Optional<String> existingBlobId = readOptionalString(in, 64);
                    Optional<String> sourcePath = readOptionalString(in, GitWriteGuard.MAX_PATH_BYTES);
                    result.add(new FileFragmentMutation(
                            action,
                            path,
                            fileModeBits,
                            bytes == null ? Optional.empty() : Optional.of(Slices.wrappedBuffer(bytes)),
                            existingBlobId,
                            sourcePath));
                }
            });
        }
        return ImmutableList.copyOf(result);
    }

    static List<Slice> encodeObjects(List<byte[]> blobs)
    {
        return encodeObjects(blobs, MAX_FRAGMENT_SLICE_BYTES);
    }

    static List<Slice> encodeObjects(List<byte[]> blobs, int maxSliceBytes)
    {
        return encodeChunked(KIND_OBJECTS, maxSliceBytes, out -> {
            out.writeInt(blobs.size());
            for (byte[] blob : blobs) {
                out.writeInt(blob.length);
                out.write(blob);
            }
        });
    }

    static List<byte[]> decodeObjects(Collection<Slice> fragments, long maxPayloadBytes, int maxMutations)
    {
        List<byte[]> result = new ArrayList<>();
        BudgetTracker tracker = new BudgetTracker(maxPayloadBytes, maxMutations);
        for (byte[] stream : reassembleStreams(fragments, tracker.decompressedCap())) {
            decode(stream, KIND_OBJECTS, tracker.decompressedCap(), in -> {
                int count = readEntryCount(in, tracker);
                for (int i = 0; i < count; i++) {
                    int length = in.readInt();
                    if (length < 0) {
                        throw new TrinoException(GENERIC_INTERNAL_ERROR, "Invalid negative blob length in write fragment");
                    }
                    tracker.addPayloadBytes(length);
                    byte[] blob = new byte[length];
                    in.readFully(blob);
                    result.add(blob);
                }
            });
        }
        return ImmutableList.copyOf(result);
    }

    static List<Slice> encodeCommits(List<CommitFragmentRecord> commits)
    {
        return encodeChunked(KIND_COMMITS, MAX_FRAGMENT_SLICE_BYTES, out -> {
            out.writeInt(commits.size());
            for (CommitFragmentRecord commit : commits) {
                writeString(out, commit.treeId());
                out.writeInt(commit.parents().size());
                for (String parent : commit.parents()) {
                    writeString(out, parent);
                }
                writeString(out, commit.message());
                writeOptionalString(out, commit.authorName());
                writeOptionalString(out, commit.authorEmail());
                writeOptionalLong(out, commit.authorTimeMillis());
                writeOptionalString(out, commit.authorZoneId());
                writeOptionalString(out, commit.committerName());
                writeOptionalString(out, commit.committerEmail());
                writeOptionalLong(out, commit.commitTimeMillis());
                writeOptionalString(out, commit.commitZoneId());
            }
        });
    }

    static List<CommitFragmentRecord> decodeCommits(Collection<Slice> fragments, long maxPayloadBytes, int maxMutations)
    {
        List<CommitFragmentRecord> result = new ArrayList<>();
        BudgetTracker tracker = new BudgetTracker(maxPayloadBytes, maxMutations);
        for (byte[] stream : reassembleStreams(fragments, tracker.decompressedCap())) {
            decode(stream, KIND_COMMITS, tracker.decompressedCap(), in -> {
                int count = readEntryCount(in, tracker);
                for (int i = 0; i < count; i++) {
                    String treeId = readString(in, 64);
                    int parentCount = in.readInt();
                    if (parentCount < 0 || parentCount > GitWriter.MAX_ADDITIONAL_PARENTS + 1) {
                        throw new TrinoException(GENERIC_INTERNAL_ERROR, "Invalid parent count in write fragment: " + parentCount);
                    }
                    ImmutableList.Builder<String> parents = ImmutableList.builderWithExpectedSize(parentCount);
                    for (int p = 0; p < parentCount; p++) {
                        parents.add(readString(in, 64));
                    }
                    String message = readBudgetedString(in, tracker, GitWriteGuard.MAX_COMMIT_MESSAGE_BYTES);
                    Optional<String> authorName = readOptionalString(in, GitWriteGuard.MAX_IDENTITY_BYTES);
                    Optional<String> authorEmail = readOptionalString(in, GitWriteGuard.MAX_IDENTITY_BYTES);
                    OptionalLong authorTimeMillis = readOptionalLong(in);
                    Optional<String> authorZoneId = readOptionalString(in, GitWriteGuard.MAX_ZONE_ID_BYTES);
                    Optional<String> committerName = readOptionalString(in, GitWriteGuard.MAX_IDENTITY_BYTES);
                    Optional<String> committerEmail = readOptionalString(in, GitWriteGuard.MAX_IDENTITY_BYTES);
                    OptionalLong commitTimeMillis = readOptionalLong(in);
                    Optional<String> commitZoneId = readOptionalString(in, GitWriteGuard.MAX_ZONE_ID_BYTES);
                    result.add(new CommitFragmentRecord(
                            treeId,
                            parents.build(),
                            message,
                            authorName,
                            authorEmail,
                            authorTimeMillis,
                            authorZoneId,
                            committerName,
                            committerEmail,
                            commitTimeMillis,
                            commitZoneId));
                }
            });
        }
        return ImmutableList.copyOf(result);
    }

    private static List<Slice> encodeChunked(byte kind, int maxSliceBytes, FragmentWriter writer)
    {
        ByteArrayOutputStream raw = new ByteArrayOutputStream();
        try (DataOutputStream out = new DataOutputStream(new GZIPOutputStream(raw))) {
            out.writeInt(MAGIC);
            out.writeByte(VERSION);
            out.writeByte(kind);
            writer.write(out);
        }
        catch (IOException e) {
            throw new TrinoException(GENERIC_INTERNAL_ERROR, "Failed to encode write fragment", e);
        }
        byte[] compressed = raw.toByteArray();
        if (compressed.length <= maxSliceBytes) {
            return List.of(Slices.wrappedBuffer(compressed));
        }

        int totalChunks = (compressed.length + maxSliceBytes - 1) / maxSliceBytes;
        if (totalChunks > MAX_CHUNKS_PER_GROUP) {
            throw new TrinoException(
                    INVALID_ARGUMENTS,
                    "Encoded write fragment requires %d chunks (exceeds maximum %d)".formatted(totalChunks, MAX_CHUNKS_PER_GROUP));
        }
        UUID groupId = UUID.randomUUID();
        ImmutableList.Builder<Slice> chunks = ImmutableList.builderWithExpectedSize(totalChunks);
        for (int index = 0; index < totalChunks; index++) {
            int offset = index * maxSliceBytes;
            int length = Math.min(maxSliceBytes, compressed.length - offset);
            ByteArrayOutputStream chunkRaw = new ByteArrayOutputStream(length + 34);
            try (DataOutputStream out = new DataOutputStream(chunkRaw)) {
                out.writeInt(MAGIC);
                out.writeByte(VERSION);
                out.writeByte(KIND_CHUNK);
                out.writeLong(groupId.getMostSignificantBits());
                out.writeLong(groupId.getLeastSignificantBits());
                out.writeInt(index);
                out.writeInt(totalChunks);
                out.writeInt(length);
                out.write(compressed, offset, length);
            }
            catch (IOException e) {
                throw new TrinoException(GENERIC_INTERNAL_ERROR, "Failed to encode chunked write fragment", e);
            }
            chunks.add(Slices.wrappedBuffer(chunkRaw.toByteArray()));
        }
        return chunks.build();
    }

    private static List<byte[]> reassembleStreams(Collection<Slice> fragments, long maxCompressedTotalBytes)
    {
        List<byte[]> streams = new ArrayList<>();
        Map<UUID, ChunkAccumulator> chunkGroups = new LinkedHashMap<>();
        long totalCompressedBytes = 0;

        for (Slice fragment : fragments) {
            requireNonNull(fragment, "fragment is null");
            byte[] bytes = fragment.getBytes();
            totalCompressedBytes = addCheckedBytes(totalCompressedBytes, bytes.length);
            if (totalCompressedBytes > maxCompressedTotalBytes) {
                throw new TrinoException(INVALID_ARGUMENTS, "Compressed write fragments exceed size limit");
            }
            if (isChunkFragment(bytes)) {
                if (bytes.length < CHUNK_HEADER_TOTAL_BYTES) {
                    throw new TrinoException(GENERIC_INTERNAL_ERROR, "Truncated chunked write fragment header");
                }
                try (DataInputStream in = new DataInputStream(new ByteArrayInputStream(bytes))) {
                    in.readInt(); // magic
                    in.readByte(); // version
                    in.readByte(); // KIND_CHUNK
                    UUID groupId = new UUID(in.readLong(), in.readLong());
                    int index = in.readInt();
                    int totalChunks = in.readInt();
                    int length = in.readInt();
                    int remainingBytes = bytes.length - CHUNK_HEADER_TOTAL_BYTES;
                    if (totalChunks <= 0
                            || totalChunks > MAX_CHUNKS_PER_GROUP
                            || index < 0
                            || index >= totalChunks
                            || length < 0
                            || length > MAX_FRAGMENT_SLICE_BYTES
                            || length != remainingBytes) {
                        throw new TrinoException(GENERIC_INTERNAL_ERROR, "Corrupt chunk metadata in write fragment");
                    }
                    byte[] payload = new byte[length];
                    in.readFully(payload);
                    ChunkAccumulator accumulator = chunkGroups.computeIfAbsent(groupId, _ -> new ChunkAccumulator(totalChunks));
                    accumulator.add(index, totalChunks, payload);
                }
                catch (TrinoException e) {
                    throw e;
                }
                catch (IOException e) {
                    throw new TrinoException(GENERIC_INTERNAL_ERROR, "Failed to decode chunked write fragment", e);
                }
            }
            else {
                streams.add(bytes);
            }
        }

        for (ChunkAccumulator accumulator : chunkGroups.values()) {
            streams.add(accumulator.reassemble());
        }
        return streams;
    }

    private static boolean isChunkFragment(byte[] bytes)
    {
        if (bytes.length < CHUNK_HEADER_MAGIC_BYTES) {
            return false;
        }
        int magic = ((bytes[0] & 0xFF) << 24)
                | ((bytes[1] & 0xFF) << 16)
                | ((bytes[2] & 0xFF) << 8)
                | (bytes[3] & 0xFF);
        return magic == MAGIC && bytes[4] == VERSION && bytes[5] == KIND_CHUNK;
    }

    private static void decode(byte[] compressed, byte expectedKind, long maxDecompressedBytes, FragmentReader reader)
    {
        try (GZIPInputStream gzip = new GZIPInputStream(new ByteArrayInputStream(compressed));
                DataInputStream in = new DataInputStream(new BoundedInputStream(gzip, maxDecompressedBytes))) {
            int magic = in.readInt();
            if (magic != MAGIC) {
                throw new TrinoException(GENERIC_INTERNAL_ERROR, "Corrupt write fragment header");
            }
            byte version = in.readByte();
            if (version != VERSION) {
                throw new TrinoException(GENERIC_INTERNAL_ERROR, "Unsupported write fragment version: " + version);
            }
            byte kind = in.readByte();
            if (kind != expectedKind) {
                throw new TrinoException(GENERIC_INTERNAL_ERROR, "Unexpected write fragment kind: " + kind);
            }
            reader.read(in);
            if (in.read() != -1) {
                throw new TrinoException(GENERIC_INTERNAL_ERROR, "Unexpected trailing data in write fragment");
            }
        }
        catch (TrinoException e) {
            throw e;
        }
        catch (EOFException e) {
            throw new TrinoException(GENERIC_INTERNAL_ERROR, "Truncated write fragment", e);
        }
        catch (IOException e) {
            throw new TrinoException(GENERIC_INTERNAL_ERROR, "Failed to decode write fragment", e);
        }
    }

    private static int readEntryCount(DataInputStream in, BudgetTracker tracker)
            throws IOException
    {
        int count = in.readInt();
        if (count < 0) {
            throw new TrinoException(GENERIC_INTERNAL_ERROR, "Invalid negative entry count in write fragment");
        }
        tracker.addMutations(count);
        return count;
    }

    private static void writeString(DataOutputStream out, String value)
            throws IOException
    {
        byte[] bytes = value.getBytes(UTF_8);
        out.writeInt(bytes.length);
        out.write(bytes);
    }

    private static String readString(DataInputStream in, int maxBytes)
            throws IOException
    {
        int length = in.readInt();
        if (length < 0 || length > maxBytes) {
            throw new TrinoException(GENERIC_INTERNAL_ERROR, "String length %d out of bounds in write fragment".formatted(length));
        }
        byte[] bytes = new byte[length];
        in.readFully(bytes);
        return new String(bytes, UTF_8);
    }

    private static String readBudgetedString(DataInputStream in, BudgetTracker tracker, int maxBytes)
            throws IOException
    {
        int length = in.readInt();
        if (length < 0 || length > maxBytes) {
            throw new TrinoException(GENERIC_INTERNAL_ERROR, "String length %d out of bounds in write fragment".formatted(length));
        }
        tracker.addPayloadBytes(length);
        byte[] bytes = new byte[length];
        in.readFully(bytes);
        return new String(bytes, UTF_8);
    }

    private static Optional<String> readOptionalBudgetedString(DataInputStream in, BudgetTracker tracker, int maxBytes)
            throws IOException
    {
        if (!in.readBoolean()) {
            return Optional.empty();
        }
        return Optional.of(readBudgetedString(in, tracker, maxBytes));
    }

    private static void writeOptionalString(DataOutputStream out, Optional<String> value)
            throws IOException
    {
        if (value.isEmpty()) {
            out.writeBoolean(false);
            return;
        }
        out.writeBoolean(true);
        writeString(out, value.orElseThrow());
    }

    private static Optional<String> readOptionalString(DataInputStream in, int maxBytes)
            throws IOException
    {
        if (!in.readBoolean()) {
            return Optional.empty();
        }
        return Optional.of(readString(in, maxBytes));
    }

    private static void writeOptionalLong(DataOutputStream out, OptionalLong value)
            throws IOException
    {
        if (value.isEmpty()) {
            out.writeBoolean(false);
            return;
        }
        out.writeBoolean(true);
        out.writeLong(value.orElseThrow());
    }

    private static OptionalLong readOptionalLong(DataInputStream in)
            throws IOException
    {
        if (!in.readBoolean()) {
            return OptionalLong.empty();
        }
        return OptionalLong.of(in.readLong());
    }

    private static void writeOptionalBytes(DataOutputStream out, byte[] value)
            throws IOException
    {
        if (value == null) {
            out.writeInt(-1);
            return;
        }
        out.writeInt(value.length);
        out.write(value);
    }

    private static byte[] readOptionalBytes(DataInputStream in, BudgetTracker tracker)
            throws IOException
    {
        int length = in.readInt();
        if (length == -1) {
            return null;
        }
        if (length < 0) {
            throw new TrinoException(GENERIC_INTERNAL_ERROR, "Invalid byte array length in write fragment");
        }
        tracker.addPayloadBytes(length);
        byte[] bytes = new byte[length];
        in.readFully(bytes);
        return bytes;
    }

    private static long addCheckedBytes(long current, long delta)
    {
        try {
            return Math.addExact(current, delta);
        }
        catch (ArithmeticException _) {
            throw new TrinoException(INVALID_ARGUMENTS, "Write payload size exceeds git.max-write-payload-bytes");
        }
    }

    @FunctionalInterface
    private interface FragmentWriter
    {
        void write(DataOutputStream out)
                throws IOException;
    }

    @FunctionalInterface
    private interface FragmentReader
    {
        void read(DataInputStream in)
                throws IOException;
    }

    private static final class ChunkAccumulator
    {
        private final byte[][] parts;
        private int received;
        private int totalBytes;

        private ChunkAccumulator(int totalChunks)
        {
            this.parts = new byte[totalChunks][];
        }

        void add(int index, int totalChunks, byte[] payload)
        {
            if (parts.length != totalChunks) {
                throw new TrinoException(GENERIC_INTERNAL_ERROR, "Mismatched chunk count in write fragment group");
            }
            if (parts[index] != null) {
                throw new TrinoException(GENERIC_INTERNAL_ERROR, "Duplicate chunk index %d in write fragment group".formatted(index));
            }
            parts[index] = payload;
            received++;
            totalBytes = Math.addExact(totalBytes, payload.length);
        }

        byte[] reassemble()
        {
            if (received != parts.length) {
                throw new TrinoException(
                        GENERIC_INTERNAL_ERROR,
                        "Incomplete chunked write fragment (%d of %d chunks received)".formatted(received, parts.length));
            }
            byte[] combined = new byte[totalBytes];
            int offset = 0;
            for (byte[] part : parts) {
                System.arraycopy(part, 0, combined, offset, part.length);
                offset += part.length;
            }
            return combined;
        }
    }

    private static final class BudgetTracker
    {
        private final long maxPayloadBytes;
        private final int maxMutations;
        private long totalPayloadBytes;
        private int totalMutations;

        private BudgetTracker(long maxPayloadBytes, int maxMutations)
        {
            this.maxPayloadBytes = maxPayloadBytes;
            this.maxMutations = maxMutations;
        }

        void addMutations(int count)
        {
            long next = (long) totalMutations + count;
            if (next > maxMutations) {
                throw new TrinoException(
                        INVALID_ARGUMENTS,
                        "Too many row mutations in a single statement (%d exceeds maximum %d)".formatted(next, maxMutations));
            }
            totalMutations = (int) next;
        }

        void addPayloadBytes(long bytes)
        {
            long next = addCheckedBytes(totalPayloadBytes, bytes);
            if (next > maxPayloadBytes) {
                throw new TrinoException(
                        INVALID_ARGUMENTS,
                        "Write payload size (%d bytes) exceeds git.max-write-payload-bytes (%d bytes)".formatted(next, maxPayloadBytes));
            }
            totalPayloadBytes = next;
        }

        long decompressedCap()
        {
            long remainingPayload = Math.max(0L, maxPayloadBytes - totalPayloadBytes);
            long remainingMetadata = Math.max(0L, (long) (maxMutations - totalMutations)) * MAX_METADATA_OVERHEAD_PER_ENTRY;
            try {
                return Math.addExact(Math.addExact(remainingPayload, remainingMetadata), BASE_DECOMPRESSED_OVERHEAD);
            }
            catch (ArithmeticException _) {
                return Long.MAX_VALUE;
            }
        }
    }

    private static final class BoundedInputStream
            extends InputStream
    {
        private final InputStream delegate;
        private long remaining;

        private BoundedInputStream(InputStream delegate, long limit)
        {
            this.delegate = delegate;
            this.remaining = limit;
        }

        @Override
        public int read()
                throws IOException
        {
            int b = delegate.read();
            if (b != -1) {
                consume(1);
            }
            return b;
        }

        @Override
        public int read(byte[] b, int off, int len)
                throws IOException
        {
            if (len == 0) {
                return 0;
            }
            int read = delegate.read(b, off, len);
            if (read > 0) {
                consume(read);
            }
            return read;
        }

        private void consume(int bytes)
        {
            remaining -= bytes;
            if (remaining < 0) {
                throw new TrinoException(INVALID_ARGUMENTS, "Decompressed write fragment exceeds git.max-write-payload-bytes");
            }
        }
    }

    enum BranchAction
    {
        INSERT(1),
        UPDATE(2),
        DELETE(3);

        private final int code;

        BranchAction(int code)
        {
            this.code = code;
        }

        int code()
        {
            return code;
        }

        static BranchAction fromCode(int code)
        {
            return switch (code) {
                case 1 -> INSERT;
                case 2 -> UPDATE;
                case 3 -> DELETE;
                default -> throw new TrinoException(GENERIC_INTERNAL_ERROR, "Invalid branch action code in write fragment: " + code);
            };
        }
    }

    record BranchFragmentMutation(
            BranchAction action,
            String fullRefName,
            Optional<String> expectedOldOid,
            Optional<String> newOid) {}

    enum TagAction
    {
        CREATE(1),
        UPDATE(2),
        DELETE(3);

        private final int code;

        TagAction(int code)
        {
            this.code = code;
        }

        int code()
        {
            return code;
        }

        static TagAction fromCode(int code)
        {
            return switch (code) {
                case 1 -> CREATE;
                case 2 -> UPDATE;
                case 3 -> DELETE;
                default -> throw new TrinoException(GENERIC_INTERNAL_ERROR, "Invalid tag action code in write fragment: " + code);
            };
        }
    }

    record TagFragmentMutation(
            TagAction action,
            String fullRefName,
            Optional<String> expectedOldOid,
            Optional<String> explicitTargetOid,
            boolean annotated,
            Optional<String> message,
            Optional<String> taggerName,
            Optional<String> taggerEmail,
            OptionalLong tagTimeMillis,
            Optional<String> tagZoneId) {}

    enum NoteAction
    {
        INSERT(1),
        UPDATE(2),
        DELETE(3);

        private final int code;

        NoteAction(int code)
        {
            this.code = code;
        }

        int code()
        {
            return code;
        }

        static NoteAction fromCode(int code)
        {
            return switch (code) {
                case 1 -> INSERT;
                case 2 -> UPDATE;
                case 3 -> DELETE;
                default -> throw new TrinoException(GENERIC_INTERNAL_ERROR, "Invalid note action code in write fragment: " + code);
            };
        }
    }

    record NoteFragmentMutation(
            NoteAction action,
            String noteRef,
            String targetObjectId,
            Optional<String> expectedNoteObjectId,
            Optional<String> contents) {}

    enum FileAction
    {
        CREATE(1),
        UPSERT(2),
        COPY_BLOB(3),
        DELETE(4);

        private final int code;

        FileAction(int code)
        {
            this.code = code;
        }

        int code()
        {
            return code;
        }

        static FileAction fromCode(int code)
        {
            return switch (code) {
                case 1 -> CREATE;
                case 2 -> UPSERT;
                case 3 -> COPY_BLOB;
                case 4 -> DELETE;
                default -> throw new TrinoException(GENERIC_INTERNAL_ERROR, "Invalid file action code in write fragment: " + code);
            };
        }
    }

    record FileFragmentMutation(
            FileAction action,
            String path,
            int fileModeBits,
            Optional<Slice> bytes,
            Optional<String> existingBlobId,
            Optional<String> sourcePath) {}

    record CommitFragmentRecord(
            String treeId,
            List<String> parents,
            String message,
            Optional<String> authorName,
            Optional<String> authorEmail,
            OptionalLong authorTimeMillis,
            Optional<String> authorZoneId,
            Optional<String> committerName,
            Optional<String> committerEmail,
            OptionalLong commitTimeMillis,
            Optional<String> commitZoneId) {}
}
