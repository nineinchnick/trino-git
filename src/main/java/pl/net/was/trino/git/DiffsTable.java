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

import com.google.common.base.Suppliers;
import com.google.common.collect.AbstractIterator;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import io.airlift.slice.Slice;
import io.trino.spi.TrinoException;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.RowType;
import org.eclipse.jgit.api.Git;
import org.eclipse.jgit.diff.DiffEntry;
import org.eclipse.jgit.diff.DiffFormatter;
import org.eclipse.jgit.lib.ObjectId;
import org.eclipse.jgit.lib.ObjectReader;
import org.eclipse.jgit.lib.Ref;
import org.eclipse.jgit.lib.Repository;
import org.eclipse.jgit.revwalk.RevCommit;
import org.eclipse.jgit.revwalk.RevWalk;
import org.eclipse.jgit.treewalk.AbstractTreeIterator;
import org.eclipse.jgit.treewalk.CanonicalTreeParser;
import org.eclipse.jgit.treewalk.EmptyTreeIterator;
import org.eclipse.jgit.util.io.NullOutputStream;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Supplier;

import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static java.lang.Math.toIntExact;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.eclipse.jgit.diff.DiffEntry.DEV_NULL;
import static pl.net.was.trino.git.ColumnValues.writeBoolean;
import static pl.net.was.trino.git.ColumnValues.writeHunkRows;
import static pl.net.was.trino.git.ColumnValues.writeInt;
import static pl.net.was.trino.git.ColumnValues.writeSlice;
import static pl.net.was.trino.git.ColumnValues.writeString;
import static pl.net.was.trino.git.CommitWalks.walkCommits;
import static pl.net.was.trino.git.GitErrorCode.GIT_READ_ERROR;
import static pl.net.was.trino.git.TableColumn.column;

public class DiffsTable
        implements GitTableReader<DiffsTable.DiffRow>
{
    private static final int SHRINK_BUFFER_THRESHOLD_BYTES = 64 * 1024;
    private static final long DIFF_ENTRY_ESTIMATED_BYTES = 256L;
    private static final long HUNK_ESTIMATED_BYTES = 32L;

    static final ArrayType HUNKS_TYPE = new ArrayType(RowType.from(List.of(
            RowType.field("old_start", INTEGER),
            RowType.field("old_lines", INTEGER),
            RowType.field("new_start", INTEGER),
            RowType.field("new_lines", INTEGER))));

    private static final Map<DiffEntry.ChangeType, Slice> CHANGE_TYPES = Map.of(
            DiffEntry.ChangeType.ADD, utf8Slice("added"),
            DiffEntry.ChangeType.MODIFY, utf8Slice("modified"),
            DiffEntry.ChangeType.DELETE, utf8Slice("deleted"),
            DiffEntry.ChangeType.RENAME, utf8Slice("renamed"),
            DiffEntry.ChangeType.COPY, utf8Slice("copied"));

    static final List<TableColumn<DiffRow>> COLUMNS = List.of(
            column("commit_id", VARCHAR, "Commit id", (row, out) -> writeSlice(out, row.commitId())),
            column("old_commit_id", VARCHAR, "Id of the first parent commit, NULL for a root commit", (row, out) -> writeSlice(out, row.oldCommitId().orElse(null))),
            column("object_id", VARCHAR, "Id of the new file contents, NULL for a deleted file", (row, out) -> writeString(out, row.entry().getChangeType() == DiffEntry.ChangeType.DELETE ? null : row.entry().getNewId().name())),
            column("old_object_id", VARCHAR, "Id of the old file contents, NULL for an added file", (row, out) -> writeString(out, row.entry().getChangeType() == DiffEntry.ChangeType.ADD ? null : row.entry().getOldId().name())),
            column("path_name", VARCHAR, "New file path, NULL for a deleted file", (row, out) -> writeString(out, DEV_NULL.equals(row.entry().getNewPath()) ? null : row.entry().getNewPath())),
            column("old_path_name", VARCHAR, "Old file path, NULL for an added file", (row, out) -> writeString(out, DEV_NULL.equals(row.entry().getOldPath()) ? null : row.entry().getOldPath())),
            column("change_type", VARCHAR, "One of added, modified, deleted, renamed, copied", (row, out) -> writeSlice(out, CHANGE_TYPES.get(row.entry().getChangeType()))),
            column("similarity_score", INTEGER, "Similarity of the old and new file for renames and copies, 0 to 100", (row, out) -> writeInt(out, row.entry().getScore())),
            column("patch", VARCHAR, "Unified diff text, bounded by git.max-patch-bytes", (row, out) -> writeString(out, row.formatted().get().patch())),
            column("is_truncated", BOOLEAN, "Whether the unified diff patch was truncated at git.max-patch-bytes", (row, out) -> writeBoolean(out, row.formatted().get().truncated())),
            column("hunks", HUNKS_TYPE, "Structured hunk line ranges parsed from the diff", (row, out) -> writeHunkRows(out, row.formatted().get().hunks())));

    private final int maxPatchBytes;

    public DiffsTable(long maxPatchBytes)
    {
        this.maxPatchBytes = toIntExact(maxPatchBytes);
    }

    record DiffRow(
            Slice commitId,
            Optional<Slice> oldCommitId,
            DiffEntry entry,
            Supplier<FormattedDiff> formatted) {}

    record FormattedDiff(String patch, boolean truncated, List<ColumnValues.DiffHunk> hunks) {}

    @Override
    public List<TableColumn<DiffRow>> getColumns()
    {
        return COLUMNS;
    }

    @Override
    public RowIterator<DiffRow> read(Git repo, List<Ref> refs, ScanFilter filter)
    {
        return new DiffsIterator(repo.getRepository(), refs, filter, maxPatchBytes, true, true, true, Optional.empty());
    }

    @Override
    public RowIterator<DiffRow> read(Git repo, List<Ref> refs, ScanFilter filter, List<GitColumnHandle> projectedColumns)
    {
        boolean collectPatch = projectedColumns.stream()
                .map(GitColumnHandle::columnName)
                .anyMatch(name -> "patch".equals(name) || "is_truncated".equals(name));
        boolean collectHunks = projectedColumns.stream()
                .map(GitColumnHandle::columnName)
                .anyMatch("hunks"::equals);
        return new DiffsIterator(repo.getRepository(), refs, filter, maxPatchBytes, collectPatch, collectHunks, true, Optional.empty());
    }

    RowIterator<DiffRow> readCommitPair(
            Repository repository,
            String oldCommitId,
            String newCommitId,
            ScanFilter filter,
            List<GitColumnHandle> projectedColumns,
            boolean detectRenames,
            boolean includePatch)
    {
        boolean collectPatch = includePatch && projectedColumns.stream()
                .map(GitColumnHandle::columnName)
                .anyMatch(name -> "patch".equals(name) || "is_truncated".equals(name));
        boolean collectHunks = includePatch && projectedColumns.stream()
                .map(GitColumnHandle::columnName)
                .anyMatch("hunks"::equals);
        ScanFilter pairFilter = ScanFilter.builder()
                .setIds(Optional.of(List.of(newCommitId)))
                .setPaths(filter.paths())
                .setPathPrefix(filter.pathPrefix())
                .setOldPaths(filter.oldPaths())
                .setChangeTypes(filter.changeTypes())
                .setLimit(filter.limit())
                .build();
        return new DiffsIterator(repository, List.of(), pairFilter, maxPatchBytes, collectPatch, collectHunks, detectRenames, Optional.of(oldCommitId));
    }

    private static final class RecordingDiffFormatter
            extends DiffFormatter
    {
        private final boolean collectHunks;
        private final List<ColumnValues.DiffHunk> recordedHunks = new ArrayList<>();

        private RecordingDiffFormatter(OutputStream out, boolean collectHunks)
        {
            super(out);
            this.collectHunks = collectHunks;
        }

        private void clearHunks()
        {
            recordedHunks.clear();
        }

        private List<ColumnValues.DiffHunk> getRecordedHunks()
        {
            return ImmutableList.copyOf(recordedHunks);
        }

        private long retainedBytes()
        {
            return (long) recordedHunks.size() * HUNK_ESTIMATED_BYTES;
        }

        @Override
        protected void writeHunkHeader(int aStartLine, int aEndLine, int bStartLine, int bEndLine, String funcName)
                throws IOException
        {
            if (collectHunks) {
                int oldLines = aEndLine - aStartLine;
                int oldStart = oldLines == 0 ? aStartLine : aStartLine + 1;
                int newLines = bEndLine - bStartLine;
                int newStart = newLines == 0 ? bStartLine : bStartLine + 1;
                recordedHunks.add(new ColumnValues.DiffHunk(oldStart, oldLines, newStart, newLines));
            }
            super.writeHunkHeader(aStartLine, aEndLine, bStartLine, bEndLine, funcName);
        }
    }

    private static final class DiffsIterator
            extends AbstractIterator<DiffRow>
            implements RowIterator<DiffRow>
    {
        private static final int INSTANCE_SIZE = instanceSize(DiffsIterator.class);

        private final RevWalk revWalk;
        private final ObjectReader reader;
        private final DiffFormatter scanner;
        private final BoundedUtf8PatchOutputStream patchBuffer;
        private final RecordingDiffFormatter patchFormatter;
        private final Iterator<RevCommit> commits;
        private final Optional<Set<String>> paths;
        private final Optional<String> pathPrefix;
        private final Optional<Set<String>> oldPaths;
        private final Optional<Set<DiffEntry.ChangeType>> changeTypes;
        private final boolean collectPatch;
        private final Optional<String> explicitOldCommitId;
        private RevCommit commit;
        private Slice commitId;
        private Optional<Slice> oldCommitId;
        private final Deque<DiffEntry> pendingEntries = new ArrayDeque<>();

        private DiffsIterator(
                Repository repository,
                List<Ref> refs,
                ScanFilter filter,
                int maxPatchBytes,
                boolean collectPatch,
                boolean collectHunks,
                boolean detectRenames,
                Optional<String> explicitOldCommitId)
        {
            this.paths = filter.paths().map(ImmutableSet::copyOf);
            this.pathPrefix = filter.pathPrefix();
            this.oldPaths = filter.oldPaths().map(ImmutableSet::copyOf);
            this.changeTypes = filter.changeTypes().map(DiffsIterator::parseChangeTypes);
            this.collectPatch = collectPatch;
            this.explicitOldCommitId = explicitOldCommitId;

            RevWalk walk = null;
            ObjectReader objectReader = null;
            DiffFormatter scanFormatter = null;
            RecordingDiffFormatter formatFormatter = null;
            BoundedUtf8PatchOutputStream buffer = collectPatch ? new BoundedUtf8PatchOutputStream(maxPatchBytes) : null;
            try {
                walk = new RevWalk(repository);
                walk.setRetainBody(false);
                objectReader = repository.newObjectReader();
                scanFormatter = new DiffFormatter(NullOutputStream.INSTANCE);
                scanFormatter.setRepository(repository);
                scanFormatter.setDetectRenames(detectRenames);
                if (collectPatch || collectHunks) {
                    formatFormatter = new RecordingDiffFormatter(buffer != null ? buffer : NullOutputStream.INSTANCE, collectHunks);
                    formatFormatter.setRepository(repository);
                }
                this.commits = walkCommits(walk, refs, filter.ids());
            }
            catch (Throwable t) {
                closeResources(formatFormatter, scanFormatter, objectReader, walk);
                throw t;
            }
            this.revWalk = walk;
            this.reader = objectReader;
            this.scanner = scanFormatter;
            this.patchBuffer = buffer;
            this.patchFormatter = formatFormatter;
        }

        @Override
        protected DiffRow computeNext()
        {
            try {
                while (pendingEntries.isEmpty()) {
                    if (!commits.hasNext()) {
                        return endOfData();
                    }
                    commit = commits.next();
                    commitId = utf8Slice(commit.getName());
                    Optional<RevCommit> parent = explicitOldCommitId.isPresent()
                            ? Optional.of(revWalk.parseCommit(ObjectId.fromString(explicitOldCommitId.orElseThrow())))
                            : Optional.ofNullable(commit.getParentCount() > 0 ? commit.getParent(0) : null);
                    oldCommitId = parent.map(p -> utf8Slice(p.getName()));
                    List<DiffEntry> scanned = scanner.scan(getTree(parent), getTree(Optional.of(commit)));
                    for (DiffEntry candidate : scanned) {
                        if (isSelected(candidate)) {
                            pendingEntries.addLast(candidate);
                        }
                    }
                }
            }
            catch (IOException e) {
                throw new TrinoException(GIT_READ_ERROR, "Failed to diff commit " + commit.getName(), e);
            }
            DiffEntry entry = pendingEntries.pollFirst();
            String currentCommitName = commit.getName();
            return new DiffRow(
                    commitId,
                    oldCommitId,
                    entry,
                    Suppliers.memoize(() -> formatDiff(entry, currentCommitName)));
        }

        private FormattedDiff formatDiff(DiffEntry entry, String commitName)
        {
            if (patchFormatter == null) {
                return new FormattedDiff("", false, List.of());
            }
            try {
                if (patchBuffer != null) {
                    patchBuffer.reset();
                }
                patchFormatter.clearHunks();
                patchFormatter.format(entry);
                patchFormatter.flush();
                String patch = "";
                boolean truncated = false;
                if (collectPatch && patchBuffer != null) {
                    patchBuffer.finish();
                    patch = patchBuffer.toUtf8String();
                    truncated = patchBuffer.isTruncated();
                }
                return new FormattedDiff(patch, truncated, patchFormatter.getRecordedHunks());
            }
            catch (IOException e) {
                throw new TrinoException(GIT_READ_ERROR, "Failed to format diff for commit " + commitName, e);
            }
        }

        @Override
        public long getRetainedSizeInBytes()
        {
            long bytes = INSTANCE_SIZE + (long) pendingEntries.size() * DIFF_ENTRY_ESTIMATED_BYTES;
            if (patchBuffer != null) {
                bytes += patchBuffer.retainedBytes();
            }
            if (patchFormatter != null) {
                bytes += patchFormatter.retainedBytes();
            }
            return bytes;
        }

        private boolean isSelected(DiffEntry entry)
        {
            if (changeTypes.isPresent() && !changeTypes.orElseThrow().contains(entry.getChangeType())) {
                return false;
            }
            if (paths.isPresent()) {
                Set<String> selected = paths.orElseThrow();
                if (!selected.contains(entry.getNewPath()) && !selected.contains(entry.getOldPath())) {
                    return false;
                }
            }
            if (pathPrefix.isPresent()) {
                String dir = pathPrefix.orElseThrow();
                if (!matchesPrefix(entry.getNewPath(), dir) && !matchesPrefix(entry.getOldPath(), dir)) {
                    return false;
                }
            }
            if (oldPaths.isPresent() && !oldPaths.orElseThrow().contains(entry.getOldPath())) {
                return false;
            }
            return true;
        }

        private static boolean matchesPrefix(String path, String dir)
        {
            return path != null && (path.equals(dir) || (path.startsWith(dir) && path.length() > dir.length() && path.charAt(dir.length()) == '/'));
        }

        private static Set<DiffEntry.ChangeType> parseChangeTypes(Set<String> names)
        {
            ImmutableSet.Builder<DiffEntry.ChangeType> builder = ImmutableSet.builder();
            for (Map.Entry<DiffEntry.ChangeType, Slice> entry : CHANGE_TYPES.entrySet()) {
                if (names.contains(entry.getValue().toStringUtf8())) {
                    builder.add(entry.getKey());
                }
            }
            return builder.build();
        }

        private AbstractTreeIterator getTree(Optional<RevCommit> commit)
                throws IOException
        {
            if (commit.isEmpty()) {
                return new EmptyTreeIterator();
            }
            RevCommit revCommit = revWalk.parseCommit(commit.orElseThrow());
            return new CanonicalTreeParser(null, reader, revCommit.getTree());
        }

        @Override
        public void close()
        {
            pendingEntries.clear();
            if (patchBuffer != null) {
                patchBuffer.release();
            }
            if (patchFormatter != null) {
                patchFormatter.clearHunks();
            }
            closeResources(patchFormatter, scanner, reader, revWalk);
        }

        private static void closeResources(
                DiffFormatter patchFormatter,
                DiffFormatter scanner,
                ObjectReader reader,
                RevWalk revWalk)
        {
            try {
                if (patchFormatter != null) {
                    patchFormatter.close();
                }
            }
            finally {
                try {
                    if (scanner != null) {
                        scanner.close();
                    }
                }
                finally {
                    try {
                        if (reader != null) {
                            reader.close();
                        }
                    }
                    finally {
                        if (revWalk != null) {
                            revWalk.close();
                        }
                    }
                }
            }
        }
    }

    /**
     * Streams raw diff bytes through UTF-8 validation/replacement and enforces maxBytes on the final UTF-8 output
     * so invalid non-UTF-8 inputs cannot expand past git.max-patch-bytes when encoded as Trino VARCHAR.
     */
    private static final class BoundedUtf8PatchOutputStream
            extends OutputStream
    {
        private static final byte[] REPLACEMENT_UTF8 = new byte[] {(byte) 0xEF, (byte) 0xBF, (byte) 0xBD};

        private final int maxBytes;
        private ByteArrayOutputStream buffer = new ByteArrayOutputStream();
        private long allocatedCapacity = 32;
        private final byte[] pending = new byte[4];
        private int pendingLength;
        private int expectedLength;
        private boolean truncated;

        private BoundedUtf8PatchOutputStream(int maxBytes)
        {
            this.maxBytes = maxBytes;
        }

        private void reset()
        {
            if (allocatedCapacity > SHRINK_BUFFER_THRESHOLD_BYTES) {
                buffer = new ByteArrayOutputStream();
                allocatedCapacity = 32;
            }
            else {
                buffer.reset();
            }
            pendingLength = 0;
            expectedLength = 0;
            truncated = false;
        }

        private void release()
        {
            buffer = new ByteArrayOutputStream(0);
            allocatedCapacity = 0;
            pendingLength = 0;
            expectedLength = 0;
            truncated = false;
        }

        private long retainedBytes()
        {
            return allocatedCapacity;
        }

        private boolean isTruncated()
        {
            return truncated;
        }

        @Override
        public void write(int b)
        {
            if (truncated) {
                return;
            }
            processByte((byte) b);
        }

        @Override
        public void write(byte[] b, int off, int len)
        {
            if (truncated) {
                return;
            }
            for (int i = 0; i < len && !truncated; i++) {
                processByte(b[off + i]);
            }
        }

        private void finish()
        {
            if (pendingLength > 0) {
                pendingLength = 0;
                expectedLength = 0;
                emitReplacement();
            }
        }

        private void processByte(byte raw)
        {
            int value = raw & 0xFF;
            if (pendingLength == 0) {
                if (value < 0x80) {
                    emitBytes(raw);
                    return;
                }
                int seqLen = expectedSequenceLength(value);
                if (seqLen == 0) {
                    emitReplacement();
                    return;
                }
                pending[0] = raw;
                pendingLength = 1;
                expectedLength = seqLen;
                return;
            }
            if ((value & 0xC0) != 0x80 || !isValidContinuation(pending[0] & 0xFF, pendingLength, value)) {
                // flush malformed sequence as a single U+FFFD and re-process current byte as a fresh start
                pendingLength = 0;
                expectedLength = 0;
                emitReplacement();
                if (!truncated) {
                    processByte(raw);
                }
                return;
            }
            pending[pendingLength++] = raw;
            if (pendingLength == expectedLength) {
                emitSequence(pending, pendingLength);
                pendingLength = 0;
                expectedLength = 0;
            }
        }

        private static int expectedSequenceLength(int lead)
        {
            if (lead >= 0xC2 && lead <= 0xDF) {
                return 2;
            }
            if (lead >= 0xE0 && lead <= 0xEF) {
                return 3;
            }
            if (lead >= 0xF0 && lead <= 0xF4) {
                return 4;
            }
            return 0;
        }

        private static boolean isValidContinuation(int lead, int position, int value)
        {
            if (position == 1) {
                if (lead == 0xE0) {
                    return value >= 0xA0 && value <= 0xBF;
                }
                if (lead == 0xED) {
                    return value >= 0x80 && value <= 0x9F;
                }
                if (lead == 0xF0) {
                    return value >= 0x90 && value <= 0xBF;
                }
                if (lead == 0xF4) {
                    return value >= 0x80 && value <= 0x8F;
                }
            }
            return value >= 0x80 && value <= 0xBF;
        }

        private void emitBytes(byte b)
        {
            if (buffer.size() + 1 > maxBytes) {
                truncated = true;
                return;
            }
            buffer.write(b);
            updateCapacity();
        }

        private void emitSequence(byte[] bytes, int length)
        {
            if (buffer.size() + length > maxBytes) {
                truncated = true;
                return;
            }
            buffer.write(bytes, 0, length);
            updateCapacity();
        }

        private void emitReplacement()
        {
            emitSequence(REPLACEMENT_UTF8, REPLACEMENT_UTF8.length);
        }

        private void updateCapacity()
        {
            if (buffer.size() > allocatedCapacity) {
                allocatedCapacity = Math.min((long) maxBytes * 2L, Math.max(allocatedCapacity * 2L, buffer.size()));
            }
        }

        private String toUtf8String()
        {
            return buffer.toString(UTF_8);
        }
    }
}
