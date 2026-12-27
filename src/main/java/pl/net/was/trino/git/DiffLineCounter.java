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

import org.eclipse.jgit.diff.DiffAlgorithm;
import org.eclipse.jgit.diff.DiffEntry;
import org.eclipse.jgit.diff.DiffFormatter;
import org.eclipse.jgit.diff.Edit;
import org.eclipse.jgit.diff.EditList;
import org.eclipse.jgit.diff.HistogramDiff;
import org.eclipse.jgit.diff.RawText;
import org.eclipse.jgit.diff.RawTextComparator;
import org.eclipse.jgit.errors.BinaryBlobException;
import org.eclipse.jgit.errors.LargeObjectException;
import org.eclipse.jgit.lib.AbbreviatedObjectId;
import org.eclipse.jgit.lib.FileMode;
import org.eclipse.jgit.lib.ObjectId;
import org.eclipse.jgit.lib.ObjectLoader;
import org.eclipse.jgit.lib.ObjectReader;
import org.eclipse.jgit.lib.ObjectStream;
import org.eclipse.jgit.patch.FileHeader;
import org.eclipse.jgit.patch.FileHeader.PatchType;
import org.eclipse.jgit.storage.pack.PackConfig;

import java.io.IOException;
import java.util.Optional;
import java.util.OptionalInt;

import static org.eclipse.jgit.lib.Constants.OBJ_BLOB;

final class DiffLineCounter
{
    private static final int BINARY_FILE_THRESHOLD = PackConfig.DEFAULT_BIG_FILE_THRESHOLD;
    private static final DiffAlgorithm DIFF_ALGORITHM = new HistogramDiff();

    private final byte[] buffer = new byte[RawText.getBufferSize()];

    Optional<DiffStatsTable.LineCounts> countLines(ObjectReader reader, DiffFormatter formatter, DiffEntry entry)
            throws IOException
    {
        AbbreviatedObjectId oldId = entry.getOldId();
        AbbreviatedObjectId newId = entry.getNewId();
        if (oldId == null || newId == null) {
            return Optional.of(new DiffStatsTable.LineCounts(0, 0));
        }

        FileMode oldMode = entry.getOldMode();
        FileMode newMode = entry.getNewMode();
        if (oldMode == FileMode.GITLINK || newMode == FileMode.GITLINK) {
            return countGitlinkLines(formatter, entry, oldMode, newMode, oldId, newId);
        }

        if (oldId.equals(newId)) {
            if (isBinaryBlob(reader, newId.toObjectId())) {
                return Optional.empty();
            }
            return Optional.of(new DiffStatsTable.LineCounts(0, 0));
        }

        ObjectId oldObjectId = oldId.toObjectId();
        ObjectId newObjectId = newId.toObjectId();
        if (oldObjectId.equals(ObjectId.zeroId())) {
            OptionalInt lines = countBlobLines(reader, newObjectId);
            return lines.isEmpty() ? Optional.empty() : Optional.of(new DiffStatsTable.LineCounts(lines.orElseThrow(), 0));
        }
        if (newObjectId.equals(ObjectId.zeroId())) {
            OptionalInt lines = countBlobLines(reader, oldObjectId);
            return lines.isEmpty() ? Optional.empty() : Optional.of(new DiffStatsTable.LineCounts(0, lines.orElseThrow()));
        }

        return diffBlobs(reader, oldObjectId, newObjectId);
    }

    private Optional<DiffStatsTable.LineCounts> countGitlinkLines(
            DiffFormatter formatter,
            DiffEntry entry,
            FileMode oldMode,
            FileMode newMode,
            AbbreviatedObjectId oldId,
            AbbreviatedObjectId newId)
            throws IOException
    {
        if (oldId.equals(newId)) {
            return Optional.of(new DiffStatsTable.LineCounts(0, 0));
        }
        if (oldMode == FileMode.MISSING && newMode == FileMode.GITLINK) {
            return Optional.of(new DiffStatsTable.LineCounts(1, 0));
        }
        if (oldMode == FileMode.GITLINK && newMode == FileMode.MISSING) {
            return Optional.of(new DiffStatsTable.LineCounts(0, 1));
        }
        if (oldMode == FileMode.GITLINK && newMode == FileMode.GITLINK) {
            return Optional.of(new DiffStatsTable.LineCounts(1, 1));
        }
        FileHeader header = formatter.toFileHeader(entry);
        if (header.getPatchType() != PatchType.UNIFIED) {
            return Optional.empty();
        }
        return Optional.of(sumEdits(header.toEditList()));
    }

    private Optional<DiffStatsTable.LineCounts> diffBlobs(ObjectReader reader, ObjectId oldObjectId, ObjectId newObjectId)
            throws IOException
    {
        RawText oldText;
        RawText newText;
        try {
            oldText = RawText.load(reader.open(oldObjectId, OBJ_BLOB), BINARY_FILE_THRESHOLD);
            newText = RawText.load(reader.open(newObjectId, OBJ_BLOB), BINARY_FILE_THRESHOLD);
        }
        catch (BinaryBlobException | LargeObjectException _) {
            return Optional.empty();
        }
        return Optional.of(sumEdits(DIFF_ALGORITHM.diff(RawTextComparator.DEFAULT, oldText, newText)));
    }

    private boolean isBinaryBlob(ObjectReader reader, ObjectId objectId)
            throws IOException
    {
        ObjectLoader loader = reader.open(objectId, OBJ_BLOB);
        long size = loader.getSize();
        if (size > BINARY_FILE_THRESHOLD) {
            return true;
        }
        if (size == 0) {
            return false;
        }
        if (size <= buffer.length) {
            byte[] bytes = loader.getCachedBytes(buffer.length);
            return RawText.isBinary(bytes, bytes.length, true);
        }
        try (ObjectStream stream = loader.openStream()) {
            int filled = readFully(stream, buffer);
            return RawText.isBinary(buffer, filled, filled < buffer.length);
        }
    }

    private OptionalInt countBlobLines(ObjectReader reader, ObjectId objectId)
            throws IOException
    {
        ObjectLoader loader = reader.open(objectId, OBJ_BLOB);
        long size = loader.getSize();
        if (size > BINARY_FILE_THRESHOLD) {
            return OptionalInt.empty();
        }
        if (size == 0) {
            return OptionalInt.of(0);
        }
        if (size <= buffer.length) {
            byte[] bytes = loader.getCachedBytes(buffer.length);
            if (RawText.isBinary(bytes, bytes.length, true)) {
                return OptionalInt.empty();
            }
            return OptionalInt.of(countLinesInBytes(bytes, bytes.length));
        }
        try (ObjectStream stream = loader.openStream()) {
            int filled = readFully(stream, buffer);
            if (RawText.isBinary(buffer, filled, filled < buffer.length)) {
                return OptionalInt.empty();
            }
            int lines = countNewlines(buffer, filled);
            byte lastByte = buffer[filled - 1];
            int read;
            while ((read = stream.read(buffer)) > 0) {
                lines += countNewlines(buffer, read);
                lastByte = buffer[read - 1];
            }
            if (lastByte != '\n') {
                lines++;
            }
            return OptionalInt.of(lines);
        }
    }

    private static int readFully(ObjectStream stream, byte[] target)
            throws IOException
    {
        int offset = 0;
        while (offset < target.length) {
            int read = stream.read(target, offset, target.length - offset);
            if (read < 0) {
                break;
            }
            offset += read;
        }
        return offset;
    }

    private static int countLinesInBytes(byte[] bytes, int length)
    {
        if (length == 0) {
            return 0;
        }
        int lines = countNewlines(bytes, length);
        if (bytes[length - 1] != '\n') {
            lines++;
        }
        return lines;
    }

    private static int countNewlines(byte[] bytes, int length)
    {
        int count = 0;
        for (int i = 0; i < length; i++) {
            if (bytes[i] == '\n') {
                count++;
            }
        }
        return count;
    }

    private static DiffStatsTable.LineCounts sumEdits(EditList edits)
    {
        int added = 0;
        int deleted = 0;
        for (Edit edit : edits) {
            added += edit.getLengthB();
            deleted += edit.getLengthA();
        }
        return new DiffStatsTable.LineCounts(added, deleted);
    }
}
