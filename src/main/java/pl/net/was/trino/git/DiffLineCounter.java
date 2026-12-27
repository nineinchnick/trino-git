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
import org.eclipse.jgit.diff.DiffAlgorithm.SupportedAlgorithm;
import org.eclipse.jgit.diff.DiffEntry;
import org.eclipse.jgit.diff.DiffFormatter;
import org.eclipse.jgit.diff.Edit;
import org.eclipse.jgit.diff.EditList;
import org.eclipse.jgit.diff.RawText;
import org.eclipse.jgit.diff.RawTextComparator;
import org.eclipse.jgit.errors.BinaryBlobException;
import org.eclipse.jgit.lib.AbbreviatedObjectId;
import org.eclipse.jgit.lib.Config;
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

import static org.eclipse.jgit.lib.ConfigConstants.CONFIG_DIFF_SECTION;
import static org.eclipse.jgit.lib.ConfigConstants.CONFIG_KEY_ALGORITHM;
import static org.eclipse.jgit.lib.Constants.OBJ_BLOB;

final class DiffLineCounter
{
    private static final int BINARY_FILE_THRESHOLD = PackConfig.DEFAULT_BIG_FILE_THRESHOLD;

    private final DiffAlgorithm diffAlgorithm;
    private final byte[] buffer = new byte[RawText.getBufferSize()];

    DiffLineCounter(Config repositoryConfig)
    {
        SupportedAlgorithm algorithm = repositoryConfig.getEnum(
                CONFIG_DIFF_SECTION,
                null,
                CONFIG_KEY_ALGORITHM,
                SupportedAlgorithm.HISTOGRAM);
        this.diffAlgorithm = DiffAlgorithm.getAlgorithm(algorithm);
    }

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
        ObjectLoader oldLoader = reader.open(oldObjectId, OBJ_BLOB);
        if (oldLoader.getSize() > BINARY_FILE_THRESHOLD) {
            return Optional.empty();
        }
        ObjectLoader newLoader = reader.open(newObjectId, OBJ_BLOB);
        if (newLoader.getSize() > BINARY_FILE_THRESHOLD) {
            return Optional.empty();
        }
        RawText oldText;
        RawText newText;
        try {
            oldText = RawText.load(oldLoader, BINARY_FILE_THRESHOLD);
            newText = RawText.load(newLoader, BINARY_FILE_THRESHOLD);
        }
        catch (BinaryBlobException _) {
            return Optional.empty();
        }
        return Optional.of(sumEdits(diffAlgorithm.diff(RawTextComparator.DEFAULT, oldText, newText)));
    }

    private boolean isBinaryBlob(ObjectReader reader, ObjectId objectId)
            throws IOException
    {
        return countBlobLines(reader, objectId).isEmpty();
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
            return scanBytes(bytes, bytes.length);
        }
        // scan the entire stream for NUL bytes and lone CRs (including across chunk boundaries and at EOF),
        // matching JGit RawText.load() + RawText.lineMapOrBinary()
        try (ObjectStream stream = loader.openStream()) {
            int lines = 0;
            byte prev = 0;
            boolean sawAny = false;
            int read;
            while ((read = stream.read(buffer)) > 0) {
                sawAny = true;
                for (int i = 0; i < read; i++) {
                    byte current = buffer[i];
                    if (current == 0 || (prev == '\r' && current != '\n')) {
                        return OptionalInt.empty();
                    }
                    if (current == '\n') {
                        lines++;
                    }
                    prev = current;
                }
            }
            if (!sawAny) {
                return OptionalInt.of(0);
            }
            if (prev == '\r') {
                return OptionalInt.empty();
            }
            if (prev != '\n') {
                lines++;
            }
            return OptionalInt.of(lines);
        }
    }

    private static OptionalInt scanBytes(byte[] bytes, int length)
    {
        if (length == 0) {
            return OptionalInt.of(0);
        }
        int lines = 0;
        byte prev = 0;
        for (int i = 0; i < length; i++) {
            byte current = bytes[i];
            if (current == 0 || (prev == '\r' && current != '\n')) {
                return OptionalInt.empty();
            }
            if (current == '\n') {
                lines++;
            }
            prev = current;
        }
        if (prev == '\r') {
            return OptionalInt.empty();
        }
        if (prev != '\n') {
            lines++;
        }
        return OptionalInt.of(lines);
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
