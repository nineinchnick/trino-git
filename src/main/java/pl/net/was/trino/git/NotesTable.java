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
import io.trino.spi.TrinoException;
import io.trino.spi.type.RowType;
import org.eclipse.jgit.api.Git;
import org.eclipse.jgit.lib.ObjectId;
import org.eclipse.jgit.lib.ObjectReader;
import org.eclipse.jgit.lib.Ref;
import org.eclipse.jgit.lib.Repository;
import org.eclipse.jgit.notes.Note;
import org.eclipse.jgit.notes.NoteMap;
import org.eclipse.jgit.revwalk.RevCommit;
import org.eclipse.jgit.revwalk.RevObject;
import org.eclipse.jgit.revwalk.RevTree;
import org.eclipse.jgit.revwalk.RevWalk;

import java.io.IOException;
import java.util.Collections;
import java.util.Comparator;
import java.util.Iterator;
import java.util.List;
import java.util.Optional;
import java.util.function.Supplier;

import static io.trino.spi.type.VarcharType.VARCHAR;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.eclipse.jgit.lib.Constants.R_NOTES;
import static pl.net.was.trino.git.ColumnValues.writeOptionalString;
import static pl.net.was.trino.git.ColumnValues.writeString;
import static pl.net.was.trino.git.ColumnValues.writeVarcharRow;
import static pl.net.was.trino.git.GitErrorCode.GIT_READ_ERROR;
import static pl.net.was.trino.git.TableColumn.column;

public class NotesTable
        implements GitTableReader<NotesTable.NoteRow>
{
    static final RowType MERGE_ROW_ID_TYPE = RowType.from(List.of(
            RowType.field("note_ref", VARCHAR),
            RowType.field("target_object_id", VARCHAR),
            RowType.field("note_object_id", VARCHAR)));

    private static final TableColumn<NoteRow> MERGE_ROW_ID_COLUMN = column(
            MERGE_ROW_ID_COLUMN_NAME,
            MERGE_ROW_ID_TYPE,
            "Merge row identity",
            (row, out) -> writeVarcharRow(out, row.noteRef(), row.targetObjectId(), row.noteObjectId()));

    private static final List<TableColumn<NoteRow>> COLUMNS = List.of(
            column("note_ref", VARCHAR, "Full notes ref name, like refs/notes/commits", (row, out) -> writeString(out, row.noteRef())),
            column("target_object_id", VARCHAR, "Id of the annotated target object", (row, out) -> writeString(out, row.targetObjectId())),
            column("note_object_id", VARCHAR, "Id of the note blob object", (row, out) -> writeString(out, row.noteObjectId())),
            column("contents", VARCHAR, "UTF-8 decoded note contents, NULL if exceeding git.max-blob-size", (row, out) -> writeOptionalString(out, row.contents().get())));

    private final long maxBlobBytes;

    public NotesTable(long maxBlobBytes)
    {
        this.maxBlobBytes = maxBlobBytes;
    }

    record NoteRow(String noteRef, String targetObjectId, String noteObjectId, Supplier<Optional<String>> contents) {}

    @Override
    public List<TableColumn<NoteRow>> getColumns()
    {
        return COLUMNS;
    }

    @Override
    public Optional<TableColumn<NoteRow>> getMergeRowIdColumn()
    {
        return Optional.of(MERGE_ROW_ID_COLUMN);
    }

    @Override
    public RowIterator<NoteRow> read(Git repo, List<Ref> refs, ScanFilter filter)
    {
        return new NotesIterator(repo.getRepository(), refs, filter, maxBlobBytes);
    }

    private static final class NotesIterator
            extends AbstractIterator<NoteRow>
            implements RowIterator<NoteRow>
    {
        private final RevWalk walk;
        private final ObjectReader reader;
        private final Iterator<Ref> noteRefs;
        private final long maxBlobBytes;
        private String currentNoteRef;
        private Iterator<Note> currentNotes = Collections.emptyIterator();

        private NotesIterator(Repository repository, List<Ref> refs, ScanFilter filter, long maxBlobBytes)
        {
            this.maxBlobBytes = maxBlobBytes;
            this.walk = new RevWalk(repository);
            this.walk.setRetainBody(false);
            this.reader = repository.newObjectReader();
            this.noteRefs = refs.stream()
                    .filter(ref -> ref.getName().startsWith(R_NOTES) && ref.getObjectId() != null)
                    .filter(ref -> filter.refNames().map(names -> names.contains(ref.getName())).orElse(true))
                    .sorted(Comparator.comparing(Ref::getName))
                    .iterator();
        }

        @Override
        protected NoteRow computeNext()
        {
            while (!currentNotes.hasNext()) {
                if (!noteRefs.hasNext()) {
                    return endOfData();
                }
                Ref ref = noteRefs.next();
                currentNoteRef = ref.getName();
                currentNotes = openNoteMap(ref);
            }
            Note note = currentNotes.next();
            ObjectId dataId = note.getData().copy();
            String dataName = dataId.getName();
            return new NoteRow(
                    currentNoteRef,
                    note.getName(),
                    dataName,
                    Suppliers.memoize(() -> readNoteContents(dataId, dataName)));
        }

        private Iterator<Note> openNoteMap(Ref ref)
        {
            try {
                RevObject peeled = walk.peel(walk.parseAny(ref.getObjectId()));
                if (peeled instanceof RevCommit commit) {
                    return NoteMap.read(reader, commit).iterator();
                }
                if (peeled instanceof RevTree tree) {
                    return NoteMap.read(reader, tree).iterator();
                }
                return Collections.emptyIterator();
            }
            catch (IOException e) {
                throw new TrinoException(GIT_READ_ERROR, "Failed to read notes ref " + ref.getName(), e);
            }
        }

        private Optional<String> readNoteContents(ObjectId blobId, String name)
        {
            try {
                return BlobInspector.readContents(reader, blobId, Optional.of(maxBlobBytes))
                        .map(bytes -> new String(bytes, UTF_8));
            }
            catch (IOException e) {
                throw new TrinoException(GIT_READ_ERROR, "Failed to read note blob " + name, e);
            }
        }

        @Override
        public void close()
        {
            try {
                reader.close();
            }
            finally {
                walk.close();
            }
        }
    }
}
