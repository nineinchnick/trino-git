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
import org.eclipse.jgit.api.Git;
import org.eclipse.jgit.errors.IncorrectObjectTypeException;
import org.eclipse.jgit.errors.InvalidObjectIdException;
import org.eclipse.jgit.errors.MissingObjectException;
import org.eclipse.jgit.lib.ObjectId;
import org.eclipse.jgit.lib.ObjectLoader;
import org.eclipse.jgit.lib.ObjectReader;
import org.eclipse.jgit.lib.Ref;
import org.eclipse.jgit.lib.Repository;
import org.eclipse.jgit.revwalk.ObjectWalk;
import org.eclipse.jgit.revwalk.RevObject;

import java.io.IOException;
import java.util.Iterator;
import java.util.List;
import java.util.Optional;
import java.util.function.Supplier;

import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static org.eclipse.jgit.lib.Constants.OBJ_BLOB;
import static pl.net.was.trino.git.ColumnValues.writeBytes;
import static pl.net.was.trino.git.ColumnValues.writeString;
import static pl.net.was.trino.git.GitErrorCode.GIT_READ_ERROR;
import static pl.net.was.trino.git.TableColumn.column;

public class ObjectsTable
        implements GitTableReader<ObjectsTable.Blob>
{
    private static final List<TableColumn<Blob>> COLUMNS = List.of(
            column("object_id", VARCHAR, "Blob id", (blob, out) -> writeString(out, blob.objectId())),
            column("contents", VARBINARY, "File contents, NULL for blobs too large to load, over 50 MB by default", (blob, out) -> writeBytes(out, blob.contents().get())));

    public record Blob(String objectId, Supplier<Optional<byte[]>> contents) {}

    @Override
    public List<TableColumn<Blob>> getColumns()
    {
        return COLUMNS;
    }

    @Override
    public RowIterator<Blob> read(Git repo, List<Ref> refs, ScanFilter filter)
    {
        if (filter.ids().isPresent()) {
            return new SelectedObjectsIterator(repo.getRepository(), filter.ids().orElseThrow());
        }
        return new AllObjectsIterator(repo.getRepository(), refs);
    }

    private static Optional<byte[]> readContents(ObjectLoader loader)
    {
        // blobs larger than core.streamFileThreshold can't be loaded into memory at once
        return loader.isLarge() ? Optional.empty() : Optional.of(loader.getCachedBytes());
    }

    private static final class SelectedObjectsIterator
            extends AbstractIterator<Blob>
            implements RowIterator<Blob>
    {
        private final ObjectReader reader;
        private final Iterator<String> ids;

        private SelectedObjectsIterator(Repository repository, List<String> objectIds)
        {
            this.reader = repository.newObjectReader();
            this.ids = objectIds.iterator();
        }

        @Override
        protected Blob computeNext()
        {
            while (ids.hasNext()) {
                try {
                    ObjectId objectId = ObjectId.fromString(ids.next());
                    ObjectLoader loader = reader.open(objectId, OBJ_BLOB);
                    String name = objectId.getName();
                    return new Blob(name, Suppliers.memoize(() -> readContents(loader)));
                }
                catch (InvalidObjectIdException | MissingObjectException | IncorrectObjectTypeException _) {
                    // ids from filters don't have to exist or point to blobs, they just don't match any rows
                }
                catch (IOException e) {
                    throw new TrinoException(GIT_READ_ERROR, "Failed to read objects", e);
                }
            }
            return endOfData();
        }

        @Override
        public void close()
        {
            reader.close();
        }
    }

    private static final class AllObjectsIterator
            extends AbstractIterator<Blob>
            implements RowIterator<Blob>
    {
        private final ObjectWalk walk;
        private boolean commitsWalked;

        private AllObjectsIterator(Repository repository, List<Ref> refs)
        {
            walk = new ObjectWalk(repository);
            walk.setRetainBody(false);
            try {
                for (Ref ref : refs) {
                    if (ref.getObjectId() != null) {
                        // refs can point to annotated tags, and these, like any ref, to trees or blobs
                        walk.markStart(walk.peel(walk.parseAny(ref.getObjectId())));
                    }
                }
            }
            catch (IOException e) {
                walk.close();
                throw new TrinoException(GIT_READ_ERROR, "Failed to read refs", e);
            }
        }

        @Override
        protected Blob computeNext()
        {
            try {
                if (!commitsWalked) {
                    // an object walk returns trees and blobs only after all commits
                    while (walk.next() != null) {
                        // skip commits
                    }
                    commitsWalked = true;
                }
                RevObject object;
                do {
                    object = walk.nextObject();
                    if (object == null) {
                        return endOfData();
                    }
                }
                while (object.getType() != OBJ_BLOB);
                String name = object.getName();
                ObjectId id = object.copy();
                return new Blob(name, Suppliers.memoize(() -> readBlobContents(id, name)));
            }
            catch (IOException e) {
                throw new TrinoException(GIT_READ_ERROR, "Failed to read objects", e);
            }
        }

        private Optional<byte[]> readBlobContents(ObjectId objectId, String name)
        {
            try {
                return readContents(walk.getObjectReader().open(objectId, OBJ_BLOB));
            }
            catch (IOException e) {
                throw new TrinoException(GIT_READ_ERROR, "Failed to read object " + name, e);
            }
        }

        @Override
        public void close()
        {
            walk.close();
        }
    }
}
