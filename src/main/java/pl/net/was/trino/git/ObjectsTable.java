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

import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static org.eclipse.jgit.lib.Constants.OBJ_BLOB;
import static pl.net.was.trino.git.ColumnValues.writeBigint;
import static pl.net.was.trino.git.ColumnValues.writeBoolean;
import static pl.net.was.trino.git.ColumnValues.writeBytes;
import static pl.net.was.trino.git.ColumnValues.writeOptionalInt;
import static pl.net.was.trino.git.ColumnValues.writeOptionalString;
import static pl.net.was.trino.git.ColumnValues.writeString;
import static pl.net.was.trino.git.GitErrorCode.GIT_READ_ERROR;
import static pl.net.was.trino.git.TableColumn.column;

public class ObjectsTable
        implements GitTableReader<ObjectsTable.Blob>
{
    private static final long DEFAULT_MAX_BLOB_BYTES = 10L * 1024 * 1024;

    private static final List<TableColumn<Blob>> COLUMNS = List.of(
            column("object_id", VARCHAR, "Blob id", (blob, out) -> writeString(out, blob.objectId())),
            column("contents", VARBINARY, "File contents, NULL for blobs too large to load, over 50 MB by default", (blob, out) -> writeBytes(out, blob.contents().get())),
            column("size", BIGINT, "Uncompressed blob size in bytes", (blob, out) -> writeBigint(out, blob.size().get())),
            column("is_binary", BOOLEAN, "Whether the blob appears binary based on an 8 KB header probe", (blob, out) -> writeBoolean(out, blob.isBinary().get())),
            column("line_count", INTEGER, "Number of lines in a text blob, NULL for binary blobs", (blob, out) -> writeOptionalInt(out, blob.lineCount().get())),
            column("text", VARCHAR, "UTF-8 decoded text contents, NULL for binary blobs or blobs exceeding git.max-blob-size", (blob, out) -> writeOptionalString(out, blob.text().get())));

    private final long maxBlobBytes;

    public ObjectsTable()
    {
        this(DEFAULT_MAX_BLOB_BYTES);
    }

    public ObjectsTable(long maxBlobBytes)
    {
        this.maxBlobBytes = maxBlobBytes;
    }

    record Blob(
            String objectId,
            Supplier<Optional<byte[]>> contents,
            Supplier<Long> size,
            Supplier<Boolean> isBinary,
            Supplier<Optional<Integer>> lineCount,
            Supplier<Optional<String>> text) {}

    @Override
    public List<TableColumn<Blob>> getColumns()
    {
        return COLUMNS;
    }

    @Override
    public RowIterator<Blob> read(Git repo, List<Ref> refs, ScanFilter filter)
    {
        if (filter.ids().isPresent()) {
            return new SelectedObjectsIterator(repo.getRepository(), filter.ids().orElseThrow(), maxBlobBytes);
        }
        return new AllObjectsIterator(repo.getRepository(), refs, maxBlobBytes);
    }

    private static Blob createBlob(
            ObjectReader streamingReader,
            ObjectReader contentReader,
            ObjectId id,
            Optional<Long> precomputedSize,
            long maxBlobBytes)
    {
        String name = id.getName();
        Supplier<Long> size = precomputedSize.<Supplier<Long>>map(value -> () -> value)
                .orElseGet(() -> Suppliers.memoize(() -> readSize(streamingReader, id, name)));
        Supplier<Boolean> isBinary = Suppliers.memoize(() -> readIsBinary(streamingReader, id, name));
        Supplier<Optional<byte[]>> contents = Suppliers.memoize(() -> readContents(contentReader, id, name));
        Supplier<Optional<Integer>> lineCount = Suppliers.memoize(() -> readLineCount(streamingReader, id, name, isBinary.get(), size.get()));
        Supplier<Optional<String>> text = Suppliers.memoize(() -> readText(contentReader, id, name, size.get(), isBinary, maxBlobBytes));
        return new Blob(name, contents, size, isBinary, lineCount, text);
    }

    private static long readSize(ObjectReader streamingReader, ObjectId objectId, String name)
    {
        try {
            return BlobInspector.getKnownBlobSize(streamingReader, objectId);
        }
        catch (IOException e) {
            throw new TrinoException(GIT_READ_ERROR, "Failed to read object size " + name, e);
        }
    }

    private static boolean readIsBinary(ObjectReader streamingReader, ObjectId objectId, String name)
    {
        try {
            return BlobInspector.isBinary(streamingReader, objectId);
        }
        catch (IOException e) {
            throw new TrinoException(GIT_READ_ERROR, "Failed to inspect object " + name, e);
        }
    }

    private static Optional<byte[]> readContents(ObjectReader contentReader, ObjectId objectId, String name)
    {
        try {
            return BlobInspector.readContents(contentReader, objectId, Optional.empty());
        }
        catch (IOException e) {
            throw new TrinoException(GIT_READ_ERROR, "Failed to read object " + name, e);
        }
    }

    private static Optional<Integer> readLineCount(ObjectReader streamingReader, ObjectId objectId, String name, boolean isBinary, long size)
    {
        try {
            return BlobInspector.countLines(streamingReader, objectId, isBinary, size);
        }
        catch (IOException e) {
            throw new TrinoException(GIT_READ_ERROR, "Failed to count lines in object " + name, e);
        }
    }

    private static Optional<String> readText(
            ObjectReader contentReader,
            ObjectId objectId,
            String name,
            long size,
            Supplier<Boolean> isBinary,
            long maxBlobBytes)
    {
        // check size before probing isBinary so oversized blobs skip decompression entirely
        if (size > maxBlobBytes) {
            return Optional.empty();
        }
        try {
            return BlobInspector.readText(contentReader, objectId, isBinary.get(), size, maxBlobBytes);
        }
        catch (IOException e) {
            throw new TrinoException(GIT_READ_ERROR, "Failed to read text of object " + name, e);
        }
    }

    private static final class SelectedObjectsIterator
            extends AbstractIterator<Blob>
            implements RowIterator<Blob>
    {
        private final ObjectReader streamingReader;
        private final ObjectReader contentReader;
        private final Iterator<String> ids;
        private final long maxBlobBytes;

        private SelectedObjectsIterator(Repository repository, List<String> objectIds, long maxBlobBytes)
        {
            this.streamingReader = BlobInspector.newStreamingReader(repository);
            ObjectReader reader;
            try {
                reader = repository.newObjectReader();
            }
            catch (Throwable t) {
                streamingReader.close();
                throw t;
            }
            this.contentReader = reader;
            this.ids = objectIds.iterator();
            this.maxBlobBytes = maxBlobBytes;
        }

        @Override
        protected Blob computeNext()
        {
            while (ids.hasNext()) {
                try {
                    ObjectId objectId = ObjectId.fromString(ids.next());
                    // streamingReader has streamFileThreshold=0 so open() checks OBJ_BLOB type and size without inflating
                    ObjectLoader loader = BlobInspector.openBlob(streamingReader, objectId);
                    return createBlob(streamingReader, contentReader, objectId, Optional.of(loader.getSize()), maxBlobBytes);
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
            try {
                contentReader.close();
            }
            finally {
                streamingReader.close();
            }
        }
    }

    private static final class AllObjectsIterator
            extends AbstractIterator<Blob>
            implements RowIterator<Blob>
    {
        private final ObjectWalk walk;
        private final ObjectReader streamingReader;
        private final ObjectReader contentReader;
        private final long maxBlobBytes;
        private boolean commitsWalked;

        private AllObjectsIterator(Repository repository, List<Ref> refs, long maxBlobBytes)
        {
            this.walk = new ObjectWalk(repository);
            this.walk.setRetainBody(false);
            ObjectReader streaming = null;
            ObjectReader content = null;
            try {
                streaming = BlobInspector.newStreamingReader(repository);
                content = repository.newObjectReader();
                for (Ref ref : refs) {
                    if (ref.getObjectId() != null) {
                        // refs can point to annotated tags, and these, like any ref, to trees or blobs
                        walk.markStart(walk.peel(walk.parseAny(ref.getObjectId())));
                    }
                }
            }
            catch (Throwable t) {
                closeQuietly(content, streaming, walk);
                if (t instanceof IOException e) {
                    throw new TrinoException(GIT_READ_ERROR, "Failed to read refs", e);
                }
                throw (RuntimeException) t;
            }
            this.streamingReader = streaming;
            this.contentReader = content;
            this.maxBlobBytes = maxBlobBytes;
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
                return createBlob(streamingReader, contentReader, object.copy(), Optional.empty(), maxBlobBytes);
            }
            catch (IOException e) {
                throw new TrinoException(GIT_READ_ERROR, "Failed to read objects", e);
            }
        }

        @Override
        public void close()
        {
            closeQuietly(contentReader, streamingReader, walk);
        }

        private static void closeQuietly(ObjectReader content, ObjectReader streaming, ObjectWalk walk)
        {
            try {
                if (content != null) {
                    content.close();
                }
            }
            finally {
                try {
                    if (streaming != null) {
                        streaming.close();
                    }
                }
                finally {
                    walk.close();
                }
            }
        }
    }
}
