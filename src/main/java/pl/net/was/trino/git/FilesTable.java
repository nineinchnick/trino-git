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
import io.trino.spi.block.RowBlockBuilder;
import io.trino.spi.type.MapType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.TypeManager;
import org.eclipse.jgit.api.Git;
import org.eclipse.jgit.lib.FileMode;
import org.eclipse.jgit.lib.ObjectId;
import org.eclipse.jgit.lib.ObjectReader;
import org.eclipse.jgit.lib.Ref;

import java.io.IOException;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.function.Supplier;

import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static java.util.Objects.requireNonNull;
import static pl.net.was.trino.git.ColumnValues.writeBytes;
import static pl.net.was.trino.git.ColumnValues.writeInt;
import static pl.net.was.trino.git.ColumnValues.writeOptionalBigint;
import static pl.net.was.trino.git.ColumnValues.writeOptionalBoolean;
import static pl.net.was.trino.git.ColumnValues.writeOptionalString;
import static pl.net.was.trino.git.ColumnValues.writeSlice;
import static pl.net.was.trino.git.ColumnValues.writeString;
import static pl.net.was.trino.git.ColumnValues.writeVarcharMap;
import static pl.net.was.trino.git.GitErrorCode.GIT_READ_ERROR;
import static pl.net.was.trino.git.TableColumn.column;

/**
 * Snapshot of files at a single commit (default HEAD, or resolved via SQL time-travel FOR VERSION / TIMESTAMP AS OF).
 */
public class FilesTable
        implements GitTableReader<FilesTable.FileRow>
{
    static final RowType MERGE_ROW_ID_TYPE = RowType.from(List.of(
            RowType.field("path", VARCHAR),
            RowType.field("object_id", VARCHAR),
            RowType.field("mode", VARCHAR),
            RowType.field("raw_path", VARBINARY)));

    private static final TableColumn<FileRow> MERGE_ROW_ID_COLUMN = column(
            MERGE_ROW_ID_COLUMN_NAME,
            MERGE_ROW_ID_TYPE,
            "Merge row identity",
            (row, out) -> ((RowBlockBuilder) out).buildEntry(fieldBuilders -> {
                writeString(fieldBuilders.get(0), row.entry().pathName());
                writeSlice(fieldBuilders.get(1), row.entry().objectId());
                writeSlice(fieldBuilders.get(2), TreesTable.formatMode(row.entry().mode()));
                VARBINARY.writeSlice(fieldBuilders.get(3), row.entry().rawPath());
            }));

    private final TreesTable treesTable;
    private final long maxBlobBytes;
    private final List<TableColumn<FileRow>> columns;

    public FilesTable(TypeManager typeManager, long maxBlobBytes)
    {
        requireNonNull(typeManager, "typeManager is null");
        this.treesTable = new TreesTable(typeManager);
        this.maxBlobBytes = maxBlobBytes;
        MapType attributesType = new MapType(VARCHAR, VARCHAR, typeManager.getTypeOperators());
        this.columns = List.of(
                column("path", VARCHAR, "Full file path", (row, out) -> writeString(out, row.entry().pathName())),
                column("file_name", VARCHAR, "File name", (row, out) -> writeSlice(out, row.entry().fileName())),
                column("directory", VARCHAR, "Parent directory path, empty string for root files", (row, out) -> writeString(out, parentDirectory(row.entry().pathName()))),
                column("file_mode", VARCHAR, "One of file, executable, symlink, submodule", (row, out) -> writeSlice(out, TreesTable.formatFileMode(row.entry().fileMode()))),
                column("mode", VARCHAR, "Raw file mode in octal, like 100644", (row, out) -> writeSlice(out, TreesTable.formatMode(row.entry().mode()))),
                column("object_id", VARCHAR, "Id of the blob or submodule commit", (row, out) -> writeSlice(out, row.entry().objectId())),
                column("size", BIGINT, "Uncompressed blob size in bytes, NULL for submodules", (row, out) -> writeOptionalBigint(out, row.size().get())),
                column("is_binary", BOOLEAN, "Whether the blob appears binary, NULL for submodules", (row, out) -> writeOptionalBoolean(out, row.isBinary().get())),
                column("contents", VARBINARY, "Raw file bytes, NULL for submodules or blobs exceeding git.max-blob-size", (row, out) -> writeBytes(out, row.contents().get())),
                column("text", VARCHAR, "UTF-8 decoded text contents, NULL for submodules, binary blobs, or blobs exceeding git.max-blob-size", (row, out) -> writeOptionalString(out, row.text().get())),
                column("attributes", attributesType, "Git attributes from .gitattributes", (row, out) -> writeVarcharMap(out, row.entry().attributes().get())),
                column("depth", INTEGER, "Number of parent directories of the file", (row, out) -> writeInt(out, row.entry().depth())));
    }

    record FileRow(
            TreesTable.TreeEntry entry,
            Supplier<OptionalLong> size,
            Supplier<Optional<Boolean>> isBinary,
            Supplier<Optional<byte[]>> contents,
            Supplier<Optional<String>> text) {}

    @Override
    public List<TableColumn<FileRow>> getColumns()
    {
        return columns;
    }

    @Override
    public Optional<TableColumn<FileRow>> getMergeRowIdColumn()
    {
        return Optional.of(MERGE_ROW_ID_COLUMN);
    }

    @Override
    public RowIterator<FileRow> read(Git repo, List<Ref> refs, ScanFilter filter)
    {
        RowIterator<TreesTable.TreeEntry> treeIterator = treesTable.read(repo, refs, filter);
        ObjectReader streamingReader = null;
        ObjectReader contentReader = null;
        try {
            streamingReader = BlobInspector.newStreamingReader(repo.getRepository());
            contentReader = repo.getRepository().newObjectReader();
        }
        catch (Throwable t) {
            if (contentReader != null) {
                contentReader.close();
            }
            if (streamingReader != null) {
                streamingReader.close();
            }
            treeIterator.close();
            throw t;
        }
        return new FilesIterator(treeIterator, streamingReader, contentReader, maxBlobBytes);
    }

    private static String parentDirectory(String path)
    {
        int lastSlash = path.lastIndexOf('/');
        return lastSlash < 0 ? "" : path.substring(0, lastSlash);
    }

    private static final class FilesIterator
            extends AbstractIterator<FileRow>
            implements RowIterator<FileRow>
    {
        private final RowIterator<TreesTable.TreeEntry> treeEntries;
        private final ObjectReader streamingReader;
        private final ObjectReader contentReader;
        private final long maxBlobBytes;

        private FilesIterator(
                RowIterator<TreesTable.TreeEntry> treeEntries,
                ObjectReader streamingReader,
                ObjectReader contentReader,
                long maxBlobBytes)
        {
            this.treeEntries = treeEntries;
            this.streamingReader = streamingReader;
            this.contentReader = contentReader;
            this.maxBlobBytes = maxBlobBytes;
        }

        @Override
        protected FileRow computeNext()
        {
            while (treeEntries.hasNext()) {
                TreesTable.TreeEntry entry = treeEntries.next();
                if (entry.fileMode() == FileMode.TREE) {
                    continue;
                }
                if (entry.fileMode() == FileMode.GITLINK) {
                    return new FileRow(entry, OptionalLong::empty, Optional::empty, Optional::empty, Optional::empty);
                }
                String objectIdText = entry.objectId().toStringUtf8();
                ObjectId blobId = ObjectId.fromString(objectIdText);
                Supplier<OptionalLong> size = Suppliers.memoize(() -> readSize(blobId, objectIdText));
                Supplier<Optional<Boolean>> isBinary = Suppliers.memoize(() -> readIsBinary(blobId, objectIdText));
                Supplier<Optional<byte[]>> contents = Suppliers.memoize(() -> readContents(blobId, objectIdText));
                Supplier<Optional<String>> text = Suppliers.memoize(() -> readText(blobId, objectIdText, size.get(), isBinary));
                return new FileRow(entry, size, isBinary, contents, text);
            }
            return endOfData();
        }

        private OptionalLong readSize(ObjectId blobId, String name)
        {
            try {
                return OptionalLong.of(BlobInspector.getKnownBlobSize(streamingReader, blobId));
            }
            catch (IOException e) {
                throw new TrinoException(GIT_READ_ERROR, "Failed to read file size for " + name, e);
            }
        }

        private Optional<Boolean> readIsBinary(ObjectId blobId, String name)
        {
            try {
                return Optional.of(BlobInspector.isBinary(streamingReader, blobId));
            }
            catch (IOException e) {
                throw new TrinoException(GIT_READ_ERROR, "Failed to inspect file " + name, e);
            }
        }

        private Optional<byte[]> readContents(ObjectId blobId, String name)
        {
            try {
                return BlobInspector.readContents(contentReader, blobId, Optional.of(maxBlobBytes));
            }
            catch (IOException e) {
                throw new TrinoException(GIT_READ_ERROR, "Failed to read file contents for " + name, e);
            }
        }

        private Optional<String> readText(ObjectId blobId, String name, OptionalLong size, Supplier<Optional<Boolean>> isBinary)
        {
            if (size.isEmpty() || size.orElseThrow() > maxBlobBytes) {
                return Optional.empty();
            }
            Optional<Boolean> binary = isBinary.get();
            if (binary.isEmpty()) {
                return Optional.empty();
            }
            try {
                return BlobInspector.readText(contentReader, blobId, binary.orElseThrow(), size.orElseThrow(), maxBlobBytes);
            }
            catch (IOException e) {
                throw new TrinoException(GIT_READ_ERROR, "Failed to read file text for " + name, e);
            }
        }

        @Override
        public long getRetainedSizeInBytes()
        {
            return treeEntries.getRetainedSizeInBytes();
        }

        @Override
        public void close()
        {
            try {
                contentReader.close();
            }
            finally {
                try {
                    streamingReader.close();
                }
                finally {
                    treeEntries.close();
                }
            }
        }
    }
}
