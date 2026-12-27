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
import io.trino.spi.type.MapType;
import io.trino.spi.type.TypeManager;
import org.eclipse.jgit.api.Git;
import org.eclipse.jgit.lib.FileMode;
import org.eclipse.jgit.lib.ObjectId;
import org.eclipse.jgit.lib.ObjectReader;
import org.eclipse.jgit.lib.Ref;

import java.io.IOException;
import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.function.Supplier;

import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static java.util.Objects.requireNonNull;
import static pl.net.was.trino.git.ColumnValues.writeInt;
import static pl.net.was.trino.git.ColumnValues.writeOptionalBigint;
import static pl.net.was.trino.git.ColumnValues.writeOptionalBoolean;
import static pl.net.was.trino.git.ColumnValues.writeSlice;
import static pl.net.was.trino.git.ColumnValues.writeString;
import static pl.net.was.trino.git.ColumnValues.writeVarcharMap;
import static pl.net.was.trino.git.GitErrorCode.GIT_READ_ERROR;
import static pl.net.was.trino.git.TableColumn.column;

public class TreeTableFunctionReader
        implements GitTableReader<TreeTableFunctionReader.TreeSnapshotRow>
{
    private final TreesTable treesTable;
    private final GitTableFunctionSpec spec;
    private final List<TableColumn<TreeSnapshotRow>> columns;

    public TreeTableFunctionReader(TypeManager typeManager, GitTableFunctionSpec spec)
    {
        requireNonNull(typeManager, "typeManager is null");
        this.treesTable = new TreesTable(typeManager);
        this.spec = requireNonNull(spec, "spec is null");
        this.columns = buildColumns(typeManager);
    }

    static List<TableColumn<TreeSnapshotRow>> buildColumns(TypeManager typeManager)
    {
        MapType attributesType = new MapType(VARCHAR, VARCHAR, typeManager.getTypeOperators());
        return List.of(
                column("path", VARCHAR, "Full path in the tree", (row, out) -> writeString(out, row.entry().pathName())),
                column("file_name", VARCHAR, "Entry name", (row, out) -> writeSlice(out, row.entry().fileName())),
                column("file_mode", VARCHAR, "One of directory, file, executable, symlink, submodule", (row, out) -> writeSlice(out, TreesTable.formatFileMode(row.entry().fileMode()))),
                column("mode", VARCHAR, "Raw mode in octal, like 100644 or 040000", (row, out) -> writeSlice(out, TreesTable.formatMode(row.entry().mode()))),
                column("object_id", VARCHAR, "Id of the tree, blob, or submodule commit", (row, out) -> writeSlice(out, row.entry().objectId())),
                column("size", BIGINT, "Uncompressed blob size in bytes, NULL for directories and submodules", (row, out) -> writeOptionalBigint(out, row.size().get())),
                column("is_binary", BOOLEAN, "Whether the blob appears binary, NULL for directories and submodules", (row, out) -> writeOptionalBoolean(out, row.isBinary().get())),
                column("attributes", attributesType, "Git attributes from .gitattributes", (row, out) -> writeVarcharMap(out, row.entry().attributes().get())),
                column("depth", INTEGER, "Number of parent directories of the entry", (row, out) -> writeInt(out, row.entry().depth())));
    }

    record TreeSnapshotRow(
            TreesTable.TreeEntry entry,
            Supplier<OptionalLong> size,
            Supplier<Optional<Boolean>> isBinary) {}

    @Override
    public List<TableColumn<TreeSnapshotRow>> getColumns()
    {
        return columns;
    }

    @Override
    public RowIterator<TreeSnapshotRow> read(Git repo, List<Ref> refs, ScanFilter filter)
    {
        if (filter.ids().map(List::isEmpty).orElse(true)) {
            return RowIterator.empty();
        }
        PrefixIntersection effectivePrefix = intersectPrefixes(spec.path(), filter.pathPrefix());
        if (effectivePrefix.disjoint()) {
            return RowIterator.empty();
        }
        OptionalInt effectiveMaxDepth = filter.maxDepth();
        if (!spec.recursive()) {
            int shallowDepth = spec.path().map(TreeTableFunctionReader::pathDepth).orElse(0);
            effectiveMaxDepth = effectiveMaxDepth.isPresent()
                    ? OptionalInt.of(Math.min(effectiveMaxDepth.orElseThrow(), shallowDepth))
                    : OptionalInt.of(shallowDepth);
        }
        ScanFilter treeFilter = ScanFilter.builder()
                .setIds(filter.ids())
                .setPaths(filter.paths())
                .setPathPrefix(effectivePrefix.prefix())
                .setMaxDepth(effectiveMaxDepth)
                .setLimit(filter.limit())
                .build();

        RowIterator<TreesTable.TreeEntry> treeIterator = treesTable.read(repo, refs, treeFilter);
        ObjectReader streamingReader;
        try {
            streamingReader = BlobInspector.newStreamingReader(repo.getRepository());
        }
        catch (Throwable t) {
            treeIterator.close();
            throw t;
        }
        return new TreeSnapshotIterator(treeIterator, streamingReader, spec.path().map(prefix -> prefix + "/"), filter.limit());
    }

    private static int pathDepth(String prefix)
    {
        int depth = 1;
        for (int i = 0; i < prefix.length(); i++) {
            if (prefix.charAt(i) == '/') {
                depth++;
            }
        }
        return depth;
    }

    private record PrefixIntersection(boolean disjoint, Optional<String> prefix)
    {
        static final PrefixIntersection DISJOINT = new PrefixIntersection(true, Optional.empty());

        static PrefixIntersection matching(Optional<String> prefix)
        {
            return new PrefixIntersection(false, prefix);
        }
    }

    private static PrefixIntersection intersectPrefixes(Optional<String> first, Optional<String> second)
    {
        if (first.isEmpty()) {
            return PrefixIntersection.matching(second);
        }
        if (second.isEmpty()) {
            return PrefixIntersection.matching(first);
        }
        String a = first.orElseThrow();
        String b = second.orElseThrow();
        if (a.equals(b) || a.startsWith(b + "/")) {
            return PrefixIntersection.matching(Optional.of(a));
        }
        if (b.startsWith(a + "/")) {
            return PrefixIntersection.matching(Optional.of(b));
        }
        return PrefixIntersection.DISJOINT;
    }

    private static final class TreeSnapshotIterator
            extends AbstractIterator<TreeSnapshotRow>
            implements RowIterator<TreeSnapshotRow>
    {
        private final RowIterator<TreesTable.TreeEntry> entries;
        private final ObjectReader streamingReader;
        private final Optional<String> requiredPrefixWithSlash;
        private final OptionalLong limit;
        private long emitted;

        private TreeSnapshotIterator(
                RowIterator<TreesTable.TreeEntry> entries,
                ObjectReader streamingReader,
                Optional<String> requiredPrefixWithSlash,
                OptionalLong limit)
        {
            this.entries = entries;
            this.streamingReader = streamingReader;
            this.requiredPrefixWithSlash = requiredPrefixWithSlash;
            this.limit = limit;
        }

        @Override
        protected TreeSnapshotRow computeNext()
        {
            if (limit.isPresent() && emitted >= limit.orElseThrow()) {
                return endOfData();
            }
            while (entries.hasNext()) {
                TreesTable.TreeEntry entry = entries.next();
                if (requiredPrefixWithSlash.isPresent() && !entry.pathName().startsWith(requiredPrefixWithSlash.orElseThrow())) {
                    continue;
                }
                emitted++;
                if (entry.fileMode() == FileMode.TREE || entry.fileMode() == FileMode.GITLINK) {
                    return new TreeSnapshotRow(entry, OptionalLong::empty, Optional::empty);
                }
                String idText = entry.objectId().toStringUtf8();
                ObjectId blobId = ObjectId.fromString(idText);
                Supplier<OptionalLong> size = Suppliers.memoize(() -> readSize(blobId, idText));
                Supplier<Optional<Boolean>> isBinary = Suppliers.memoize(() -> readIsBinary(blobId, idText));
                return new TreeSnapshotRow(entry, size, isBinary);
            }
            return endOfData();
        }

        private OptionalLong readSize(ObjectId blobId, String name)
        {
            try {
                return OptionalLong.of(BlobInspector.getKnownBlobSize(streamingReader, blobId));
            }
            catch (IOException e) {
                throw new TrinoException(GIT_READ_ERROR, "Failed to read blob size for " + name, e);
            }
        }

        private Optional<Boolean> readIsBinary(ObjectId blobId, String name)
        {
            try {
                return Optional.of(BlobInspector.isBinary(streamingReader, blobId));
            }
            catch (IOException e) {
                throw new TrinoException(GIT_READ_ERROR, "Failed to inspect blob " + name, e);
            }
        }

        @Override
        public long getRetainedSizeInBytes()
        {
            return entries.getRetainedSizeInBytes();
        }

        @Override
        public void close()
        {
            try {
                streamingReader.close();
            }
            finally {
                entries.close();
            }
        }
    }
}
