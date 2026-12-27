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

import com.google.common.collect.AbstractIterator;
import com.google.common.collect.Maps;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.ConnectorPageSource;
import io.trino.spi.connector.DynamicFilter;
import io.trino.spi.connector.MemoryContext;
import org.eclipse.jgit.api.Git;
import org.eclipse.jgit.attributes.AttributesNodeProvider;
import org.eclipse.jgit.blame.BlameGenerator;
import org.eclipse.jgit.blame.BlameResult;
import org.eclipse.jgit.diff.RawText;
import org.eclipse.jgit.diff.RawTextComparator;
import org.eclipse.jgit.lib.AnyObjectId;
import org.eclipse.jgit.lib.BaseRepositoryBuilder;
import org.eclipse.jgit.lib.Constants;
import org.eclipse.jgit.lib.FileMode;
import org.eclipse.jgit.lib.ObjectDatabase;
import org.eclipse.jgit.lib.ObjectId;
import org.eclipse.jgit.lib.ObjectLoader;
import org.eclipse.jgit.lib.ObjectReader;
import org.eclipse.jgit.lib.PersonIdent;
import org.eclipse.jgit.lib.Ref;
import org.eclipse.jgit.lib.RefDatabase;
import org.eclipse.jgit.lib.Repository;
import org.eclipse.jgit.lib.StoredConfig;
import org.eclipse.jgit.revwalk.RevCommit;
import org.eclipse.jgit.revwalk.RevWalk;
import org.eclipse.jgit.treewalk.TreeWalk;
import org.eclipse.jgit.util.FS;

import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.atomic.AtomicLong;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.airlift.slice.SizeOf.instanceSize;
import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_SECONDS;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static pl.net.was.trino.git.ColumnValues.writeInt;
import static pl.net.was.trino.git.ColumnValues.writeString;
import static pl.net.was.trino.git.ColumnValues.writeTimestamp;
import static pl.net.was.trino.git.GitErrorCode.GIT_READ_ERROR;
import static pl.net.was.trino.git.TableColumn.column;

public class BlameTableFunctionReader
        implements GitTableReader<BlameTableFunctionReader.BlameRow>
{
    private static final long ESTIMATED_LINE_METADATA_BYTES = 128L;
    private static final long MIN_CUMULATIVE_BLOB_BUDGET_BYTES = 32L * 1024 * 1024;
    private static final long CUMULATIVE_BLOB_BUDGET_MULTIPLIER = 8L;

    static final List<TableColumn<BlameRow>> COLUMNS = List.of(
            column("line_number", INTEGER, "1-based line number in the target file", (row, out) -> writeInt(out, row.lineNumber())),
            column("commit_id", VARCHAR, "Commit id that last modified this line", (row, out) -> writeString(out, row.commitId())),
            column("original_path", VARCHAR, "Path of the file in the originating commit", (row, out) -> writeString(out, row.originalPath())),
            column("original_line_number", INTEGER, "1-based line number in the originating commit", (row, out) -> writeInt(out, row.originalLineNumber())),
            column("author_name", VARCHAR, "Author name of the originating commit", (row, out) -> writeString(out, row.author() != null ? row.author().getName() : null)),
            column("author_email", VARCHAR, "Author email of the originating commit", (row, out) -> writeString(out, row.author() != null ? row.author().getEmailAddress() : null)),
            column("author_time", TIMESTAMP_TZ_SECONDS, "Author timestamp of the originating commit", (row, out) -> writeTimestamp(out, row.author())),
            column("line_content", VARCHAR, "Text content of the line without trailing line ending", (row, out) -> writeString(out, row.lineContent())));

    private final GitTableFunctionSpec spec;
    private final long maxBlobBytes;

    public BlameTableFunctionReader(GitTableFunctionSpec spec, long maxBlobBytes)
    {
        this.spec = spec;
        this.maxBlobBytes = maxBlobBytes;
    }

    record BlameRow(
            int lineNumber,
            String commitId,
            String originalPath,
            int originalLineNumber,
            PersonIdent author,
            String lineContent) {}

    @Override
    public List<TableColumn<BlameRow>> getColumns()
    {
        return COLUMNS;
    }

    @Override
    public ConnectorPageSource createPageSource(
            List<GitColumnHandle> columnHandles,
            Git repo,
            List<Ref> refs,
            ScanFilter filter,
            DynamicFilter dynamicFilter,
            MemoryContext memoryContext)
    {
        Map<String, TableColumn<BlameRow>> columnsByName = Maps.uniqueIndex(getColumns(), column -> column.column().name());
        List<TableColumn<BlameRow>> selected = columnHandles.stream()
                .map(handle -> {
                    TableColumn<BlameRow> column = columnsByName.get(handle.columnName());
                    checkArgument(column != null, "Unknown column: %s", handle.columnName());
                    return column;
                })
                .collect(toImmutableList());
        RowIterator<BlameRow> rows = readWithMemoryContext(repo, filter, Optional.of(memoryContext));
        return new GitPageSource<>(
                rows,
                selected.stream().map(column -> column.column().type()).collect(toImmutableList()),
                selected.stream().map(TableColumn::writer).collect(toImmutableList()),
                dynamicFilter,
                memoryContext,
                filter.limit());
    }

    @Override
    public RowIterator<BlameRow> read(Git repo, List<Ref> refs, ScanFilter filter)
    {
        return readWithMemoryContext(repo, filter, Optional.empty());
    }

    private RowIterator<BlameRow> readWithMemoryContext(Git repo, ScanFilter filter, Optional<MemoryContext> memoryContext)
    {
        List<String> commitIds = filter.ids().orElse(List.of());
        if (commitIds.isEmpty()) {
            return RowIterator.empty();
        }
        String targetCommitId = commitIds.get(0);
        String path = spec.path().orElseThrow();
        Repository repository = repo.getRepository();
        long cumulativeBudget = computeCumulativeBudget(maxBlobBytes);
        try {
            ObjectId commitId = ObjectId.fromString(targetCommitId);
            long blobSize;
            long targetLineCount;
            try (RevWalk walk = new RevWalk(repository)) {
                walk.setRetainBody(false);
                RevCommit commit = walk.parseCommit(commitId);
                try (TreeWalk treeWalk = TreeWalk.forPath(repository, path, commit.getTree())) {
                    if (treeWalk == null) {
                        return RowIterator.empty();
                    }
                    FileMode mode = treeWalk.getFileMode(0);
                    if (mode == FileMode.TREE || mode == FileMode.GITLINK) {
                        return RowIterator.empty();
                    }
                    ObjectId blobId = treeWalk.getObjectId(0);
                    try (ObjectReader streamingReader = BlobInspector.newStreamingReader(repository)) {
                        blobSize = BlobInspector.getKnownBlobSize(streamingReader, blobId);
                        if (blobSize > maxBlobBytes) {
                            throw new TrinoException(
                                    GIT_READ_ERROR,
                                    "File '%s' size (%d bytes) exceeds git.max-blob-size (%d bytes) for blame".formatted(path, blobSize, maxBlobBytes));
                        }
                        if (BlobInspector.isBinary(streamingReader, blobId)) {
                            throw new TrinoException(NOT_SUPPORTED, "Cannot blame binary file '%s'".formatted(path));
                        }
                        targetLineCount = countLines(streamingReader, blobId);
                    }
                }
            }

            long estimatedLineMetadataBytes = targetLineCount > (Long.MAX_VALUE - blobSize) / ESTIMATED_LINE_METADATA_BYTES
                    ? Long.MAX_VALUE
                    : blobSize + targetLineCount * ESTIMATED_LINE_METADATA_BYTES;
            if (estimatedLineMetadataBytes > cumulativeBudget) {
                throw new TrinoException(
                        GIT_READ_ERROR,
                        "Blame result metadata for '%s' (%d lines, %d estimated bytes) exceeds blame memory budget (%d bytes)"
                                .formatted(path, targetLineCount, estimatedLineMetadataBytes, cumulativeBudget));
            }
            // Reserve target BlameResult line-metadata arrays before JGit allocates them inside BlameGenerator
            memoryContext.ifPresent(context -> context.setBytes(estimatedLineMetadataBytes));

            BoundedBlameRepository boundedRepo = new BoundedBlameRepository(
                    repository,
                    path,
                    maxBlobBytes,
                    cumulativeBudget,
                    estimatedLineMetadataBytes,
                    memoryContext);
            BlameResult result;
            try (BlameGenerator generator = new BlameGenerator(boundedRepo, path)) {
                generator.setFollowFileRenames(spec.followRenames());
                generator.setTextComparator(spec.ignoreWhitespace() ? RawTextComparator.WS_IGNORE_ALL : RawTextComparator.DEFAULT);
                generator.push(null, commitId);
                result = generator.computeBlameResult();
            }
            if (result == null) {
                memoryContext.ifPresent(context -> context.setBytes(0));
                return RowIterator.empty();
            }
            return new BlameIterator(result, blobSize, filter.limit());
        }
        catch (IOException e) {
            memoryContext.ifPresent(context -> context.setBytes(0));
            throw new TrinoException(GIT_READ_ERROR, "Failed to compute blame for '%s'".formatted(path), e);
        }
        catch (Throwable t) {
            memoryContext.ifPresent(context -> context.setBytes(0));
            throw t;
        }
    }

    private static long countLines(ObjectReader reader, ObjectId blobId)
            throws IOException
    {
        ObjectLoader loader = BlobInspector.openBlob(reader, blobId);
        byte[] buffer = new byte[8192];
        long lines = 0;
        boolean hasBytes = false;
        int lastByte = -1;
        try (InputStream in = loader.openStream()) {
            int read;
            while ((read = in.read(buffer)) != -1) {
                for (int i = 0; i < read; i++) {
                    if (buffer[i] == '\n') {
                        lines++;
                    }
                }
                if (read > 0) {
                    hasBytes = true;
                    lastByte = buffer[read - 1];
                }
            }
        }
        if (hasBytes && lastByte != '\n') {
            lines++;
        }
        return lines;
    }

    private static long computeCumulativeBudget(long maxBlobBytes)
    {
        long scaled = maxBlobBytes > Long.MAX_VALUE / CUMULATIVE_BLOB_BUDGET_MULTIPLIER
                ? Long.MAX_VALUE
                : maxBlobBytes * CUMULATIVE_BLOB_BUDGET_MULTIPLIER;
        return Math.max(scaled, MIN_CUMULATIVE_BLOB_BUDGET_BYTES);
    }

    /**
     * Wraps a {@link Repository} so every blob read by JGit's {@link BlameGenerator} and rename detector
     * is size-checked before inflation and charged to Trino's {@link MemoryContext}.
     */
    private static final class BoundedBlameRepository
            extends Repository
    {
        private final Repository delegate;
        private final String path;
        private final long maxBlobBytes;
        private final long maxCumulativeBytes;
        private final long baseReservedBytes;
        private final Optional<MemoryContext> memoryContext;
        private final AtomicLong cumulativeBytes = new AtomicLong();

        private BoundedBlameRepository(
                Repository delegate,
                String path,
                long maxBlobBytes,
                long maxCumulativeBytes,
                long baseReservedBytes,
                Optional<MemoryContext> memoryContext)
        {
            super(createBuilder(delegate));
            this.delegate = delegate;
            this.path = path;
            this.maxBlobBytes = maxBlobBytes;
            this.maxCumulativeBytes = maxCumulativeBytes;
            this.baseReservedBytes = baseReservedBytes;
            this.memoryContext = memoryContext;
        }

        private static BaseRepositoryBuilder<?, ?> createBuilder(Repository delegate)
        {
            BaseRepositoryBuilder<?, ?> builder = new BaseRepositoryBuilder<>()
                    .setBare()
                    .setFS(delegate.getFS());
            if (delegate.getDirectory() != null) {
                builder.setGitDir(delegate.getDirectory());
            }
            return builder;
        }

        @Override
        public ObjectReader newObjectReader()
        {
            return new BoundedBlobObjectReader(delegate.newObjectReader());
        }

        @Override
        public File getDirectory()
        {
            return delegate.getDirectory();
        }

        @Override
        public File getCommonDirectory()
        {
            return delegate.getCommonDirectory();
        }

        @Override
        public FS getFS()
        {
            return delegate.getFS();
        }

        @Override
        public boolean isBare()
        {
            return delegate.isBare();
        }

        @Override
        public void create(boolean bare)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public String getIdentifier()
        {
            return delegate.getIdentifier();
        }

        @Override
        public ObjectDatabase getObjectDatabase()
        {
            return delegate.getObjectDatabase();
        }

        @Override
        public RefDatabase getRefDatabase()
        {
            return delegate.getRefDatabase();
        }

        @Override
        public StoredConfig getConfig()
        {
            return delegate.getConfig();
        }

        @Override
        public AttributesNodeProvider createAttributesNodeProvider()
        {
            return delegate.createAttributesNodeProvider();
        }

        @Override
        public void scanForRepoChanges()
        {
            // read-only wrapper
        }

        @Override
        public void notifyIndexChanged(boolean internal)
        {
            // read-only wrapper
        }

        @Override
        protected void doClose()
        {
            // delegate repository is owned by GitRepositoryManager
        }

        private void chargeBlob(AnyObjectId objectId, long size)
        {
            if (size > maxBlobBytes) {
                throw new TrinoException(
                        GIT_READ_ERROR,
                        "Historical blob %s for blame on '%s' size (%d bytes) exceeds git.max-blob-size (%d bytes)"
                                .formatted(objectId.getName(), path, size, maxBlobBytes));
            }
            long blobTotal = cumulativeBytes.addAndGet(Math.max(0L, size));
            long reserved = blobTotal > Long.MAX_VALUE - baseReservedBytes ? Long.MAX_VALUE : baseReservedBytes + blobTotal;
            if (reserved > maxCumulativeBytes) {
                throw new TrinoException(
                        GIT_READ_ERROR,
                        "Blame on '%s' exceeded cumulative memory budget (%d bytes)"
                                .formatted(path, maxCumulativeBytes));
            }
            memoryContext.ifPresent(context -> context.setBytes(reserved));
        }

        private final class BoundedBlobObjectReader
                extends ObjectReader.Filter
        {
            private final ObjectReader delegateReader;

            private BoundedBlobObjectReader(ObjectReader delegateReader)
            {
                this.delegateReader = delegateReader;
            }

            @Override
            protected ObjectReader delegate()
            {
                return delegateReader;
            }

            @Override
            public ObjectReader newReader()
            {
                return new BoundedBlobObjectReader(delegateReader.newReader());
            }

            @Override
            public ObjectLoader open(AnyObjectId objectId)
                    throws IOException
            {
                ObjectLoader loader = delegateReader.open(objectId);
                if (loader.getType() == Constants.OBJ_BLOB) {
                    chargeBlob(objectId, loader.getSize());
                }
                return loader;
            }

            @Override
            public ObjectLoader open(AnyObjectId objectId, int typeHint)
                    throws IOException
            {
                if (typeHint == Constants.OBJ_BLOB) {
                    long size = delegateReader.getObjectSize(objectId, Constants.OBJ_BLOB);
                    chargeBlob(objectId, size);
                }
                ObjectLoader loader = delegateReader.open(objectId, typeHint);
                if (typeHint != Constants.OBJ_BLOB && loader.getType() == Constants.OBJ_BLOB) {
                    chargeBlob(objectId, loader.getSize());
                }
                return loader;
            }
        }
    }

    private static final class BlameIterator
            extends AbstractIterator<BlameRow>
            implements RowIterator<BlameRow>
    {
        private static final int INSTANCE_SIZE = instanceSize(BlameIterator.class);

        private BlameResult result;
        private RawText contents;
        private final int lineCount;
        private final long retainedBytes;
        private int index;

        private BlameIterator(BlameResult result, long blobSize, OptionalLong limit)
        {
            this.result = result;
            this.contents = result.getResultContents();
            int totalLines = contents != null ? contents.size() : 0;
            this.lineCount = limit.isPresent() ? (int) Math.min(totalLines, Math.max(0L, limit.orElseThrow())) : totalLines;
            this.retainedBytes = INSTANCE_SIZE + blobSize + (long) totalLines * ESTIMATED_LINE_METADATA_BYTES;
        }

        @Override
        protected BlameRow computeNext()
        {
            if (result == null || contents == null || index >= lineCount) {
                return endOfData();
            }
            int i = index++;
            RevCommit sourceCommit = result.getSourceCommit(i);
            String commitId = sourceCommit != null ? sourceCommit.getName() : null;
            PersonIdent author = result.getSourceAuthor(i);
            if (author == null && sourceCommit != null) {
                author = sourceCommit.getAuthorIdent();
            }
            String originalPath = result.getSourcePath(i);
            int originalLine = result.getSourceLine(i) + 1;
            String lineContent = stripTrailingCr(contents.getString(i));
            return new BlameRow(i + 1, commitId, originalPath, originalLine, author, lineContent);
        }

        private static String stripTrailingCr(String line)
        {
            if (!line.isEmpty() && line.charAt(line.length() - 1) == '\r') {
                return line.substring(0, line.length() - 1);
            }
            return line;
        }

        @Override
        public long getRetainedSizeInBytes()
        {
            return result == null ? INSTANCE_SIZE : retainedBytes;
        }

        @Override
        public void close()
        {
            if (result != null) {
                result.discardResultContents();
                result = null;
            }
            contents = null;
        }
    }
}
