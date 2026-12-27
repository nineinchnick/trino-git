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

import io.trino.spi.Page;
import io.trino.spi.PageBuilder;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.connector.ConnectorPageSource;
import io.trino.spi.connector.DynamicFilter;
import io.trino.spi.connector.MemoryContext;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.type.Type;

import java.util.List;
import java.util.OptionalLong;
import java.util.function.BiConsumer;

import static java.util.Objects.requireNonNull;

public class GitPageSource<T>
        implements ConnectorPageSource
{
    private static final int MAX_ROWS_PER_PAGE = 4096;

    private final RowIterator<T> rows;
    private final List<BiConsumer<T, BlockBuilder>> writers;
    private final DynamicFilter dynamicFilter;
    private final MemoryContext memoryContext;
    private final OptionalLong limit;
    private final PageBuilder pageBuilder;
    private boolean finished;
    private boolean closed;
    private long lastRowRetainedBytes;
    private long completedBytes;
    private long completedPositions;
    private long readTimeNanos;

    public GitPageSource(RowIterator<T> rows, List<Type> types, List<BiConsumer<T, BlockBuilder>> writers, DynamicFilter dynamicFilter, MemoryContext memoryContext)
    {
        this(rows, types, writers, dynamicFilter, memoryContext, OptionalLong.empty());
    }

    public GitPageSource(RowIterator<T> rows, List<Type> types, List<BiConsumer<T, BlockBuilder>> writers, DynamicFilter dynamicFilter, MemoryContext memoryContext, OptionalLong limit)
    {
        this.rows = requireNonNull(rows, "rows is null");
        this.writers = List.copyOf(requireNonNull(writers, "writers is null"));
        this.dynamicFilter = requireNonNull(dynamicFilter, "dynamicFilter is null");
        this.memoryContext = requireNonNull(memoryContext, "memoryContext is null");
        this.limit = requireNonNull(limit, "limit is null");
        this.pageBuilder = new PageBuilder(List.copyOf(requireNonNull(types, "types is null")));
        try {
            this.lastRowRetainedBytes = rows.getRetainedSizeInBytes();
            this.memoryContext.setBytes(pageBuilder.getRetainedSizeInBytes() + lastRowRetainedBytes);
        }
        catch (Throwable t) {
            try {
                closeRows();
            }
            catch (Throwable closeFailure) {
                t.addSuppressed(closeFailure);
            }
            throw t;
        }
    }

    @Override
    public long getCompletedBytes()
    {
        return completedBytes;
    }

    @Override
    public OptionalLong getCompletedPositions()
    {
        return OptionalLong.of(completedPositions);
    }

    @Override
    public long getReadTimeNanos()
    {
        return readTimeNanos;
    }

    @Override
    public boolean isFinished()
    {
        return finished;
    }

    @Override
    public SourcePage getNextSourcePage()
    {
        if (finished) {
            return null;
        }
        if (dynamicFilter.getCurrentPredicate().isNone()
                || (limit.isPresent() && completedPositions >= limit.orElseThrow())) {
            finishAndCloseRows();
            return null;
        }
        long remaining = limit.isPresent() ? limit.orElseThrow() - completedPositions : MAX_ROWS_PER_PAGE;
        int maxRows = (int) Math.min(MAX_ROWS_PER_PAGE, remaining);
        long startNanos = System.nanoTime();
        try {
            while (!pageBuilder.isFull() && pageBuilder.getPositionCount() < maxRows && rows.hasNext()) {
                T row = rows.next();
                pageBuilder.declarePosition();
                for (int channel = 0; channel < writers.size(); channel++) {
                    writers.get(channel).accept(row, pageBuilder.getBlockBuilder(channel));
                }
                long rowRetainedBytes = rows.getRetainedSizeInBytes();
                if (rowRetainedBytes != lastRowRetainedBytes) {
                    lastRowRetainedBytes = rowRetainedBytes;
                    memoryContext.setBytes(pageBuilder.getRetainedSizeInBytes() + rowRetainedBytes);
                }
            }
        }
        finally {
            readTimeNanos += System.nanoTime() - startNanos;
        }
        if (pageBuilder.isEmpty()) {
            finishAndCloseRows();
            return null;
        }
        Page page = pageBuilder.build();
        pageBuilder.reset();
        lastRowRetainedBytes = rows.getRetainedSizeInBytes();
        memoryContext.setBytes(pageBuilder.getRetainedSizeInBytes() + lastRowRetainedBytes);
        completedBytes += page.getSizeInBytes();
        completedPositions += page.getPositionCount();
        return SourcePage.create(page);
    }

    @Override
    public void close()
    {
        finished = true;
        try {
            memoryContext.setBytes(0);
        }
        finally {
            closeRows();
        }
    }

    private void finishAndCloseRows()
    {
        finished = true;
        try {
            closeRows();
        }
        finally {
            memoryContext.setBytes(0);
        }
    }

    private void closeRows()
    {
        if (!closed) {
            closed = true;
            rows.close();
        }
    }
}
