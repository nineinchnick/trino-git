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
import io.trino.spi.TrinoException;
import org.eclipse.jgit.api.Git;
import org.eclipse.jgit.lib.PersonIdent;
import org.eclipse.jgit.lib.Ref;
import org.eclipse.jgit.lib.ReflogEntry;
import org.eclipse.jgit.lib.ReflogReader;
import org.eclipse.jgit.lib.Repository;

import java.io.IOException;
import java.util.Iterator;
import java.util.List;
import java.util.OptionalLong;
import java.util.Set;
import java.util.TreeSet;

import static io.airlift.slice.SizeOf.estimatedSizeOf;
import static io.airlift.slice.SizeOf.instanceSize;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_SECONDS;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static org.eclipse.jgit.lib.Constants.HEAD;
import static pl.net.was.trino.git.ColumnValues.writeInt;
import static pl.net.was.trino.git.ColumnValues.writeString;
import static pl.net.was.trino.git.ColumnValues.writeTimestamp;
import static pl.net.was.trino.git.GitErrorCode.GIT_READ_ERROR;
import static pl.net.was.trino.git.TableColumn.column;

public class ReflogTable
        implements GitTableReader<ReflogTable.ReflogRow>
{
    private static final long REFLOG_ENTRY_OVERHEAD_BYTES = 160L;

    private static final List<TableColumn<ReflogRow>> COLUMNS = List.of(
            column("ref_name", VARCHAR, "Full ref name, like HEAD or refs/heads/main", (row, out) -> writeString(out, row.refName())),
            column("entry_index", INTEGER, "Zero-based reverse chronological reflog index (0 is most recent)", (row, out) -> writeInt(out, row.entryIndex())),
            column("old_object_id", VARCHAR, "Previous object id before the ref update", (row, out) -> writeString(out, row.entry().getOldId().getName())),
            column("new_object_id", VARCHAR, "New object id after the ref update", (row, out) -> writeString(out, row.entry().getNewId().getName())),
            column("who_name", VARCHAR, "Name of the person who recorded the reflog entry", (row, out) -> writeString(out, row.entry().getWho().getName())),
            column("who_email", VARCHAR, "Email of the person who recorded the reflog entry", (row, out) -> writeString(out, row.entry().getWho().getEmailAddress())),
            column("entry_time", TIMESTAMP_TZ_SECONDS, "Timestamp of the reflog entry", (row, out) -> writeTimestamp(out, row.entry().getWho())),
            column("comment", VARCHAR, "Reflog message describing the ref update", (row, out) -> writeString(out, row.entry().getComment())));

    record ReflogRow(String refName, int entryIndex, ReflogEntry entry) {}

    @Override
    public List<TableColumn<ReflogRow>> getColumns()
    {
        return COLUMNS;
    }

    @Override
    public RowIterator<ReflogRow> read(Git repo, List<Ref> refs, ScanFilter filter)
    {
        return new ReflogIterator(repo.getRepository(), refs, filter);
    }

    private static final class ReflogIterator
            extends AbstractIterator<ReflogRow>
            implements RowIterator<ReflogRow>
    {
        private static final int INSTANCE_SIZE = instanceSize(ReflogIterator.class);

        private final Repository repository;
        private final Iterator<String> refNames;
        private final OptionalLong limit;
        private long emitted;
        private String currentRefName;
        private List<ReflogEntry> currentEntries = List.of();
        private long currentEntriesBytes;
        private int currentIndex;

        private ReflogIterator(Repository repository, List<Ref> refs, ScanFilter filter)
        {
            this.repository = repository;
            this.limit = filter.limit();
            Set<String> names = new TreeSet<>();
            names.add(HEAD);
            for (Ref ref : refs) {
                names.add(ref.getName());
            }
            if (filter.refNames().isPresent()) {
                names.retainAll(filter.refNames().orElseThrow());
            }
            this.refNames = names.iterator();
        }

        @Override
        protected ReflogRow computeNext()
        {
            if (limit.isPresent() && emitted >= limit.orElseThrow()) {
                releaseCurrentLog();
                return endOfData();
            }
            while (currentIndex >= currentEntries.size()) {
                releaseCurrentLog();
                if (!refNames.hasNext()) {
                    return endOfData();
                }
                String refName = refNames.next();
                List<ReflogEntry> loaded = loadReflog(refName);
                if (!loaded.isEmpty()) {
                    currentRefName = refName;
                    currentEntries = loaded;
                    currentEntriesBytes = estimateEntriesBytes(loaded);
                    currentIndex = 0;
                }
            }
            ReflogRow row = new ReflogRow(currentRefName, currentIndex, currentEntries.get(currentIndex));
            currentIndex++;
            emitted++;
            return row;
        }

        private List<ReflogEntry> loadReflog(String refName)
        {
            try {
                ReflogReader reader = repository.getRefDatabase().getReflogReader(refName);
                if (reader == null) {
                    return List.of();
                }
                if (limit.isPresent()) {
                    long remaining = limit.orElseThrow() - emitted;
                    if (remaining <= 0) {
                        return List.of();
                    }
                    int maxEntries = (int) Math.min(Integer.MAX_VALUE, remaining);
                    return reader.getReverseEntries(maxEntries);
                }
                return reader.getReverseEntries();
            }
            catch (IOException e) {
                throw new TrinoException(GIT_READ_ERROR, "Failed to read reflog for " + refName, e);
            }
        }

        private static long estimateEntriesBytes(List<ReflogEntry> entries)
        {
            long bytes = 0;
            for (ReflogEntry entry : entries) {
                bytes += REFLOG_ENTRY_OVERHEAD_BYTES;
                PersonIdent who = entry.getWho();
                if (who != null) {
                    bytes += estimatedSizeOf(who.getName()) + estimatedSizeOf(who.getEmailAddress());
                }
                if (entry.getComment() != null) {
                    bytes += estimatedSizeOf(entry.getComment());
                }
            }
            return bytes;
        }

        private void releaseCurrentLog()
        {
            currentRefName = null;
            currentEntries = List.of();
            currentEntriesBytes = 0;
            currentIndex = 0;
        }

        @Override
        public long getRetainedSizeInBytes()
        {
            return INSTANCE_SIZE + currentEntriesBytes;
        }

        @Override
        public void close()
        {
            releaseCurrentLog();
        }
    }
}
