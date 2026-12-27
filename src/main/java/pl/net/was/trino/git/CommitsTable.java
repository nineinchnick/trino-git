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
import io.trino.spi.type.ArrayType;
import org.eclipse.jgit.api.Git;
import org.eclipse.jgit.lib.PersonIdent;
import org.eclipse.jgit.lib.Ref;
import org.eclipse.jgit.revwalk.RevCommit;
import org.eclipse.jgit.revwalk.RevWalk;

import java.util.Iterator;
import java.util.List;
import java.util.function.Supplier;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_SECONDS;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static java.util.Arrays.stream;
import static pl.net.was.trino.git.ColumnValues.writeString;
import static pl.net.was.trino.git.ColumnValues.writeTimestamp;
import static pl.net.was.trino.git.ColumnValues.writeVarcharArray;
import static pl.net.was.trino.git.CommitWalks.walkCommits;
import static pl.net.was.trino.git.TableColumn.column;

public class CommitsTable
        implements GitTableReader<CommitsTable.CommitRow>
{
    private static final List<TableColumn<CommitRow>> COLUMNS = List.of(
            column("object_id", VARCHAR, "Commit id", (row, out) -> writeString(out, row.commit().getName())),
            column("author_name", VARCHAR, "Author name", (row, out) -> writeString(out, row.author().get().getName())),
            column("author_email", VARCHAR, "Author email", (row, out) -> writeString(out, row.author().get().getEmailAddress())),
            column("committer_name", VARCHAR, "Committer name", (row, out) -> writeString(out, row.committer().get().getName())),
            column("committer_email", VARCHAR, "Committer email", (row, out) -> writeString(out, row.committer().get().getEmailAddress())),
            column("message", VARCHAR, "Full commit message", (row, out) -> writeString(out, row.commit().getFullMessage())),
            column("parents", new ArrayType(VARCHAR), "Ids of the parent commits", (row, out) -> writeVarcharArray(out, stream(row.commit().getParents()).map(RevCommit::getName).collect(toImmutableList()))),
            column("tree_id", VARCHAR, "Id of the root tree", (row, out) -> writeString(out, row.commit().getTree().getName())),
            column("commit_time", TIMESTAMP_TZ_SECONDS, "Time when the commit was made, in the committer's time zone", (row, out) -> writeTimestamp(out, row.committer().get())),
            column("author_time", TIMESTAMP_TZ_SECONDS, "Time when the change was originally made, in the author's time zone, which differs from commit_time after a rebase or a cherry-pick", (row, out) -> writeTimestamp(out, row.author().get())));

    public record CommitRow(RevCommit commit, Supplier<PersonIdent> author, Supplier<PersonIdent> committer) {}

    @Override
    public List<TableColumn<CommitRow>> getColumns()
    {
        return COLUMNS;
    }

    @Override
    public RowIterator<CommitRow> read(Git repo, List<Ref> refs, ScanFilter filter)
    {
        return new CommitsIterator(repo, refs, filter);
    }

    private static final class CommitsIterator
            extends AbstractIterator<CommitRow>
            implements RowIterator<CommitRow>
    {
        private final RevWalk revWalk;
        private final Iterator<RevCommit> commits;
        private final ScanFilter filter;
        private RevCommit previous;

        private CommitsIterator(Git repo, List<Ref> refs, ScanFilter filter)
        {
            this.filter = filter;
            revWalk = new RevWalk(repo.getRepository());
            try {
                commits = walkCommits(revWalk, refs, filter.ids());
            }
            catch (Throwable t) {
                revWalk.close();
                throw t;
            }
        }

        @Override
        protected CommitRow computeNext()
        {
            if (previous != null) {
                previous.disposeBody();
            }
            while (commits.hasNext()) {
                RevCommit commit = commits.next();
                Supplier<PersonIdent> committer = Suppliers.memoize(commit::getCommitterIdent);
                if (filter.hasCommitTimeBounds() && !filter.matchesCommitTime(committer.get().getWhenAsInstant().getEpochSecond())) {
                    commit.disposeBody();
                    continue;
                }
                previous = commit;
                return new CommitRow(commit, Suppliers.memoize(commit::getAuthorIdent), committer);
            }
            previous = null;
            return endOfData();
        }

        @Override
        public void close()
        {
            if (previous != null) {
                previous.disposeBody();
                previous = null;
            }
            revWalk.close();
        }
    }
}
