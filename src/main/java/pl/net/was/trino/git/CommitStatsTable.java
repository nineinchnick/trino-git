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
import com.google.common.collect.ImmutableList;
import io.trino.spi.TrinoException;
import io.trino.spi.type.ArrayType;
import org.eclipse.jgit.api.Git;
import org.eclipse.jgit.diff.DiffEntry;
import org.eclipse.jgit.diff.DiffFormatter;
import org.eclipse.jgit.lib.ObjectReader;
import org.eclipse.jgit.lib.PersonIdent;
import org.eclipse.jgit.lib.Ref;
import org.eclipse.jgit.lib.Repository;
import org.eclipse.jgit.revwalk.RevCommit;
import org.eclipse.jgit.revwalk.RevWalk;
import org.eclipse.jgit.treewalk.AbstractTreeIterator;
import org.eclipse.jgit.treewalk.CanonicalTreeParser;
import org.eclipse.jgit.treewalk.EmptyTreeIterator;
import org.eclipse.jgit.util.io.NullOutputStream;

import java.io.IOException;
import java.util.Iterator;
import java.util.List;
import java.util.Optional;
import java.util.OptionalDouble;
import java.util.function.Supplier;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_SECONDS;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static java.util.Arrays.stream;
import static pl.net.was.trino.git.ColumnValues.writeBigint;
import static pl.net.was.trino.git.ColumnValues.writeOptionalDouble;
import static pl.net.was.trino.git.ColumnValues.writeString;
import static pl.net.was.trino.git.ColumnValues.writeTimestamp;
import static pl.net.was.trino.git.ColumnValues.writeVarcharArray;
import static pl.net.was.trino.git.CommitWalks.walkCommits;
import static pl.net.was.trino.git.GitErrorCode.GIT_READ_ERROR;
import static pl.net.was.trino.git.TableColumn.column;

public class CommitStatsTable
        implements GitTableReader<CommitStatsTable.CommitStatsRow>
{
    private static final List<TableColumn<CommitStatsRow>> COLUMNS = List.of(
            column("object_id", VARCHAR, "Commit id", (row, out) -> writeString(out, row.commit().getName())),
            column("author_name", VARCHAR, "Author name", (row, out) -> writeString(out, row.author().get().getName())),
            column("author_email", VARCHAR, "Author email", (row, out) -> writeString(out, row.author().get().getEmailAddress())),
            column("committer_name", VARCHAR, "Committer name", (row, out) -> writeString(out, row.committer().get().getName())),
            column("committer_email", VARCHAR, "Committer email", (row, out) -> writeString(out, row.committer().get().getEmailAddress())),
            column("message", VARCHAR, "Full commit message", (row, out) -> writeString(out, row.commit().getFullMessage())),
            column("parents", new ArrayType(VARCHAR), "Ids of the parent commits", (row, out) -> writeVarcharArray(out, stream(row.commit().getParents()).map(RevCommit::getName).collect(toImmutableList()))),
            column("tree_id", VARCHAR, "Id of the root tree", (row, out) -> writeString(out, row.commit().getTree().getName())),
            column("commit_time", TIMESTAMP_TZ_SECONDS, "Time when the commit was made, in the committer's time zone", (row, out) -> writeTimestamp(out, row.committer().get())),
            column("author_time", TIMESTAMP_TZ_SECONDS, "Time when the change was originally made, in the author's time zone, which differs from commit_time after a rebase or a cherry-pick", (row, out) -> writeTimestamp(out, row.author().get())),
            column("added_lines", BIGINT, "Total number of added lines in the commit", (row, out) -> writeBigint(out, row.lineSummary().get().addedLines())),
            column("deleted_lines", BIGINT, "Total number of deleted lines in the commit", (row, out) -> writeBigint(out, row.lineSummary().get().deletedLines())),
            column("changed_files", BIGINT, "Number of files changed in the commit", (row, out) -> writeBigint(out, row.diffSummary().get().changedFiles())),
            column("similarity_score", DOUBLE, "Average similarity score of renamed and copied files, NULL if none", (row, out) -> writeOptionalDouble(out, row.diffSummary().get().similarityScore())),
            column("change_types", new ArrayType(VARCHAR), "Change types of files modified in the commit", (row, out) -> writeVarcharArray(out, row.diffSummary().get().changeTypes())));

    public record CommitStatsRow(
            RevCommit commit,
            Supplier<PersonIdent> author,
            Supplier<PersonIdent> committer,
            Supplier<DiffSummary> diffSummary,
            Supplier<LineSummary> lineSummary) {}

    public record DiffSummary(List<DiffEntry> entries, long changedFiles, OptionalDouble similarityScore, List<String> changeTypes) {}

    public record LineSummary(long addedLines, long deletedLines) {}

    @Override
    public List<TableColumn<CommitStatsRow>> getColumns()
    {
        return COLUMNS;
    }

    @Override
    public RowIterator<CommitStatsRow> read(Git repo, List<Ref> refs, ScanFilter filter)
    {
        return new CommitStatsIterator(repo.getRepository(), refs, filter);
    }

    private static String changeTypeName(DiffEntry.ChangeType changeType)
    {
        return switch (changeType) {
            case ADD -> "added";
            case MODIFY -> "modified";
            case DELETE -> "deleted";
            case RENAME -> "renamed";
            case COPY -> "copied";
        };
    }

    private static final class CommitStatsIterator
            extends AbstractIterator<CommitStatsRow>
            implements RowIterator<CommitStatsRow>
    {
        private final RevWalk revWalk;
        private final ObjectReader reader;
        private final DiffFormatter formatter;
        private final DiffLineCounter lineCounter;
        private final Iterator<RevCommit> commits;
        private final ScanFilter filter;
        private RevCommit previous;

        private CommitStatsIterator(Repository repository, List<Ref> refs, ScanFilter filter)
        {
            this.filter = filter;
            this.lineCounter = new DiffLineCounter(repository.getConfig());
            revWalk = new RevWalk(repository);
            // keep retainBody=false so parsing unselected parents for diff trees never retains their commit bodies
            revWalk.setRetainBody(false);
            reader = repository.newObjectReader();
            formatter = new DiffFormatter(NullOutputStream.INSTANCE);
            try {
                commits = walkCommits(revWalk, refs, filter.ids());
                formatter.setRepository(repository);
                formatter.setDetectRenames(true);
            }
            catch (Throwable t) {
                formatter.close();
                reader.close();
                revWalk.close();
                throw t;
            }
        }

        @Override
        protected CommitStatsRow computeNext()
        {
            if (previous != null) {
                previous.disposeBody();
            }
            while (commits.hasNext()) {
                RevCommit commit = commits.next();
                try {
                    revWalk.parseBody(commit);
                }
                catch (IOException e) {
                    throw new TrinoException(GIT_READ_ERROR, "Failed to read commit " + commit.getName(), e);
                }
                Supplier<PersonIdent> committer = Suppliers.memoize(commit::getCommitterIdent);
                if (filter.hasCommitTimeBounds() && !filter.matchesCommitTime(committer.get().getWhenAsInstant().getEpochSecond())) {
                    commit.disposeBody();
                    continue;
                }
                previous = commit;
                Supplier<DiffSummary> diffSummary = Suppliers.memoize(() -> readDiffSummary(commit));
                Supplier<LineSummary> lineSummary = Suppliers.memoize(() -> readLineSummary(commit, diffSummary.get().entries()));
                return new CommitStatsRow(
                        commit,
                        Suppliers.memoize(commit::getAuthorIdent),
                        committer,
                        diffSummary,
                        lineSummary);
            }
            previous = null;
            return endOfData();
        }

        private DiffSummary readDiffSummary(RevCommit commit)
        {
            try {
                Optional<RevCommit> parent = Optional.ofNullable(commit.getParentCount() > 0 ? commit.getParent(0) : null);
                List<DiffEntry> entries = formatter.scan(getTree(parent), getTree(Optional.of(commit)));
                ImmutableList.Builder<String> changeTypes = ImmutableList.builderWithExpectedSize(entries.size());
                long similaritySum = 0;
                int similarityCount = 0;
                for (DiffEntry entry : entries) {
                    DiffEntry.ChangeType type = entry.getChangeType();
                    changeTypes.add(changeTypeName(type));
                    if (type == DiffEntry.ChangeType.RENAME || type == DiffEntry.ChangeType.COPY) {
                        similaritySum += entry.getScore();
                        similarityCount++;
                    }
                }
                OptionalDouble similarityScore = similarityCount == 0
                        ? OptionalDouble.empty()
                        : OptionalDouble.of((double) similaritySum / similarityCount);
                return new DiffSummary(entries, entries.size(), similarityScore, changeTypes.build());
            }
            catch (IOException e) {
                throw new TrinoException(GIT_READ_ERROR, "Failed to compare commit %s with its parent".formatted(commit.getName()), e);
            }
        }

        private LineSummary readLineSummary(RevCommit commit, List<DiffEntry> entries)
        {
            long added = 0;
            long deleted = 0;
            try {
                for (DiffEntry entry : entries) {
                    Optional<DiffStatsTable.LineCounts> counts = lineCounter.countLines(reader, formatter, entry);
                    if (counts.isPresent()) {
                        added += counts.orElseThrow().added();
                        deleted += counts.orElseThrow().deleted();
                    }
                }
            }
            catch (IOException e) {
                throw new TrinoException(GIT_READ_ERROR, "Failed to compare commit %s with its parent".formatted(commit.getName()), e);
            }
            return new LineSummary(added, deleted);
        }

        private AbstractTreeIterator getTree(Optional<RevCommit> commit)
                throws IOException
        {
            if (commit.isEmpty()) {
                return new EmptyTreeIterator();
            }
            revWalk.parseHeaders(commit.orElseThrow());
            return new CanonicalTreeParser(null, reader, commit.orElseThrow().getTree());
        }

        @Override
        public void close()
        {
            if (previous != null) {
                previous.disposeBody();
                previous = null;
            }
            formatter.close();
            reader.close();
            revWalk.close();
        }
    }
}
