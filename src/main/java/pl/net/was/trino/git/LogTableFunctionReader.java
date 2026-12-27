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
import org.eclipse.jgit.api.Git;
import org.eclipse.jgit.lib.ObjectId;
import org.eclipse.jgit.lib.Ref;
import org.eclipse.jgit.lib.Repository;
import org.eclipse.jgit.revwalk.RevCommit;
import org.eclipse.jgit.revwalk.RevWalk;
import org.eclipse.jgit.treewalk.TreeWalk;
import org.eclipse.jgit.treewalk.filter.AndTreeFilter;
import org.eclipse.jgit.treewalk.filter.PathFilter;
import org.eclipse.jgit.treewalk.filter.TreeFilter;

import java.io.IOException;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;

import static io.trino.spi.type.IntegerType.INTEGER;
import static pl.net.was.trino.git.ColumnValues.writeInt;
import static pl.net.was.trino.git.GitErrorCode.GIT_READ_ERROR;
import static pl.net.was.trino.git.TableColumn.column;

public class LogTableFunctionReader
        implements GitTableReader<LogTableFunctionReader.LogRow>
{
    static final List<TableColumn<LogRow>> COLUMNS = buildColumns();

    private final GitTableFunctionSpec spec;

    public LogTableFunctionReader(GitTableFunctionSpec spec)
    {
        this.spec = spec;
    }

    record LogRow(CommitsTable.CommitRow commit, int commitOrder) {}

    @Override
    public List<TableColumn<LogRow>> getColumns()
    {
        return COLUMNS;
    }

    @Override
    public RowIterator<LogRow> read(Git repo, List<Ref> refs, ScanFilter filter)
    {
        List<String> commitIds = filter.ids().orElse(List.of());
        if (commitIds.isEmpty()) {
            return RowIterator.empty();
        }
        String toCommitId = commitIds.get(0);
        Optional<String> fromCommitId = spec.fromRef().isPresent() && commitIds.size() > 1
                ? Optional.of(commitIds.get(1))
                : Optional.empty();
        OptionalLong effectiveLimit = minOptionalLong(spec.maxCount(), filter.limit());
        return new LogIterator(repo.getRepository(), toCommitId, fromCommitId, spec.firstParent(), spec.path(), effectiveLimit);
    }

    private static List<TableColumn<LogRow>> buildColumns()
    {
        ImmutableList.Builder<TableColumn<LogRow>> builder = ImmutableList.builder();
        for (TableColumn<CommitsTable.CommitRow> commitColumn : new CommitsTable().getColumns()) {
            builder.add(new TableColumn<>(
                    commitColumn.column(),
                    (row, out) -> commitColumn.writer().accept(row.commit(), out)));
        }
        builder.add(column("commit_order", INTEGER, "1-based ordinal position in the log walk", (row, out) -> writeInt(out, row.commitOrder())));
        return builder.build();
    }

    private static OptionalLong minOptionalLong(OptionalLong first, OptionalLong second)
    {
        if (first.isEmpty()) {
            return second;
        }
        if (second.isEmpty()) {
            return first;
        }
        return OptionalLong.of(Math.min(first.orElseThrow(), second.orElseThrow()));
    }

    private static final class LogIterator
            extends AbstractIterator<LogRow>
            implements RowIterator<LogRow>
    {
        private final RevWalk revWalk;
        private final RevWalk parentHeaderWalk;
        private final TreeWalk treeWalk;
        private final PathFilter pathFilter;
        private final TreeFilter diffPathFilter;
        private final boolean firstParent;
        private final OptionalLong maxCount;
        private RevCommit previous;
        private int emitted;

        private LogIterator(
                Repository repository,
                String toCommitId,
                Optional<String> fromCommitId,
                boolean firstParent,
                Optional<String> path,
                OptionalLong maxCount)
        {
            this.firstParent = firstParent;
            this.maxCount = maxCount;
            this.revWalk = new RevWalk(repository);
            RevWalk headerWalk = null;
            TreeWalk walk = null;
            PathFilter filter = null;
            TreeFilter diffFilter = null;
            try {
                if (firstParent) {
                    revWalk.setFirstParent(true);
                }
                if (path.isPresent()) {
                    // filter commits explicitly via TreeWalk so RevWalk never rewrites parent metadata
                    // and first_parent mode evaluates changes strictly against parent 0
                    headerWalk = new RevWalk(repository);
                    headerWalk.setRetainBody(false);
                    walk = new TreeWalk(headerWalk.getObjectReader());
                    walk.setRecursive(true);
                    filter = PathFilter.create(path.orElseThrow());
                    diffFilter = AndTreeFilter.create(filter, TreeFilter.ANY_DIFF);
                }
                revWalk.markStart(revWalk.parseCommit(ObjectId.fromString(toCommitId)));
                if (fromCommitId.isPresent()) {
                    revWalk.markUninteresting(revWalk.parseCommit(ObjectId.fromString(fromCommitId.orElseThrow())));
                }
            }
            catch (IOException e) {
                closeResources(walk, headerWalk, revWalk);
                throw new TrinoException(GIT_READ_ERROR, "Failed to initialize log walk", e);
            }
            catch (Throwable t) {
                closeResources(walk, headerWalk, revWalk);
                throw t;
            }
            this.parentHeaderWalk = headerWalk;
            this.treeWalk = walk;
            this.pathFilter = filter;
            this.diffPathFilter = diffFilter;
        }

        @Override
        protected LogRow computeNext()
        {
            if (previous != null) {
                previous.disposeBody();
                previous = null;
            }
            if (maxCount.isPresent() && emitted >= maxCount.orElseThrow()) {
                return endOfData();
            }
            try {
                while (true) {
                    RevCommit commit = revWalk.next();
                    if (commit == null) {
                        return endOfData();
                    }
                    if (pathFilter != null && !commitTouchesPath(commit)) {
                        commit.disposeBody();
                        continue;
                    }
                    previous = commit;
                    emitted++;
                    CommitsTable.CommitRow commitRow = new CommitsTable.CommitRow(
                            commit,
                            Suppliers.memoize(commit::getAuthorIdent),
                            Suppliers.memoize(commit::getCommitterIdent),
                            Suppliers.memoize(commit::getRawGpgSignature));
                    return new LogRow(commitRow, emitted);
                }
            }
            catch (IOException e) {
                throw new TrinoException(GIT_READ_ERROR, "Failed to walk commit log", e);
            }
        }

        private boolean commitTouchesPath(RevCommit commit)
                throws IOException
        {
            int parentCount = commit.getParentCount();
            if (parentCount == 0) {
                treeWalk.reset(commit.getTree());
                treeWalk.setFilter(pathFilter);
                return treeWalk.next();
            }
            if (parentCount == 1 || firstParent) {
                return differsFromParent(commit, commit.getParent(0));
            }
            for (int i = 0; i < parentCount; i++) {
                if (!differsFromParent(commit, commit.getParent(i))) {
                    return false;
                }
            }
            return true;
        }

        private boolean differsFromParent(RevCommit commit, RevCommit parent)
                throws IOException
        {
            RevCommit parsedParent = parentHeaderWalk.parseCommit(parent);
            treeWalk.reset();
            treeWalk.addTree(parsedParent.getTree());
            treeWalk.addTree(commit.getTree());
            treeWalk.setFilter(diffPathFilter);
            return treeWalk.next();
        }

        @Override
        public void close()
        {
            if (previous != null) {
                previous.disposeBody();
                previous = null;
            }
            closeResources(treeWalk, parentHeaderWalk, revWalk);
        }

        private static void closeResources(TreeWalk treeWalk, RevWalk parentHeaderWalk, RevWalk revWalk)
        {
            try {
                if (treeWalk != null) {
                    treeWalk.close();
                }
            }
            finally {
                try {
                    if (parentHeaderWalk != null) {
                        parentHeaderWalk.close();
                    }
                }
                finally {
                    revWalk.close();
                }
            }
        }
    }
}
