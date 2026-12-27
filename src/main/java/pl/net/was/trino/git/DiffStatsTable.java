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
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Iterators;
import io.airlift.slice.Slice;
import io.trino.spi.TrinoException;
import org.eclipse.jgit.api.Git;
import org.eclipse.jgit.diff.DiffEntry;
import org.eclipse.jgit.diff.DiffFormatter;
import org.eclipse.jgit.diff.Edit;
import org.eclipse.jgit.lib.AbbreviatedObjectId;
import org.eclipse.jgit.lib.ObjectId;
import org.eclipse.jgit.lib.ObjectReader;
import org.eclipse.jgit.lib.Ref;
import org.eclipse.jgit.lib.Repository;
import org.eclipse.jgit.patch.FileHeader;
import org.eclipse.jgit.patch.FileHeader.PatchType;
import org.eclipse.jgit.revwalk.RevCommit;
import org.eclipse.jgit.revwalk.RevWalk;
import org.eclipse.jgit.treewalk.AbstractTreeIterator;
import org.eclipse.jgit.treewalk.CanonicalTreeParser;
import org.eclipse.jgit.treewalk.EmptyTreeIterator;
import org.eclipse.jgit.util.io.NullOutputStream;

import java.io.IOException;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Supplier;

import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static pl.net.was.trino.git.ColumnValues.writeInt;
import static pl.net.was.trino.git.ColumnValues.writeOptionalInt;
import static pl.net.was.trino.git.ColumnValues.writeOptionalString;
import static pl.net.was.trino.git.ColumnValues.writeSlice;
import static pl.net.was.trino.git.CommitWalks.walkCommits;
import static pl.net.was.trino.git.GitErrorCode.GIT_READ_ERROR;
import static pl.net.was.trino.git.TableColumn.column;

public class DiffStatsTable
        implements GitTableReader<DiffStatsTable.Change>
{
    private static final Map<DiffEntry.ChangeType, Slice> CHANGE_TYPES = Map.of(
            DiffEntry.ChangeType.ADD, utf8Slice("added"),
            DiffEntry.ChangeType.MODIFY, utf8Slice("modified"),
            DiffEntry.ChangeType.DELETE, utf8Slice("deleted"),
            DiffEntry.ChangeType.RENAME, utf8Slice("renamed"),
            DiffEntry.ChangeType.COPY, utf8Slice("copied"));

    private static final List<TableColumn<Change>> COLUMNS = List.of(
            column("commit_id", VARCHAR, "Commit id", (change, out) -> writeSlice(out, change.commitId())),
            column("old_commit_id", VARCHAR, "Id of the first parent commit, NULL for a root commit", (change, out) -> writeSlice(out, change.oldCommitId().orElse(null))),
            column("object_id", VARCHAR, "Id of the new file contents, NULL for a deleted file", (change, out) -> writeOptionalString(out, getId(change.entry().getNewId()))),
            column("old_object_id", VARCHAR, "Id of the old file contents, NULL for an added file", (change, out) -> writeOptionalString(out, getId(change.entry().getOldId()))),
            column("path_name", VARCHAR, "New file path, NULL for a deleted file", (change, out) -> writeOptionalString(out, getPath(change.entry().getNewPath()))),
            column("old_path_name", VARCHAR, "Old file path, NULL for an added file", (change, out) -> writeOptionalString(out, getPath(change.entry().getOldPath()))),
            column("change_type", VARCHAR, "One of added, modified, deleted, renamed, copied", (change, out) -> writeSlice(out, CHANGE_TYPES.get(change.entry().getChangeType()))),
            column("similarity_score", INTEGER, "Similarity of the old and new file for renames and copies, 0 to 100", (change, out) -> writeInt(out, change.entry().getScore())),
            column("added_lines", INTEGER, "Number of added lines, NULL for binary files", (change, out) -> writeOptionalInt(out, change.lineCounts().get().map(LineCounts::added))),
            column("deleted_lines", INTEGER, "Number of deleted lines, NULL for binary files", (change, out) -> writeOptionalInt(out, change.lineCounts().get().map(LineCounts::deleted))));

    public record Change(Slice commitId, Optional<Slice> oldCommitId, DiffEntry entry, Supplier<Optional<LineCounts>> lineCounts) {}

    public record LineCounts(int added, int deleted) {}

    @Override
    public List<TableColumn<Change>> getColumns()
    {
        return COLUMNS;
    }

    @Override
    public RowIterator<Change> read(Git repo, List<Ref> refs, ScanFilter filter)
    {
        return new DiffsIterator(repo.getRepository(), refs, filter);
    }

    private static Optional<String> getId(AbbreviatedObjectId id)
    {
        // added files have no old id, and deleted files have no new id
        return id.toObjectId().equals(ObjectId.zeroId()) ? Optional.empty() : Optional.of(id.name());
    }

    private static Optional<String> getPath(String path)
    {
        return path.equals(DiffEntry.DEV_NULL) ? Optional.empty() : Optional.of(path);
    }

    private static final class DiffsIterator
            extends AbstractIterator<Change>
            implements RowIterator<Change>
    {
        private final Optional<Set<String>> paths;
        private final Optional<String> pathPrefix;
        private final Optional<Set<String>> oldPaths;
        private final Optional<Set<DiffEntry.ChangeType>> changeTypes;
        private final RevWalk revWalk;
        private final ObjectReader reader;
        private final DiffFormatter formatter;
        private final Iterator<RevCommit> commits;
        private Iterator<DiffEntry> entries;
        private RevCommit commit;
        private Slice commitId;
        private Optional<Slice> oldCommitId;

        private DiffsIterator(Repository repository, List<Ref> refs, ScanFilter filter)
        {
            this.paths = filter.paths().map(ImmutableSet::copyOf);
            this.pathPrefix = filter.pathPrefix().map(prefix -> prefix + "/");
            this.oldPaths = filter.oldPaths().map(ImmutableSet::copyOf);
            this.changeTypes = filter.changeTypes().map(DiffsIterator::parseChangeTypes);
            revWalk = new RevWalk(repository);
            revWalk.setRetainBody(false);
            reader = repository.newObjectReader();
            formatter = new DiffFormatter(NullOutputStream.INSTANCE);
            try {
                if (changeTypes.isPresent() && changeTypes.orElseThrow().isEmpty()) {
                    commits = Iterators.forArray();
                    return;
                }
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

        private static Set<DiffEntry.ChangeType> parseChangeTypes(Set<String> names)
        {
            ImmutableSet.Builder<DiffEntry.ChangeType> builder = ImmutableSet.builder();
            for (Map.Entry<DiffEntry.ChangeType, Slice> entry : CHANGE_TYPES.entrySet()) {
                if (names.contains(entry.getValue().toStringUtf8())) {
                    builder.add(entry.getKey());
                }
            }
            return builder.build();
        }

        @Override
        protected Change computeNext()
        {
            try {
                while (entries == null || !entries.hasNext()) {
                    if (!commits.hasNext()) {
                        return endOfData();
                    }
                    commit = commits.next();
                    commitId = utf8Slice(commit.getName());
                    // like `git log -p --first-parent`, merge commits are compared only with the first parent
                    Optional<RevCommit> parent = Optional.ofNullable(commit.getParentCount() > 0 ? commit.getParent(0) : null);
                    oldCommitId = parent.map(p -> utf8Slice(p.getName()));
                    // skip other files after detecting renames, which a path filter in the formatter would break
                    entries = Iterators.filter(formatter.scan(getTree(parent), getTree(Optional.of(commit))).iterator(), this::isSelected);
                }
            }
            catch (IOException e) {
                throw new TrinoException(GIT_READ_ERROR, "Failed to compare commit %s with its parent".formatted(commit.getName()), e);
            }
            DiffEntry entry = entries.next();
            String currentCommitName = commit.getName();
            return new Change(commitId, oldCommitId, entry, Suppliers.memoize(() -> readLineCounts(entry, currentCommitName)));
        }

        private Optional<LineCounts> readLineCounts(DiffEntry entry, String currentCommitName)
        {
            try {
                FileHeader header = formatter.toFileHeader(entry);
                // line counts are unknown for binary files
                if (header.getPatchType() != PatchType.UNIFIED) {
                    return Optional.empty();
                }
                int added = 0;
                int deleted = 0;
                for (Edit edit : header.toEditList()) {
                    added += edit.getLengthB();
                    deleted += edit.getLengthA();
                }
                return Optional.of(new LineCounts(added, deleted));
            }
            catch (IOException e) {
                throw new TrinoException(GIT_READ_ERROR, "Failed to compare commit %s with its parent".formatted(currentCommitName), e);
            }
        }

        private boolean isSelected(DiffEntry entry)
        {
            if (changeTypes.isPresent() && !changeTypes.orElseThrow().contains(entry.getChangeType())) {
                return false;
            }
            if (paths.isPresent()) {
                Set<String> selected = paths.orElseThrow();
                if (!selected.contains(entry.getNewPath()) && !selected.contains(entry.getOldPath())) {
                    return false;
                }
            }
            if (pathPrefix.isPresent()) {
                String prefix = pathPrefix.orElseThrow();
                if (!entry.getNewPath().startsWith(prefix) && !entry.getOldPath().startsWith(prefix)) {
                    return false;
                }
            }
            if (oldPaths.isPresent() && !oldPaths.orElseThrow().contains(entry.getOldPath())) {
                return false;
            }
            return true;
        }

        private AbstractTreeIterator getTree(Optional<RevCommit> commit)
                throws IOException
        {
            if (commit.isEmpty()) {
                return new EmptyTreeIterator();
            }
            // parents are not parsed when walking commits
            revWalk.parseHeaders(commit.orElseThrow());
            return new CanonicalTreeParser(null, reader, commit.orElseThrow().getTree());
        }

        @Override
        public void close()
        {
            formatter.close();
            reader.close();
            revWalk.close();
        }
    }
}
