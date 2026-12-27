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
import io.trino.spi.TrinoException;
import io.trino.spi.type.RowType;
import org.eclipse.jgit.api.Git;
import org.eclipse.jgit.lib.ObjectId;
import org.eclipse.jgit.lib.Ref;
import org.eclipse.jgit.lib.Repository;
import org.eclipse.jgit.revwalk.RevCommit;
import org.eclipse.jgit.revwalk.RevWalk;

import java.io.IOException;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.function.Supplier;

import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static org.eclipse.jgit.lib.Constants.HEAD;
import static org.eclipse.jgit.lib.Constants.R_HEADS;
import static pl.net.was.trino.git.ColumnValues.writeBoolean;
import static pl.net.was.trino.git.ColumnValues.writeOptionalBoolean;
import static pl.net.was.trino.git.ColumnValues.writeOptionalInt;
import static pl.net.was.trino.git.ColumnValues.writeString;
import static pl.net.was.trino.git.ColumnValues.writeVarcharRow;
import static pl.net.was.trino.git.GitErrorCode.GIT_READ_ERROR;
import static pl.net.was.trino.git.TableColumn.column;

public class BranchesTable
        implements GitTableReader<BranchesTable.Branch>
{
    static final RowType MERGE_ROW_ID_TYPE = RowType.from(List.of(
            RowType.field("name", VARCHAR),
            RowType.field("object_id", VARCHAR)));

    private static final TableColumn<Branch> MERGE_ROW_ID_COLUMN = column(
            MERGE_ROW_ID_COLUMN_NAME,
            MERGE_ROW_ID_TYPE,
            "Merge row identity",
            (branch, out) -> writeVarcharRow(out, branch.ref().getName(), branch.ref().getObjectId().getName()));

    private static final List<TableColumn<Branch>> COLUMNS = List.of(
            column("object_id", VARCHAR, "Id of the commit the branch points to", (branch, out) -> writeString(out, branch.ref().getObjectId().getName())),
            column("name", VARCHAR, "Full ref name, like refs/heads/main", (branch, out) -> writeString(out, branch.ref().getName())),
            column("is_merged", BOOLEAN, "Whether the branch is merged into the HEAD commit", (branch, out) -> writeOptionalBoolean(out, branch.isMerged().get())),
            column("short_name", VARCHAR, "Branch name without the refs/heads/ prefix", (branch, out) -> writeString(out, branch.ref().getName().substring(R_HEADS.length()))),
            column("is_head", BOOLEAN, "Whether symbolic HEAD points to this branch", (branch, out) -> writeBoolean(out, branch.isHead())),
            column("ahead_of_head", INTEGER, "Number of commits reachable from this branch but not from HEAD", (branch, out) -> writeOptionalInt(out, branch.aheadBehind().get().map(AheadBehind::ahead))),
            column("behind_head", INTEGER, "Number of commits reachable from HEAD but not from this branch", (branch, out) -> writeOptionalInt(out, branch.aheadBehind().get().map(AheadBehind::behind))));

    record Branch(
            Ref ref,
            Supplier<Optional<Boolean>> isMerged,
            boolean isHead,
            Supplier<Optional<AheadBehind>> aheadBehind) {}

    record AheadBehind(int ahead, int behind) {}

    @Override
    public List<TableColumn<Branch>> getColumns()
    {
        return COLUMNS;
    }

    @Override
    public Optional<TableColumn<Branch>> getMergeRowIdColumn()
    {
        return Optional.of(MERGE_ROW_ID_COLUMN);
    }

    @Override
    public RowIterator<Branch> read(Git repo, List<Ref> refs, ScanFilter filter)
    {
        Repository repository = repo.getRepository();
        RevWalk walk = new RevWalk(repository);
        walk.setRetainBody(false);
        Optional<Ref> headRef = refs.stream().filter(ref -> ref.getName().equals(HEAD)).findFirst();
        Optional<String> headTargetName = headRef
                .filter(Ref::isSymbolic)
                .map(ref -> ref.getTarget().getName());
        Optional<RevCommit> head;
        try {
            head = getCommit(walk, headRef);
        }
        catch (IOException e) {
            walk.close();
            throw new TrinoException(GIT_READ_ERROR, "Failed to read HEAD", e);
        }
        Optional<ObjectId> headCommitId = head.map(RevCommit::copy);
        List<Ref> branches = refs.stream()
                .filter(ref -> ref.getName().startsWith(R_HEADS) && ref.getObjectId() != null)
                .filter(ref -> filter.refNames().map(names -> names.contains(ref.getName())).orElse(true))
                .sorted(Comparator.comparing(Ref::getName))
                .toList();
        if (branches.size() > 1 && headCommitId.isPresent()) {
            ObjectId headId = headCommitId.orElseThrow();
            Supplier<Set<ObjectId>> mergedTips = Suppliers.memoize(() -> findMergedBranchTips(repository, headId, branches));
            return RowIterator.of(
                    branches.iterator(),
                    branch -> new Branch(
                            branch,
                            Suppliers.memoize(() -> isMerged(walk, branch, mergedTips)),
                            headTargetName.map(branch.getName()::equals).orElse(false),
                            Suppliers.memoize(() -> computeAheadBehind(repository, branch, headCommitId))),
                    walk::close);
        }
        return RowIterator.of(
                branches.iterator(),
                branch -> new Branch(
                        branch,
                        Suppliers.memoize(() -> isMerged(walk, branch, head)),
                        headTargetName.map(branch.getName()::equals).orElse(false),
                        Suppliers.memoize(() -> computeAheadBehind(repository, branch, headCommitId))),
                walk::close);
    }

    private static Optional<AheadBehind> computeAheadBehind(Repository repository, Ref branch, Optional<ObjectId> headCommitId)
    {
        if (headCommitId.isEmpty() || branch.getObjectId() == null) {
            return Optional.empty();
        }
        try (RevWalk countWalk = new RevWalk(repository)) {
            countWalk.setRetainBody(false);
            Optional<RevCommit> branchCommit = getCommit(countWalk, Optional.of(branch));
            if (branchCommit.isEmpty()) {
                return Optional.empty();
            }
            ObjectId branchId = branchCommit.orElseThrow().copy();
            ObjectId headId = headCommitId.orElseThrow();
            if (branchId.equals(headId)) {
                return Optional.of(new AheadBehind(0, 0));
            }
            Set<ObjectId> shallowCommits = repository.getObjectDatabase().getShallowCommits();
            OptionalInt ahead = countReachableExcluding(countWalk, branchId, headId, shallowCommits);
            if (ahead.isEmpty()) {
                return Optional.empty();
            }
            OptionalInt behind = countReachableExcluding(countWalk, headId, branchId, shallowCommits);
            if (behind.isEmpty()) {
                return Optional.empty();
            }
            return Optional.of(new AheadBehind(ahead.orElseThrow(), behind.orElseThrow()));
        }
        catch (IOException e) {
            throw new TrinoException(GIT_READ_ERROR, "Failed to compute ahead/behind counts for " + branch.getName(), e);
        }
    }

    private static OptionalInt countReachableExcluding(RevWalk walk, ObjectId start, ObjectId exclude, Set<ObjectId> shallowCommits)
            throws IOException
    {
        walk.reset();
        walk.markStart(walk.parseCommit(start));
        walk.markUninteresting(walk.parseCommit(exclude));
        int count = 0;
        RevCommit commit;
        while ((commit = walk.next()) != null) {
            // a shallow boundary commit has truncated parent history, so the true ahead/behind count cannot be established
            if (!shallowCommits.isEmpty() && shallowCommits.contains(commit)) {
                return OptionalInt.empty();
            }
            count++;
        }
        return OptionalInt.of(count);
    }

    private static Set<ObjectId> findMergedBranchTips(Repository repository, ObjectId headId, List<Ref> branches)
    {
        try (RevWalk headWalk = new RevWalk(repository)) {
            headWalk.setRetainBody(false);
            Set<ObjectId> remaining = new HashSet<>();
            for (Ref branch : branches) {
                Optional<RevCommit> commit = getCommit(headWalk, Optional.of(branch));
                commit.ifPresent(revCommit -> remaining.add(revCommit.copy()));
            }
            if (remaining.isEmpty()) {
                return Set.of();
            }
            headWalk.reset();
            headWalk.markStart(headWalk.parseCommit(headId));
            Set<ObjectId> merged = new HashSet<>();
            RevCommit commit;
            // retain only matched branch tips and stop as soon as every branch tip has been seen
            while (!remaining.isEmpty() && (commit = headWalk.next()) != null) {
                if (remaining.remove(commit)) {
                    merged.add(commit.copy());
                }
            }
            return merged;
        }
        catch (IOException e) {
            throw new TrinoException(GIT_READ_ERROR, "Failed to walk HEAD history", e);
        }
    }

    private static Optional<Boolean> isMerged(RevWalk walk, Ref branch, Supplier<Set<ObjectId>> mergedTips)
    {
        try {
            Optional<RevCommit> commit = getCommit(walk, Optional.of(branch));
            if (commit.isEmpty()) {
                return Optional.empty();
            }
            return Optional.of(mergedTips.get().contains(commit.orElseThrow().getId()));
        }
        catch (IOException e) {
            throw new TrinoException(GIT_READ_ERROR, "Failed to check if %s is merged".formatted(branch.getName()), e);
        }
    }

    private static Optional<Boolean> isMerged(RevWalk walk, Ref branch, Optional<RevCommit> head)
    {
        try {
            Optional<RevCommit> commit = getCommit(walk, Optional.of(branch));
            if (head.isEmpty() || commit.isEmpty()) {
                return Optional.empty();
            }
            return Optional.of(walk.isMergedInto(commit.orElseThrow(), head.orElseThrow()));
        }
        catch (IOException e) {
            throw new TrinoException(GIT_READ_ERROR, "Failed to check if %s is merged".formatted(branch.getName()), e);
        }
    }

    private static Optional<RevCommit> getCommit(RevWalk walk, Optional<Ref> ref)
            throws IOException
    {
        // HEAD of an empty repository doesn't point to any object, and branches can point to any object
        if (ref.isEmpty() || ref.orElseThrow().getObjectId() == null) {
            return Optional.empty();
        }
        if (walk.peel(walk.parseAny(ref.orElseThrow().getObjectId())) instanceof RevCommit commit) {
            return Optional.of(commit);
        }
        return Optional.empty();
    }
}
