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
import org.eclipse.jgit.api.Git;
import org.eclipse.jgit.errors.MissingObjectException;
import org.eclipse.jgit.lib.Constants;
import org.eclipse.jgit.lib.ObjectId;
import org.eclipse.jgit.lib.Ref;
import org.eclipse.jgit.lib.Repository;
import org.eclipse.jgit.revwalk.RevObject;
import org.eclipse.jgit.revwalk.RevWalk;

import java.io.IOException;
import java.util.Comparator;
import java.util.Iterator;
import java.util.List;
import java.util.Optional;
import java.util.function.Supplier;

import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static org.eclipse.jgit.lib.Constants.HEAD;
import static org.eclipse.jgit.lib.Constants.R_HEADS;
import static org.eclipse.jgit.lib.Constants.R_NOTES;
import static org.eclipse.jgit.lib.Constants.R_REMOTES;
import static org.eclipse.jgit.lib.Constants.R_TAGS;
import static pl.net.was.trino.git.ColumnValues.writeBoolean;
import static pl.net.was.trino.git.ColumnValues.writeOptionalString;
import static pl.net.was.trino.git.ColumnValues.writeString;
import static pl.net.was.trino.git.GitErrorCode.GIT_READ_ERROR;
import static pl.net.was.trino.git.TableColumn.column;

public class RefsTable
        implements GitTableReader<RefsTable.RefRow>
{
    private static final List<TableColumn<RefRow>> COLUMNS = List.of(
            column("name", VARCHAR, "Full ref name, like HEAD or refs/heads/main", (row, out) -> writeString(out, row.ref().getName())),
            column("ref_type", VARCHAR, "Ref namespace: head, branch, tag, remote, note, pull, replace, or other", (row, out) -> writeString(out, classifyRefType(row.ref().getName()))),
            column("object_id", VARCHAR, "Direct object id pointed to by the ref, NULL for unborn refs", (row, out) -> writeOptionalString(out, Optional.ofNullable(row.ref().getObjectId()).map(ObjectId::getName))),
            column("peeled_object_id", VARCHAR, "Peeled target object id after dereferencing tag objects, NULL for unborn refs", (row, out) -> writeOptionalString(out, row.target().get().peeledObjectId())),
            column("target_type", VARCHAR, "Git object type of the peeled target: commit, tree, blob, or tag", (row, out) -> writeOptionalString(out, row.target().get().targetType())),
            column("is_symbolic", BOOLEAN, "Whether the ref is a symbolic reference", (row, out) -> writeBoolean(out, row.ref().isSymbolic())),
            column("symbolic_target", VARCHAR, "Target ref name when is_symbolic is true, NULL otherwise", (row, out) -> writeOptionalString(out, row.ref().isSymbolic() ? Optional.of(row.ref().getTarget().getName()) : Optional.empty())));

    record RefRow(Ref ref, Supplier<PeeledTarget> target) {}

    record PeeledTarget(Optional<String> peeledObjectId, Optional<String> targetType)
    {
        private static final PeeledTarget EMPTY = new PeeledTarget(Optional.empty(), Optional.empty());
    }

    @Override
    public List<TableColumn<RefRow>> getColumns()
    {
        return COLUMNS;
    }

    @Override
    public RowIterator<RefRow> read(Git repo, List<Ref> refs, ScanFilter filter)
    {
        Repository repository = repo.getRepository();
        RevWalk walk = new RevWalk(repository);
        walk.setRetainBody(false);
        Iterator<Ref> selected = refs.stream()
                .filter(ref -> filter.refNames().map(names -> names.contains(ref.getName())).orElse(true))
                .sorted(Comparator.comparing(Ref::getName))
                .iterator();
        return RowIterator.of(selected, ref -> new RefRow(ref, Suppliers.memoize(() -> readTarget(repository, walk, ref))), walk::close);
    }

    static String classifyRefType(String name)
    {
        if (HEAD.equals(name)) {
            return "head";
        }
        if (name.startsWith(R_HEADS)) {
            return "branch";
        }
        if (name.startsWith(R_TAGS)) {
            return "tag";
        }
        if (name.startsWith(R_REMOTES)) {
            return "remote";
        }
        if (name.startsWith(R_NOTES)) {
            return "note";
        }
        if (name.startsWith("refs/pull/") || name.startsWith("refs/merge-requests/")) {
            return "pull";
        }
        if (name.startsWith("refs/replace/")) {
            return "replace";
        }
        return "other";
    }

    private static PeeledTarget readTarget(Repository repository, RevWalk walk, Ref ref)
    {
        ObjectId objectId = ref.getObjectId();
        if (objectId == null) {
            return PeeledTarget.EMPTY;
        }
        try {
            RevObject peeled = TagsTable.peelTagChain(walk, walk.parseAny(objectId));
            return new PeeledTarget(Optional.of(peeled.getName()), Optional.of(Constants.typeString(peeled.getType())));
        }
        catch (MissingObjectException e) {
            if (isFilteredClone(repository)) {
                throw new TrinoException(
                        NOT_SUPPORTED,
                        "Ref '%s' points to an omitted object in this filtered partial clone".formatted(ref.getName()),
                        e);
            }
            throw new TrinoException(GIT_READ_ERROR, "Failed to read ref " + ref.getName(), e);
        }
        catch (IOException e) {
            throw new TrinoException(GIT_READ_ERROR, "Failed to read ref " + ref.getName(), e);
        }
    }

    private static boolean isFilteredClone(Repository repository)
    {
        String partialClone = repository.getConfig().getString("extensions", null, "partialClone");
        if (partialClone != null && !partialClone.isEmpty()) {
            return true;
        }
        for (String remote : repository.getConfig().getSubsections("remote")) {
            if (repository.getConfig().getString("remote", remote, "partialclonefilter") != null
                    || repository.getConfig().getBoolean("remote", remote, "promisor", false)) {
                return true;
            }
        }
        return false;
    }
}
