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
import io.trino.spi.type.RowType;
import org.eclipse.jgit.api.Git;
import org.eclipse.jgit.errors.MissingObjectException;
import org.eclipse.jgit.lib.Constants;
import org.eclipse.jgit.lib.PersonIdent;
import org.eclipse.jgit.lib.Ref;
import org.eclipse.jgit.lib.Repository;
import org.eclipse.jgit.revwalk.RevObject;
import org.eclipse.jgit.revwalk.RevTag;
import org.eclipse.jgit.revwalk.RevWalk;

import java.io.IOException;
import java.util.Comparator;
import java.util.Iterator;
import java.util.List;
import java.util.Optional;
import java.util.function.Supplier;

import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_SECONDS;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static org.eclipse.jgit.lib.Constants.OBJ_COMMIT;
import static org.eclipse.jgit.lib.Constants.R_TAGS;
import static pl.net.was.trino.git.ColumnValues.writeBoolean;
import static pl.net.was.trino.git.ColumnValues.writeOptionalString;
import static pl.net.was.trino.git.ColumnValues.writeOptionalTimestamp;
import static pl.net.was.trino.git.ColumnValues.writeString;
import static pl.net.was.trino.git.ColumnValues.writeVarcharRow;
import static pl.net.was.trino.git.GitErrorCode.GIT_READ_ERROR;
import static pl.net.was.trino.git.TableColumn.column;

public class TagsTable
        implements GitTableReader<TagsTable.Tag>
{
    static final RowType MERGE_ROW_ID_TYPE = RowType.from(List.of(
            RowType.field("name", VARCHAR),
            RowType.field("object_id", VARCHAR)));

    private static final TableColumn<Tag> MERGE_ROW_ID_COLUMN = column(
            MERGE_ROW_ID_COLUMN_NAME,
            MERGE_ROW_ID_TYPE,
            "Merge row identity",
            (tag, out) -> writeVarcharRow(out, tag.ref().getName(), tag.ref().getObjectId().getName()));

    private static final List<TableColumn<Tag>> COLUMNS = List.of(
            column("object_id", VARCHAR, "Id of the object the tag points to: a tag object, commit, tree, or blob", (tag, out) -> writeString(out, tag.ref().getObjectId().getName())),
            column("commit_id", VARCHAR, "Id of the tagged commit, NULL if the tag points to a tree or a blob", (tag, out) -> writeOptionalString(out, tag.target().get().commitId())),
            column("name", VARCHAR, "Full ref name, like refs/tags/v1.0", (tag, out) -> writeString(out, tag.ref().getName())),
            column("tag_time", TIMESTAMP_TZ_SECONDS, "Time of an annotated tag, NULL for lightweight tags and tags without one", (tag, out) -> writeOptionalTimestamp(out, tag.tagger().get())),
            column("is_annotated", BOOLEAN, "Whether the tag is an annotated tag object", (tag, out) -> writeBoolean(out, tag.target().get().annotated())),
            column("target_type", VARCHAR, "Git object type of the tagged target: commit, tree, blob, or tag", (tag, out) -> writeString(out, tag.target().get().targetType())),
            column("tagger_name", VARCHAR, "Tagger name for annotated tags, NULL otherwise", (tag, out) -> writeOptionalString(out, tag.tagger().get().map(PersonIdent::getName))),
            column("tagger_email", VARCHAR, "Tagger email for annotated tags, NULL otherwise", (tag, out) -> writeOptionalString(out, tag.tagger().get().map(PersonIdent::getEmailAddress))),
            column("message", VARCHAR, "Message of an annotated tag, NULL for lightweight tags", (tag, out) -> writeOptionalString(out, tag.message().get())),
            column("is_signed", BOOLEAN, "Whether an annotated tag contains a cryptographic signature", (tag, out) -> writeBoolean(out, GitSignatures.isSigned(tag.rawSignature().get()))),
            column("signature", VARCHAR, "Raw cryptographic signature payload of an annotated tag, NULL if unsigned", (tag, out) -> writeOptionalString(out, GitSignatures.signatureText(tag.rawSignature().get()))));

    record Tag(
            Ref ref,
            Supplier<Target> target,
            Supplier<Optional<PersonIdent>> tagger,
            Supplier<Optional<String>> message,
            Supplier<byte[]> rawSignature) {}

    record Target(Optional<String> commitId, boolean annotated, String targetType, Optional<RevTag> revTag) {}

    @Override
    public List<TableColumn<Tag>> getColumns()
    {
        return COLUMNS;
    }

    @Override
    public Optional<TableColumn<Tag>> getMergeRowIdColumn()
    {
        return Optional.of(MERGE_ROW_ID_COLUMN);
    }

    @Override
    public RowIterator<Tag> read(Git repo, List<Ref> refs, ScanFilter filter)
    {
        return new TagsIterator(repo.getRepository(), refs, filter);
    }

    /**
     * Dereferences nested tag objects without requiring the final target blob or tree to exist in a partial clone.
     */
    static RevObject peelTagChain(RevWalk walk, RevObject object)
            throws IOException
    {
        RevObject current = object;
        while (current instanceof RevTag revTag) {
            RevObject next = revTag.getObject();
            if (next instanceof RevTag) {
                walk.parseHeaders(next);
            }
            current = next;
        }
        return current;
    }

    static boolean isFilteredClone(Repository repository)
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

    private static final class TagsIterator
            extends AbstractIterator<Tag>
            implements RowIterator<Tag>
    {
        private final Repository repository;
        private final RevWalk walk;
        private final Iterator<Ref> tags;
        private RevTag previousTag;

        private TagsIterator(Repository repository, List<Ref> refs, ScanFilter filter)
        {
            this.repository = repository;
            this.walk = new RevWalk(repository);
            this.tags = refs.stream()
                    .filter(ref -> ref.getName().startsWith(R_TAGS) && ref.getObjectId() != null)
                    .filter(ref -> filter.refNames().map(names -> names.contains(ref.getName())).orElse(true))
                    .sorted(Comparator.comparing(Ref::getName))
                    .iterator();
        }

        @Override
        protected Tag computeNext()
        {
            disposePreviousTag();
            if (!tags.hasNext()) {
                return endOfData();
            }
            Ref tagRef = tags.next();
            Supplier<Target> target = Suppliers.memoize(() -> readTarget(tagRef));
            // tags made before git added tagger information don't have it
            Supplier<Optional<PersonIdent>> tagger = Suppliers.memoize(() -> target.get().revTag().map(RevTag::getTaggerIdent));
            Supplier<Optional<String>> message = Suppliers.memoize(() -> target.get().revTag().map(RevTag::getFullMessage));
            Supplier<byte[]> rawSignature = Suppliers.memoize(() -> target.get().revTag().map(RevTag::getRawGpgSignature).orElse(null));
            return new Tag(tagRef, target, tagger, message, rawSignature);
        }

        private Target readTarget(Ref tag)
        {
            try {
                RevObject object = walk.parseAny(tag.getObjectId());
                // tags can point to other tags, trees or blobs
                RevObject peeled = peelTagChain(walk, object);
                Optional<String> commitId = peeled.getType() == OBJ_COMMIT ? Optional.of(peeled.getName()) : Optional.empty();
                if (object instanceof RevTag revTag) {
                    walk.parseBody(revTag);
                    previousTag = revTag;
                    String targetType = Constants.typeString(revTag.getObject().getType());
                    return new Target(commitId, true, targetType, Optional.of(revTag));
                }
                return new Target(commitId, false, Constants.typeString(object.getType()), Optional.empty());
            }
            catch (MissingObjectException e) {
                if (isFilteredClone(repository)) {
                    throw new TrinoException(
                            NOT_SUPPORTED,
                            "Tag '%s' points to an omitted object in this filtered partial clone".formatted(tag.getName()),
                            e);
                }
                throw new TrinoException(GIT_READ_ERROR, "Failed to read tag " + tag.getName(), e);
            }
            catch (IOException e) {
                throw new TrinoException(GIT_READ_ERROR, "Failed to read tag " + tag.getName(), e);
            }
        }

        private void disposePreviousTag()
        {
            if (previousTag != null) {
                previousTag.disposeBody();
                previousTag = null;
            }
        }

        @Override
        public void close()
        {
            disposePreviousTag();
            walk.close();
        }
    }
}
