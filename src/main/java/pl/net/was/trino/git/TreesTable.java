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
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Iterators;
import io.airlift.slice.Slice;
import io.trino.spi.TrinoException;
import io.trino.spi.type.MapType;
import io.trino.spi.type.TypeOperators;
import org.eclipse.jgit.api.Git;
import org.eclipse.jgit.api.errors.JGitInternalException;
import org.eclipse.jgit.attributes.Attribute;
import org.eclipse.jgit.attributes.AttributesNode;
import org.eclipse.jgit.attributes.AttributesNodeProvider;
import org.eclipse.jgit.lib.FileMode;
import org.eclipse.jgit.lib.Ref;
import org.eclipse.jgit.lib.Repository;
import org.eclipse.jgit.revwalk.RevCommit;
import org.eclipse.jgit.revwalk.RevWalk;
import org.eclipse.jgit.treewalk.TreeWalk;
import org.eclipse.jgit.treewalk.filter.PathFilterGroup;

import java.io.IOException;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.OptionalInt;
import java.util.function.Supplier;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static pl.net.was.trino.git.ColumnValues.writeInt;
import static pl.net.was.trino.git.ColumnValues.writeSlice;
import static pl.net.was.trino.git.ColumnValues.writeString;
import static pl.net.was.trino.git.ColumnValues.writeVarcharMap;
import static pl.net.was.trino.git.CommitWalks.walkCommits;
import static pl.net.was.trino.git.GitErrorCode.GIT_READ_ERROR;
import static pl.net.was.trino.git.TableColumn.column;

public class TreesTable
        implements GitTableReader<TreesTable.TreeEntry>
{
    private static final AttributesNodeProvider NO_HOST_ATTRIBUTES = new AttributesNodeProvider()
    {
        @Override
        public AttributesNode getInfoAttributesNode()
        {
            return null;
        }

        @Override
        public AttributesNode getGlobalAttributesNode()
        {
            return null;
        }
    };
    private static final MapType ATTRIBUTES_TYPE = new MapType(VARCHAR, VARCHAR, new TypeOperators());
    private static final Slice UNKNOWN_FILE_MODE = utf8Slice("unknown");
    private static final Map<FileMode, Slice> FILE_MODES = Map.of(
            FileMode.REGULAR_FILE, utf8Slice("file"),
            FileMode.EXECUTABLE_FILE, utf8Slice("executable"),
            FileMode.SYMLINK, utf8Slice("symlink"),
            FileMode.GITLINK, utf8Slice("submodule"),
            FileMode.TREE, utf8Slice("directory"));
    private static final Map<Integer, Slice> OCTAL_MODES = Map.of(
            FileMode.REGULAR_FILE.getBits(), utf8Slice("100644"),
            FileMode.EXECUTABLE_FILE.getBits(), utf8Slice("100755"),
            FileMode.SYMLINK.getBits(), utf8Slice("120000"),
            FileMode.GITLINK.getBits(), utf8Slice("160000"),
            FileMode.TREE.getBits(), utf8Slice("040000"));
    private static final List<TableColumn<TreeEntry>> COLUMNS = List.of(
            column("commit_id", VARCHAR, "Commit id", (entry, out) -> writeSlice(out, entry.commitId())),
            // there are also deprecated modes, used only by very old versions of git
            column("file_mode", VARCHAR, "One of file, executable, symlink, submodule, directory", (entry, out) -> writeSlice(out, FILE_MODES.getOrDefault(entry.fileMode(), UNKNOWN_FILE_MODE))),
            // like git ls-tree
            column("mode", VARCHAR, "Raw file mode in octal, like 100644, the same as in git ls-tree", (entry, out) -> writeSlice(out, formatMode(entry.mode()))),
            column("object_id", VARCHAR, "Id of the file contents, the directory tree, or the submodule commit", (entry, out) -> writeString(out, entry.objectId())),
            column("file_name", VARCHAR, "File name", (entry, out) -> writeString(out, entry.fileName())),
            column("path_name", VARCHAR, "Full file path", (entry, out) -> writeString(out, entry.pathName())),
            column("attributes", ATTRIBUTES_TYPE, "Git attributes of the file from .gitattributes, true or false for attributes that are set or unset", (entry, out) -> writeVarcharMap(out, entry.attributes().get())),
            column("depth", INTEGER, "Number of parent directories of the file", (entry, out) -> writeInt(out, entry.depth())));

    public record TreeEntry(Slice commitId, FileMode fileMode, int mode, String objectId, String fileName, String pathName, int depth, Supplier<Map<String, String>> attributes) {}

    private static Slice formatMode(int mode)
    {
        Slice cached = OCTAL_MODES.get(mode);
        return cached != null ? cached : utf8Slice("%06o".formatted(mode));
    }

    @Override
    public List<TableColumn<TreeEntry>> getColumns()
    {
        return COLUMNS;
    }

    @Override
    public RowIterator<TreeEntry> read(Git repo, List<Ref> refs, ScanFilter filter)
    {
        return new TreesIterator(repo.getRepository(), refs, filter);
    }

    private static final class TreesIterator
            extends AbstractIterator<TreeEntry>
            implements RowIterator<TreeEntry>
    {
        private final RevWalk revWalk;
        private final TreeWalk treeWalk;
        private final OptionalInt maxDepth;
        private Iterator<RevCommit> commits;
        private RevCommit commit;
        private Slice commitId;

        private TreesIterator(Repository repository, List<Ref> refs, ScanFilter filter)
        {
            this.maxDepth = filter.maxDepth();
            revWalk = new RevWalk(repository);
            revWalk.setRetainBody(false);
            // subtrees are entered explicitly, to return directories before their contents
            treeWalk = new TreeWalk(repository);
            try {
                if (maxDepth.isPresent() && maxDepth.orElseThrow() < 0) {
                    commits = Iterators.forArray();
                    return;
                }
                commits = walkCommits(revWalk, refs, filter.ids());
                treeWalk.setAttributesNodeProvider(NO_HOST_ATTRIBUTES);
                // directories containing these paths are returned too, so the filter is not enforced
                if (filter.paths().isPresent()) {
                    List<String> validPaths = getValidPaths(filter.paths().orElseThrow());
                    if (validPaths.isEmpty()) {
                        commits = Iterators.forArray();
                        return;
                    }
                    treeWalk.setFilter(PathFilterGroup.createFromStrings(validPaths));
                }
                else if (filter.pathPrefix().isPresent()) {
                    treeWalk.setFilter(PathFilterGroup.createFromStrings(List.of(filter.pathPrefix().orElseThrow())));
                }
            }
            catch (Throwable t) {
                treeWalk.close();
                revWalk.close();
                throw t;
            }
        }

        @Override
        protected TreeEntry computeNext()
        {
            try {
                if (commit != null && treeWalk.isSubtree() && (maxDepth.isEmpty() || treeWalk.getDepth() < maxDepth.orElseThrow())) {
                    treeWalk.enterSubtree();
                }
                // commits can have empty trees, like an orphan branch with an empty first commit
                while (commit == null || !treeWalk.next()) {
                    if (!commits.hasNext()) {
                        return endOfData();
                    }
                    commit = commits.next();
                    commitId = utf8Slice(commit.getName());
                    treeWalk.reset(commit.getTree());
                }
            }
            catch (IOException e) {
                throw new TrinoException(GIT_READ_ERROR, "Failed to read the tree of commit " + commit.getName(), e);
            }
            return new TreeEntry(
                    commitId,
                    treeWalk.getFileMode(),
                    treeWalk.getRawMode(0),
                    treeWalk.getObjectId(0).getName(),
                    treeWalk.getNameString(),
                    treeWalk.getPathString(),
                    treeWalk.getDepth(),
                    Suppliers.memoize(this::readAttributes));
        }

        private Map<String, String> readAttributes()
        {
            ImmutableMap.Builder<String, String> attributes = ImmutableMap.builder();
            try {
                for (Attribute attribute : treeWalk.getAttributes().getAll()) {
                    attributes.put(attribute.getKey(), switch (attribute.getState()) {
                        case SET -> "true";
                        case UNSET -> "false";
                        case CUSTOM -> attribute.getValue();
                        // unspecified attributes are not returned by getAll()
                        case UNSPECIFIED -> throw new IllegalStateException("Unexpected unspecified attribute " + attribute.getKey());
                    });
                }
            }
            catch (JGitInternalException e) {
                throw new TrinoException(GIT_READ_ERROR, "Failed to read attributes of commit " + commit.getName(), e);
            }
            return attributes.buildOrThrow();
        }

        private static List<String> getValidPaths(List<String> paths)
        {
            // paths that are empty, or start or end with a slash, can't match any file
            return paths.stream()
                    .filter(path -> !path.isEmpty() && !path.startsWith("/") && !path.endsWith("/"))
                    .collect(toImmutableList());
        }

        @Override
        public void close()
        {
            treeWalk.close();
            revWalk.close();
        }
    }
}
