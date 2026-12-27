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
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Iterators;
import io.airlift.slice.Slice;
import io.trino.spi.TrinoException;
import io.trino.spi.type.MapType;
import io.trino.spi.type.TypeOperators;
import org.eclipse.jgit.api.Git;
import org.eclipse.jgit.api.errors.JGitInternalException;
import org.eclipse.jgit.attributes.Attribute;
import org.eclipse.jgit.attributes.Attributes;
import org.eclipse.jgit.attributes.AttributesHandler;
import org.eclipse.jgit.attributes.AttributesNode;
import org.eclipse.jgit.attributes.AttributesNodeProvider;
import org.eclipse.jgit.lib.FileMode;
import org.eclipse.jgit.lib.ObjectId;
import org.eclipse.jgit.lib.ObjectReader;
import org.eclipse.jgit.lib.ObjectStream;
import org.eclipse.jgit.lib.Ref;
import org.eclipse.jgit.lib.Repository;
import org.eclipse.jgit.revwalk.RevCommit;
import org.eclipse.jgit.revwalk.RevWalk;
import org.eclipse.jgit.treewalk.CanonicalTreeParser;
import org.eclipse.jgit.treewalk.TreeWalk;

import java.io.IOException;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.function.Supplier;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static org.eclipse.jgit.lib.Constants.DOT_GIT_ATTRIBUTES;
import static org.eclipse.jgit.lib.Constants.OBJ_BLOB;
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
    private static final int MAX_CACHED_TREES = 16_384;
    private static final int MAX_CACHED_ATTRIBUTES = 1_024;
    private static final int MAX_CACHED_HANDLERS = 256;
    private static final Supplier<Map<String, String>> EMPTY_ATTRIBUTES = Map::of;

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
            column("object_id", VARCHAR, "Id of the file contents, the directory tree, or the submodule commit", (entry, out) -> writeSlice(out, entry.objectId())),
            column("file_name", VARCHAR, "File name", (entry, out) -> writeSlice(out, entry.fileName())),
            column("path_name", VARCHAR, "Full file path", (entry, out) -> writeString(out, entry.pathName())),
            column("attributes", ATTRIBUTES_TYPE, "Git attributes of the file from .gitattributes, true or false for attributes that are set or unset", (entry, out) -> writeVarcharMap(out, entry.attributes().get())),
            column("depth", INTEGER, "Number of parent directories of the file", (entry, out) -> writeInt(out, entry.depth())));

    public record TreeEntry(Slice commitId, FileMode fileMode, int mode, Slice objectId, Slice fileName, String pathName, int depth, Supplier<Map<String, String>> attributes) {}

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
        private final ObjectReader objectReader;
        private final TreeWalk attributesTreeWalk;
        private final OptionalInt maxDepth;
        private final Optional<List<String>> pathTargets;
        private final Map<ObjectId, ParsedTree> treeCache = createLruCache(MAX_CACHED_TREES);
        private final Map<ObjectId, AttributesNode> attributesNodeCache = createLruCache(MAX_CACHED_ATTRIBUTES);
        private final Map<ObjectId, CachedAttributesHandler> rootHandlerCache = createLruCache(MAX_CACHED_HANDLERS);
        private final Deque<TreeFrame> stack = new ArrayDeque<>();
        private final Iterator<RevCommit> commits;
        private CachedAttributesHandler defaultAttributesHandler;
        private RevCommit commit;
        private Slice commitId;
        private ObjectId commitTreeId;
        private Optional<ObjectId> commitRootAttributesId = Optional.empty();

        private TreesIterator(Repository repository, List<Ref> refs, ScanFilter filter)
        {
            this.maxDepth = filter.maxDepth();
            revWalk = new RevWalk(repository);
            revWalk.setRetainBody(false);
            objectReader = repository.newObjectReader();
            attributesTreeWalk = new TreeWalk(repository);
            attributesTreeWalk.setAttributesNodeProvider(NO_HOST_ATTRIBUTES);
            try {
                if (maxDepth.isPresent() && maxDepth.orElseThrow() < 0) {
                    this.pathTargets = Optional.empty();
                    commits = Iterators.forArray();
                    return;
                }
                if (filter.paths().isPresent()) {
                    List<String> validPaths = getValidPaths(filter.paths().orElseThrow());
                    if (validPaths.isEmpty()) {
                        this.pathTargets = Optional.empty();
                        commits = Iterators.forArray();
                        return;
                    }
                    this.pathTargets = Optional.of(validPaths);
                }
                else if (filter.pathPrefix().isPresent()) {
                    this.pathTargets = Optional.of(List.of(filter.pathPrefix().orElseThrow()));
                }
                else {
                    this.pathTargets = Optional.empty();
                }
                commits = walkCommits(revWalk, refs, filter.ids());
            }
            catch (Throwable t) {
                attributesTreeWalk.close();
                objectReader.close();
                revWalk.close();
                throw t;
            }
        }

        @Override
        protected TreeEntry computeNext()
        {
            try {
                while (true) {
                    if (stack.isEmpty()) {
                        if (!commits.hasNext()) {
                            return endOfData();
                        }
                        commit = commits.next();
                        commitId = utf8Slice(commit.getName());
                        commitTreeId = commit.getTree().copy();
                        ParsedTree rootTree = loadTree(commitTreeId);
                        commitRootAttributesId = rootTree.gitAttributesBlobId();
                        List<AttributesLayer> rootLayers = rootTree.gitAttributesBlobId().isPresent()
                                ? List.of(new AttributesLayer(0, rootTree.gitAttributesBlobId().orElseThrow()))
                                : List.of();
                        stack.push(new TreeFrame(rootTree, "", 0, rootLayers));
                        continue;
                    }

                    TreeFrame frame = stack.peek();
                    if (!frame.hasNext()) {
                        stack.pop();
                        continue;
                    }

                    ParsedTreeEntry entry = frame.next();
                    String path = frame.pathPrefix().isEmpty() ? entry.name() : frame.pathPrefix() + entry.name();
                    boolean isSubtree = entry.fileMode() == FileMode.TREE;
                    if (!matchesTargets(path, isSubtree)) {
                        continue;
                    }

                    List<AttributesLayer> currentLayers = frame.attributesLayers();
                    if (isSubtree && (maxDepth.isEmpty() || frame.depth() < maxDepth.orElseThrow())) {
                        ParsedTree childTree = loadTree(entry.objectId());
                        String childPrefix = path + "/";
                        List<AttributesLayer> childLayers = childTree.gitAttributesBlobId().isPresent()
                                ? appendLayer(currentLayers, new AttributesLayer(childPrefix.length(), childTree.gitAttributesBlobId().orElseThrow()))
                                : currentLayers;
                        stack.push(new TreeFrame(childTree, childPrefix, frame.depth() + 1, childLayers));
                    }

                    Supplier<Map<String, String>> attributes;
                    if (currentLayers.isEmpty()) {
                        attributes = EMPTY_ATTRIBUTES;
                    }
                    else {
                        String commitName = commit.getName();
                        ObjectId rootTreeId = commitTreeId;
                        Optional<ObjectId> rootAttributesId = commitRootAttributesId;
                        attributes = Suppliers.memoize(() -> readAttributes(commitName, rootTreeId, rootAttributesId, currentLayers, path, isSubtree));
                    }

                    return new TreeEntry(
                            commitId,
                            entry.fileMode(),
                            entry.rawMode(),
                            entry.objectIdSlice(),
                            entry.nameSlice(),
                            path,
                            frame.depth(),
                            attributes);
                }
            }
            catch (IOException e) {
                throw new TrinoException(GIT_READ_ERROR, "Failed to read the tree of commit " + commit.getName(), e);
            }
        }

        private ParsedTree loadTree(ObjectId treeId)
                throws IOException
        {
            ParsedTree cached = treeCache.get(treeId);
            if (cached != null) {
                return cached;
            }
            CanonicalTreeParser parser = new CanonicalTreeParser(null, objectReader, treeId);
            ImmutableList.Builder<ParsedTreeEntry> entries = ImmutableList.builder();
            Optional<ObjectId> gitAttributesBlobId = Optional.empty();
            while (!parser.eof()) {
                FileMode fileMode = parser.getEntryFileMode();
                int rawMode = parser.getEntryRawMode();
                ObjectId entryId = parser.getEntryObjectId();
                String name = parser.getEntryPathString();
                if (name.equals(DOT_GIT_ATTRIBUTES) && (rawMode & FileMode.TYPE_MASK) == FileMode.TYPE_FILE) {
                    gitAttributesBlobId = Optional.of(entryId);
                }
                entries.add(new ParsedTreeEntry(fileMode, rawMode, entryId, utf8Slice(entryId.getName()), name, utf8Slice(name)));
                parser.next();
            }
            ParsedTree parsed = new ParsedTree(entries.build(), gitAttributesBlobId);
            treeCache.put(treeId, parsed);
            return parsed;
        }

        private Map<String, String> readAttributes(
                String commitName,
                ObjectId rootTreeId,
                Optional<ObjectId> rootAttributesId,
                List<AttributesLayer> layers,
                String path,
                boolean isDirectory)
        {
            ImmutableMap.Builder<String, String> attributes = ImmutableMap.builder();
            try {
                CachedAttributesHandler handler = getAttributesHandler(rootTreeId, rootAttributesId);
                Attributes resolved = handler.evaluate(layers, path, isDirectory, this::loadAttributesNode);
                for (Attribute attribute : resolved.getAll()) {
                    attributes.put(attribute.getKey(), switch (attribute.getState()) {
                        case SET -> "true";
                        case UNSET -> "false";
                        case CUSTOM -> attribute.getValue();
                        // unspecified attributes are not returned by getAll()
                        case UNSPECIFIED -> throw new IllegalStateException("Unexpected unspecified attribute " + attribute.getKey());
                    });
                }
            }
            catch (IOException | JGitInternalException e) {
                throw new TrinoException(GIT_READ_ERROR, "Failed to read attributes of commit " + commitName, e);
            }
            return attributes.buildOrThrow();
        }

        private CachedAttributesHandler getAttributesHandler(ObjectId rootTreeId, Optional<ObjectId> rootAttributesId)
                throws IOException
        {
            if (rootAttributesId.isEmpty()) {
                if (defaultAttributesHandler == null) {
                    defaultAttributesHandler = new CachedAttributesHandler(attributesTreeWalk, () -> null);
                }
                return defaultAttributesHandler;
            }
            ObjectId attrId = rootAttributesId.orElseThrow();
            CachedAttributesHandler cached = rootHandlerCache.get(attrId);
            if (cached != null) {
                return cached;
            }
            CanonicalTreeParser rootParser = new CanonicalTreeParser(null, objectReader, rootTreeId);
            CachedAttributesHandler handler = new CachedAttributesHandler(attributesTreeWalk, () -> rootParser);
            rootHandlerCache.put(attrId, handler);
            return handler;
        }

        private AttributesNode loadAttributesNode(ObjectId blobId)
                throws IOException
        {
            AttributesNode cached = attributesNodeCache.get(blobId);
            if (cached != null) {
                return cached;
            }
            AttributesNode node = new AttributesNode();
            try (ObjectStream stream = objectReader.open(blobId, OBJ_BLOB).openStream()) {
                node.parse(stream);
            }
            attributesNodeCache.put(blobId, node);
            return node;
        }

        private boolean matchesTargets(String path, boolean isSubtree)
        {
            if (pathTargets.isEmpty()) {
                return true;
            }
            for (String target : pathTargets.orElseThrow()) {
                if (path.equals(target) || isPathDescendant(path, target)) {
                    return true;
                }
                if (isSubtree && isPathDescendant(target, path)) {
                    return true;
                }
            }
            return false;
        }

        private static boolean isPathDescendant(String path, String ancestor)
        {
            return path.length() > ancestor.length()
                    && path.startsWith(ancestor)
                    && path.charAt(ancestor.length()) == '/';
        }

        private static List<AttributesLayer> appendLayer(List<AttributesLayer> existing, AttributesLayer added)
        {
            return ImmutableList.<AttributesLayer>builderWithExpectedSize(existing.size() + 1)
                    .addAll(existing)
                    .add(added)
                    .build();
        }

        private static <K, V> Map<K, V> createLruCache(int maxEntries)
        {
            return new LinkedHashMap<>(Math.min(256, maxEntries), 0.75f, true)
            {
                @Override
                protected boolean removeEldestEntry(Map.Entry<K, V> eldest)
                {
                    return size() > maxEntries;
                }
            };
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
            attributesTreeWalk.close();
            objectReader.close();
            revWalk.close();
        }
    }

    private record ParsedTree(List<ParsedTreeEntry> entries, Optional<ObjectId> gitAttributesBlobId) {}

    private record ParsedTreeEntry(FileMode fileMode, int rawMode, ObjectId objectId, Slice objectIdSlice, String name, Slice nameSlice) {}

    private record AttributesLayer(int prefixLength, ObjectId blobId) {}

    @FunctionalInterface
    private interface AttributesLoader
    {
        AttributesNode load(ObjectId blobId)
                throws IOException;
    }

    private static final class TreeFrame
    {
        private final ParsedTree tree;
        private final String pathPrefix;
        private final int depth;
        private final List<AttributesLayer> attributesLayers;
        private int index;

        private TreeFrame(ParsedTree tree, String pathPrefix, int depth, List<AttributesLayer> attributesLayers)
        {
            this.tree = tree;
            this.pathPrefix = pathPrefix;
            this.depth = depth;
            this.attributesLayers = attributesLayers;
        }

        private boolean hasNext()
        {
            return index < tree.entries().size();
        }

        private ParsedTreeEntry next()
        {
            return tree.entries().get(index++);
        }

        private String pathPrefix()
        {
            return pathPrefix;
        }

        private int depth()
        {
            return depth;
        }

        private List<AttributesLayer> attributesLayers()
        {
            return attributesLayers;
        }
    }

    private static final class CachedAttributesHandler
            extends AttributesHandler
    {
        private CachedAttributesHandler(TreeWalk treeWalk, Supplier<CanonicalTreeParser> rootParser)
                throws IOException
        {
            super(treeWalk, rootParser);
        }

        private Attributes evaluate(List<AttributesLayer> layers, String fullPath, boolean isDirectory, AttributesLoader loader)
                throws IOException
        {
            Attributes attributes = new Attributes();
            for (int i = layers.size() - 1; i >= 0; i--) {
                AttributesLayer layer = layers.get(i);
                String relativePath = layer.prefixLength() == 0 ? fullPath : fullPath.substring(layer.prefixLength());
                mergeAttributes(loader.load(layer.blobId()), relativePath, isDirectory, attributes);
            }
            return attributes;
        }
    }
}
