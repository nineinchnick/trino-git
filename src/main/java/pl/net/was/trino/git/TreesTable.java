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
import io.airlift.slice.Slices;
import io.trino.spi.TrinoException;
import io.trino.spi.type.MapType;
import io.trino.spi.type.TypeManager;
import org.eclipse.jgit.api.Git;
import org.eclipse.jgit.api.errors.JGitInternalException;
import org.eclipse.jgit.attributes.Attribute;
import org.eclipse.jgit.attributes.Attributes;
import org.eclipse.jgit.attributes.AttributesHandler;
import org.eclipse.jgit.attributes.AttributesNode;
import org.eclipse.jgit.attributes.AttributesNodeProvider;
import org.eclipse.jgit.lib.FileMode;
import org.eclipse.jgit.lib.ObjectId;
import org.eclipse.jgit.lib.ObjectLoader;
import org.eclipse.jgit.lib.ObjectReader;
import org.eclipse.jgit.lib.ObjectStream;
import org.eclipse.jgit.lib.Ref;
import org.eclipse.jgit.lib.Repository;
import org.eclipse.jgit.revwalk.RevCommit;
import org.eclipse.jgit.revwalk.RevWalk;
import org.eclipse.jgit.treewalk.CanonicalTreeParser;
import org.eclipse.jgit.treewalk.TreeWalk;
import org.eclipse.jgit.util.RawParseUtils;

import java.io.IOException;
import java.util.ArrayDeque;
import java.util.Arrays;
import java.util.Collections;
import java.util.Deque;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.function.Supplier;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.airlift.slice.SizeOf.estimatedSizeOf;
import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.SizeOf.sizeOf;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static java.nio.charset.StandardCharsets.ISO_8859_1;
import static java.util.Objects.requireNonNull;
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
    private static final long MAX_TREE_CACHE_BYTES = 16L * 1024 * 1024;
    private static final int MAX_CACHED_ATTRIBUTES = 1_024;
    private static final long MAX_ATTRIBUTES_CACHE_BYTES = 2L * 1024 * 1024;
    private static final int MAX_CACHED_HANDLERS = 256;
    private static final long MAX_HANDLER_CACHE_BYTES = 512L * 1024;
    private static final long HANDLER_ESTIMATED_BYTES = 2048L;
    private static final long MAP_ENTRY_OVERHEAD_BYTES = 64L;
    private static final byte[] EMPTY_BYTES = new byte[0];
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

    private final List<TableColumn<TreeEntry>> columns;

    public TreesTable(TypeManager typeManager)
    {
        MapType attributesType = new MapType(VARCHAR, VARCHAR, requireNonNull(typeManager, "typeManager is null").getTypeOperators());
        this.columns = List.of(
                column("commit_id", VARCHAR, "Commit id", (entry, out) -> writeSlice(out, entry.commitId())),
                // there are also deprecated modes, used only by very old versions of git
                column("file_mode", VARCHAR, "One of file, executable, symlink, submodule, directory", (entry, out) -> writeSlice(out, FILE_MODES.getOrDefault(entry.fileMode(), UNKNOWN_FILE_MODE))),
                // like git ls-tree
                column("mode", VARCHAR, "Raw file mode in octal, like 100644, the same as in git ls-tree", (entry, out) -> writeSlice(out, formatMode(entry.mode()))),
                column("object_id", VARCHAR, "Id of the file contents, the directory tree, or the submodule commit", (entry, out) -> writeSlice(out, entry.objectId())),
                column("file_name", VARCHAR, "File name", (entry, out) -> writeSlice(out, entry.fileName())),
                column("path_name", VARCHAR, "Full file path", (entry, out) -> writeString(out, entry.pathName())),
                column("attributes", attributesType, "Git attributes of the file from .gitattributes, true or false for attributes that are set or unset", (entry, out) -> writeVarcharMap(out, entry.attributes().get())),
                column("depth", INTEGER, "Number of parent directories of the file", (entry, out) -> writeInt(out, entry.depth())));
    }

    public record TreeEntry(Slice commitId, FileMode fileMode, int mode, Slice objectId, Slice fileName, String pathName, Slice rawPath, int depth, Supplier<Map<String, String>> attributes) {}

    static boolean matchesPathTargets(String path, byte[] fullPathBytes, boolean isSubtree, List<String> targets)
    {
        String fallbackPath = null;
        for (String target : targets) {
            if (path.equals(target) || isPathDescendant(path, target)) {
                return true;
            }
            if (isSubtree && isPathDescendant(target, path)) {
                return true;
            }
            // a valid UTF-8 directory with non-ASCII bytes can decode as ISO-8859-1 when concatenated with an invalid-UTF-8 child
            if (isSubtree && hasNonAscii(fullPathBytes)) {
                if (fallbackPath == null) {
                    fallbackPath = new String(fullPathBytes, ISO_8859_1);
                }
                if (fallbackPath.equals(target) || isPathDescendant(fallbackPath, target) || isPathDescendant(target, fallbackPath)) {
                    return true;
                }
            }
        }
        return false;
    }

    private static boolean hasNonAscii(byte[] bytes)
    {
        for (byte value : bytes) {
            if (value < 0) {
                return true;
            }
        }
        return false;
    }

    private static boolean isPathDescendant(String candidate, String directory)
    {
        return candidate.length() > directory.length()
                && candidate.startsWith(directory)
                && candidate.charAt(directory.length()) == '/';
    }

    static Slice formatFileMode(FileMode fileMode)
    {
        return FILE_MODES.getOrDefault(fileMode, UNKNOWN_FILE_MODE);
    }

    static Slice formatMode(int mode)
    {
        Slice cached = OCTAL_MODES.get(mode);
        return cached != null ? cached : utf8Slice("%06o".formatted(mode));
    }

    @Override
    public List<TableColumn<TreeEntry>> getColumns()
    {
        return columns;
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
        private final ByteBoundedLruCache<ObjectId, ParsedTree> treeCache =
                new ByteBoundedLruCache<>(MAX_CACHED_TREES, MAX_TREE_CACHE_BYTES);
        private final ByteBoundedLruCache<ObjectId, AttributesNode> attributesNodeCache =
                new ByteBoundedLruCache<>(MAX_CACHED_ATTRIBUTES, MAX_ATTRIBUTES_CACHE_BYTES);
        private final ByteBoundedLruCache<ObjectId, CachedAttributesHandler> rootHandlerCache =
                new ByteBoundedLruCache<>(MAX_CACHED_HANDLERS, MAX_HANDLER_CACHE_BYTES);
        private final Deque<TreeFrame> stack = new ArrayDeque<>();
        private final Iterator<RevCommit> commits;
        private CachedAttributesHandler defaultAttributesHandler;
        private ObjectId activeRootAttributesId;
        private CachedAttributesHandler activeRootHandler;
        private long activeRootHandlerBytes;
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
        public long getRetainedSizeInBytes()
        {
            long total = treeCache.retainedBytes()
                    + attributesNodeCache.retainedBytes()
                    + rootHandlerCache.retainedBytes()
                    + activeRootHandlerBytes;
            Set<ObjectId> countedTrees = null;
            Set<AttributesNode> countedAttributes = null;
            for (TreeFrame frame : stack) {
                total += frame.frameBytes();
                // charge any active tree or attributes node that was too large for or evicted from the LRU caches
                if (!treeCache.containsKey(frame.treeId())) {
                    if (countedTrees == null) {
                        countedTrees = new HashSet<>();
                    }
                    if (countedTrees.add(frame.treeId())) {
                        total += frame.tree().retainedBytes();
                    }
                }
                for (AttributesLayer layer : frame.attributesLayers()) {
                    AttributesNode node = layer.cachedNode();
                    if (node != null && attributesNodeCache.peek(layer.blobId()) != node) {
                        if (countedAttributes == null) {
                            countedAttributes = Collections.newSetFromMap(new IdentityHashMap<>());
                        }
                        if (countedAttributes.add(node)) {
                            total += layer.estimatedBytes();
                        }
                    }
                }
            }
            return total;
        }

        @Override
        protected TreeEntry computeNext()
        {
            try {
                while (true) {
                    if (stack.isEmpty()) {
                        activeRootAttributesId = null;
                        activeRootHandler = null;
                        activeRootHandlerBytes = 0;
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
                        stack.push(new TreeFrame(commitTreeId, rootTree, EMPTY_BYTES, 0, rootLayers));
                        continue;
                    }

                    TreeFrame frame = stack.peek();
                    if (!frame.hasNext()) {
                        stack.pop();
                        continue;
                    }

                    ParsedTreeEntry entry = frame.next();
                    byte[] fullPathBytes = concatPath(frame.pathPrefixBytes(), entry.nameBytes());
                    // decode the complete raw path with JGit's fallback semantics so mixed UTF-8/non-UTF-8 paths match TreeWalk
                    String path = frame.pathPrefixBytes().length == 0 ? entry.name() : RawParseUtils.decode(fullPathBytes);
                    boolean isSubtree = entry.fileMode() == FileMode.TREE;
                    if (!matchesTargets(path, fullPathBytes, isSubtree)) {
                        continue;
                    }

                    List<AttributesLayer> currentLayers = frame.attributesLayers();
                    if (isSubtree && (maxDepth.isEmpty() || frame.depth() < maxDepth.orElseThrow())) {
                        ParsedTree childTree = loadTree(entry.objectId());
                        byte[] childPrefixBytes = appendSlash(fullPathBytes);
                        List<AttributesLayer> childLayers = childTree.gitAttributesBlobId().isPresent()
                                ? appendLayer(currentLayers, new AttributesLayer(frame.depth() + 1, childTree.gitAttributesBlobId().orElseThrow()))
                                : currentLayers;
                        stack.push(new TreeFrame(entry.objectId(), childTree, childPrefixBytes, frame.depth() + 1, childLayers));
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
                            Slices.wrappedBuffer(fullPathBytes),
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
            long retainedBytes = ParsedTree.BASE_SIZE;
            while (!parser.eof()) {
                FileMode fileMode = parser.getEntryFileMode();
                int rawMode = parser.getEntryRawMode();
                ObjectId entryId = parser.getEntryObjectId();
                byte[] nameBytes = Arrays.copyOfRange(parser.getEntryPathBuffer(), 0, parser.getEntryPathLength());
                String name = RawParseUtils.decode(nameBytes);
                // match JGit CanonicalTreeParser.findAttributes(), which reads regular, executable, and symlink .gitattributes blobs
                if (name.equals(DOT_GIT_ATTRIBUTES)
                        && (fileMode == FileMode.REGULAR_FILE || fileMode == FileMode.EXECUTABLE_FILE || fileMode == FileMode.SYMLINK)) {
                    gitAttributesBlobId = Optional.of(entryId);
                }
                Slice objectIdSlice = utf8Slice(entryId.getName());
                Slice nameSlice = utf8Slice(name);
                entries.add(new ParsedTreeEntry(fileMode, rawMode, entryId, objectIdSlice, name, nameSlice, nameBytes));
                retainedBytes += ParsedTreeEntry.BASE_SIZE
                        + objectIdSlice.getRetainedSize()
                        + nameSlice.getRetainedSize()
                        + estimatedSizeOf(name)
                        + sizeOf(nameBytes);
                parser.next();
            }
            ParsedTree parsed = new ParsedTree(entries.build(), gitAttributesBlobId, retainedBytes);
            if (retainedBytes <= MAX_TREE_CACHE_BYTES) {
                treeCache.put(treeId, parsed, retainedBytes);
            }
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
                        // unspecified attributes are removed after all layers merge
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
            if (attrId.equals(activeRootAttributesId) && activeRootHandler != null) {
                return activeRootHandler;
            }
            long estimatedBytes = Math.max(HANDLER_ESTIMATED_BYTES, objectReader.getObjectSize(attrId, OBJ_BLOB) * 2L);
            // release the CanonicalTreeParser immediately after AttributesHandler reads root [attr] macros in its constructor
            CanonicalTreeParser[] holder = {new CanonicalTreeParser(null, objectReader, rootTreeId)};
            CachedAttributesHandler handler = new CachedAttributesHandler(attributesTreeWalk, () -> {
                CanonicalTreeParser parser = holder[0];
                holder[0] = null;
                return parser;
            });
            if (estimatedBytes <= MAX_HANDLER_CACHE_BYTES) {
                rootHandlerCache.put(attrId, handler, estimatedBytes);
            }
            else {
                activeRootAttributesId = attrId;
                activeRootHandler = handler;
                activeRootHandlerBytes = estimatedBytes;
            }
            return handler;
        }

        private AttributesNode loadAttributesNode(AttributesLayer layer)
                throws IOException
        {
            AttributesNode active = layer.cachedNode();
            if (active != null) {
                return active;
            }
            ObjectId blobId = layer.blobId();
            AttributesNode cached = attributesNodeCache.get(blobId);
            if (cached != null) {
                layer.setCachedNode(cached, attributesNodeCache.retainedBytesOf(blobId));
                return cached;
            }
            ObjectLoader loader = objectReader.open(blobId, OBJ_BLOB);
            AttributesNode node = new AttributesNode();
            try (ObjectStream stream = loader.openStream()) {
                node.parse(stream);
            }
            long estimatedBytes = estimateAttributesNodeBytes(node, loader.getSize());
            if (estimatedBytes <= MAX_ATTRIBUTES_CACHE_BYTES) {
                attributesNodeCache.put(blobId, node, estimatedBytes);
            }
            // retain on the active directory layer so oversized or evicted .gitattributes files are parsed once per directory and accounted in memory
            layer.setCachedNode(node, estimatedBytes);
            return node;
        }

        private static long estimateAttributesNodeBytes(AttributesNode node, long blobSize)
        {
            return Math.max(256L, Math.max(blobSize * 2L, node.getRules().size() * 128L));
        }

        private boolean matchesTargets(String path, byte[] fullPathBytes, boolean isSubtree)
        {
            if (pathTargets.isEmpty()) {
                return true;
            }
            return matchesPathTargets(path, fullPathBytes, isSubtree, pathTargets.orElseThrow());
        }

        private static byte[] concatPath(byte[] prefix, byte[] name)
        {
            if (prefix.length == 0) {
                return name;
            }
            byte[] combined = new byte[prefix.length + name.length];
            System.arraycopy(prefix, 0, combined, 0, prefix.length);
            System.arraycopy(name, 0, combined, prefix.length, name.length);
            return combined;
        }

        private static byte[] appendSlash(byte[] path)
        {
            byte[] withSlash = Arrays.copyOf(path, path.length + 1);
            withSlash[path.length] = '/';
            return withSlash;
        }

        private static List<AttributesLayer> appendLayer(List<AttributesLayer> existing, AttributesLayer added)
        {
            return ImmutableList.<AttributesLayer>builderWithExpectedSize(existing.size() + 1)
                    .addAll(existing)
                    .add(added)
                    .build();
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
            stack.clear();
            activeRootAttributesId = null;
            activeRootHandler = null;
            activeRootHandlerBytes = 0;
            treeCache.clear();
            attributesNodeCache.clear();
            rootHandlerCache.clear();
            attributesTreeWalk.close();
            objectReader.close();
            revWalk.close();
        }
    }

    private static final class ByteBoundedLruCache<K, V>
    {
        private final int maxEntries;
        private final long maxBytes;
        private final Map<K, WeightedValue<V>> entries;
        private long retainedBytes;

        private ByteBoundedLruCache(int maxEntries, long maxBytes)
        {
            this.maxEntries = maxEntries;
            this.maxBytes = maxBytes;
            this.entries = new LinkedHashMap<>(Math.min(256, maxEntries), 0.75f, true);
        }

        boolean containsKey(K key)
        {
            return entries.containsKey(key);
        }

        V peek(K key)
        {
            WeightedValue<V> value = entries.get(key);
            return value != null ? value.value() : null;
        }

        long retainedBytesOf(K key)
        {
            WeightedValue<V> value = entries.get(key);
            return value != null ? value.bytes() : 0L;
        }

        V get(K key)
        {
            WeightedValue<V> value = entries.get(key);
            return value != null ? value.value() : null;
        }

        void put(K key, V value, long bytes)
        {
            long chargedBytes = bytes + MAP_ENTRY_OVERHEAD_BYTES;
            WeightedValue<V> previous = entries.put(key, new WeightedValue<>(value, chargedBytes));
            if (previous != null) {
                retainedBytes -= previous.bytes();
            }
            retainedBytes += chargedBytes;
            Iterator<Map.Entry<K, WeightedValue<V>>> iterator = entries.entrySet().iterator();
            while ((entries.size() > maxEntries || retainedBytes > maxBytes) && iterator.hasNext()) {
                Map.Entry<K, WeightedValue<V>> eldest = iterator.next();
                retainedBytes -= eldest.getValue().bytes();
                iterator.remove();
            }
        }

        long retainedBytes()
        {
            return retainedBytes;
        }

        void clear()
        {
            entries.clear();
            retainedBytes = 0;
        }

        private record WeightedValue<V>(V value, long bytes) {}
    }

    private record ParsedTree(List<ParsedTreeEntry> entries, Optional<ObjectId> gitAttributesBlobId, long retainedBytes)
    {
        private static final int BASE_SIZE = instanceSize(ParsedTree.class) + 64;
    }

    private static final class ParsedTreeEntry
    {
        // include ObjectId (32B) and ImmutableList slot overhead alongside the entry fields
        private static final int BASE_SIZE = instanceSize(ParsedTreeEntry.class) + 48;

        private final FileMode fileMode;
        private final int rawMode;
        private final ObjectId objectId;
        private final Slice objectIdSlice;
        private final String name;
        private final Slice nameSlice;
        private final byte[] nameBytes;

        private ParsedTreeEntry(
                FileMode fileMode,
                int rawMode,
                ObjectId objectId,
                Slice objectIdSlice,
                String name,
                Slice nameSlice,
                byte[] nameBytes)
        {
            this.fileMode = fileMode;
            this.rawMode = rawMode;
            this.objectId = objectId;
            this.objectIdSlice = objectIdSlice;
            this.name = name;
            this.nameSlice = nameSlice;
            this.nameBytes = nameBytes;
        }

        private FileMode fileMode()
        {
            return fileMode;
        }

        private int rawMode()
        {
            return rawMode;
        }

        private ObjectId objectId()
        {
            return objectId;
        }

        private Slice objectIdSlice()
        {
            return objectIdSlice;
        }

        private String name()
        {
            return name;
        }

        private Slice nameSlice()
        {
            return nameSlice;
        }

        private byte[] nameBytes()
        {
            return nameBytes;
        }
    }

    private static final class AttributesLayer
    {
        private final int directoryDepth;
        private final ObjectId blobId;
        private AttributesNode cachedNode;
        private long estimatedBytes;

        private AttributesLayer(int directoryDepth, ObjectId blobId)
        {
            this.directoryDepth = directoryDepth;
            this.blobId = blobId;
        }

        private int directoryDepth()
        {
            return directoryDepth;
        }

        private ObjectId blobId()
        {
            return blobId;
        }

        private AttributesNode cachedNode()
        {
            return cachedNode;
        }

        private long estimatedBytes()
        {
            return estimatedBytes;
        }

        private void setCachedNode(AttributesNode cachedNode, long estimatedBytes)
        {
            this.cachedNode = cachedNode;
            this.estimatedBytes = estimatedBytes;
        }
    }

    @FunctionalInterface
    private interface AttributesLoader
    {
        AttributesNode load(AttributesLayer layer)
                throws IOException;
    }

    private static final class TreeFrame
    {
        private static final int BASE_SIZE = instanceSize(TreeFrame.class);

        private final ObjectId treeId;
        private final ParsedTree tree;
        private final byte[] pathPrefixBytes;
        private final int depth;
        private final List<AttributesLayer> attributesLayers;
        private final long frameBytes;
        private int index;

        private TreeFrame(ObjectId treeId, ParsedTree tree, byte[] pathPrefixBytes, int depth, List<AttributesLayer> attributesLayers)
        {
            this.treeId = treeId;
            this.tree = tree;
            this.pathPrefixBytes = pathPrefixBytes;
            this.depth = depth;
            this.attributesLayers = attributesLayers;
            this.frameBytes = BASE_SIZE + sizeOf(pathPrefixBytes);
        }

        private ObjectId treeId()
        {
            return treeId;
        }

        private ParsedTree tree()
        {
            return tree;
        }

        private boolean hasNext()
        {
            return index < tree.entries().size();
        }

        private ParsedTreeEntry next()
        {
            return tree.entries().get(index++);
        }

        private byte[] pathPrefixBytes()
        {
            return pathPrefixBytes;
        }

        private int depth()
        {
            return depth;
        }

        private List<AttributesLayer> attributesLayers()
        {
            return attributesLayers;
        }

        private long frameBytes()
        {
            return frameBytes;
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
                String relativePath = relativePathForDepth(fullPath, layer.directoryDepth());
                mergeAttributes(loader.load(layer), relativePath, isDirectory, attributes);
            }
            // match JGit AttributesHandler.getAttributes(): keep UNSPECIFIED during merging to override parent rules,
            // then remove remaining UNSPECIFIED entries before returning
            for (Attribute attribute : List.copyOf(attributes.getAll())) {
                if (attribute.getState() == Attribute.State.UNSPECIFIED) {
                    attributes.remove(attribute.getKey());
                }
            }
            return attributes;
        }

        private static String relativePathForDepth(String fullPath, int directoryDepth)
        {
            if (directoryDepth == 0) {
                return fullPath;
            }
            int slashIndex = -1;
            for (int i = 0; i < directoryDepth; i++) {
                slashIndex = fullPath.indexOf('/', slashIndex + 1);
                if (slashIndex < 0) {
                    return fullPath;
                }
            }
            return fullPath.substring(slashIndex + 1);
        }
    }
}
