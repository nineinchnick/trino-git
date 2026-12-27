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

import io.trino.spi.TrinoException;
import org.eclipse.jgit.errors.AmbiguousObjectException;
import org.eclipse.jgit.errors.MissingObjectException;
import org.eclipse.jgit.lib.AbbreviatedObjectId;
import org.eclipse.jgit.lib.FileMode;
import org.eclipse.jgit.lib.ObjectId;
import org.eclipse.jgit.lib.ObjectReader;
import org.eclipse.jgit.lib.PersonIdent;
import org.eclipse.jgit.lib.Ref;
import org.eclipse.jgit.lib.Repository;
import org.eclipse.jgit.revwalk.ObjectWalk;
import org.eclipse.jgit.revwalk.RevCommit;
import org.eclipse.jgit.revwalk.RevObject;
import org.eclipse.jgit.revwalk.RevTag;
import org.eclipse.jgit.revwalk.RevTree;
import org.eclipse.jgit.revwalk.RevWalk;
import org.eclipse.jgit.revwalk.filter.RevFilter;
import org.eclipse.jgit.treewalk.TreeWalk;

import java.io.IOException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.Collection;
import java.util.Collections;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static io.trino.spi.StandardErrorCode.INVALID_ARGUMENTS;
import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static org.eclipse.jgit.lib.Constants.HEAD;
import static org.eclipse.jgit.lib.Constants.OBJECT_ID_LENGTH;
import static org.eclipse.jgit.lib.Constants.OBJ_BLOB;
import static org.eclipse.jgit.lib.Constants.OBJ_COMMIT;
import static org.eclipse.jgit.lib.Constants.OBJ_TAG;
import static org.eclipse.jgit.lib.Constants.OBJ_TREE;
import static org.eclipse.jgit.lib.Constants.R_HEADS;
import static org.eclipse.jgit.lib.Constants.R_REFS;
import static org.eclipse.jgit.lib.Constants.R_REMOTES;
import static org.eclipse.jgit.lib.Constants.R_TAGS;

/**
 * Resolves Git refs, revision expressions, ancestry, merge bases, and descriptions against a pinned ref snapshot.
 */
final class GitRevisionResolver
{
    private static final int DEFAULT_ABBREV_LENGTH = 7;
    // JGit's file-backed ObjectDirectory.resolve() caps results around 256 matches; fall back to
    // walking reachable objects directly whenever local prefix matches approach that threshold
    private static final int SAFE_LOCAL_ABBREV_MATCH_THRESHOLD = 200;

    private GitRevisionResolver() {}

    enum AncestryLookupResult
    {
        TRUE,
        FALSE,
        INDETERMINATE_SHALLOW,
        UNCACHED,
    }

    interface QueryGraphCache
    {
        Optional<CommitGraphIndex> commitGraph();

        Optional<Set<ObjectId>> reachableTagObjects();

        AncestryLookupResult lookupAncestry(
                Repository repository,
                List<Ref> refs,
                ObjectId ancestorId,
                ObjectId descendantId,
                Set<ObjectId> shallowCommits)
                throws IOException;
    }

    /**
     * Compact CSR commit graph (~28 bytes per commit) supporting O(log N) reachability/prefix/abbreviation lookups
     * and zero-I/O in-memory BitSet ancestry and descendant indexes without unbounded topological walks.
     */
    static final class CommitGraphIndex
    {
        private final int count;
        private final byte[] sortedIds;
        private final int[] parentOffsets;
        private final int[] parentIndices;
        private final BitSet reachesShallow;

        private CommitGraphIndex(int count, byte[] sortedIds, int[] parentOffsets, int[] parentIndices, BitSet reachesShallow)
        {
            this.count = count;
            this.sortedIds = sortedIds;
            this.parentOffsets = parentOffsets;
            this.parentIndices = parentIndices;
            this.reachesShallow = reachesShallow;
        }

        static Optional<CommitGraphIndex> buildBounded(
                Repository repository,
                List<Ref> refs,
                Set<ObjectId> shallowCommits,
                int maxCommits)
                throws IOException
        {
            List<RevCommit> commits = new ArrayList<>();
            try (RevWalk walk = new RevWalk(repository)) {
                walk.setRetainBody(false);
                markCommitRefTips(walk, refs);
                RevCommit commit;
                while ((commit = walk.next()) != null) {
                    if (commits.size() >= maxCommits) {
                        return Optional.empty();
                    }
                    commits.add(commit);
                }
            }

            int n = commits.size();
            commits.sort(ObjectId::compareTo);

            byte[] sortedIds = new byte[n * OBJECT_ID_LENGTH];
            int totalParents = 0;
            for (int i = 0; i < n; i++) {
                RevCommit commit = commits.get(i);
                commit.copyRawTo(sortedIds, i * OBJECT_ID_LENGTH);
                totalParents += commit.getParentCount();
            }

            int[] parentOffsets = new int[n + 1];
            int[] parentIndices = new int[totalParents];
            BitSet shallowBits = shallowCommits.isEmpty() ? null : new BitSet(n);
            byte[] parentRaw = new byte[OBJECT_ID_LENGTH];
            int edgePos = 0;
            for (int i = 0; i < n; i++) {
                RevCommit commit = commits.get(i);
                parentOffsets[i] = edgePos;
                if (shallowBits != null && shallowCommits.contains(commit)) {
                    shallowBits.set(i);
                }
                for (RevCommit parent : commit.getParents()) {
                    parent.copyRawTo(parentRaw, 0);
                    int parentIdx = binarySearchRaw(sortedIds, n, parentRaw);
                    if (parentIdx >= 0) {
                        parentIndices[edgePos++] = parentIdx;
                    }
                }
            }
            parentOffsets[n] = edgePos;
            if (edgePos < parentIndices.length) {
                parentIndices = Arrays.copyOf(parentIndices, edgePos);
            }

            BitSet reachesShallow = shallowBits != null ? computeReachesShallow(n, parentOffsets, parentIndices, shallowBits) : null;
            return Optional.of(new CommitGraphIndex(n, sortedIds, parentOffsets, parentIndices, reachesShallow));
        }

        int size()
        {
            return count;
        }

        long estimatedBytes()
        {
            long bytes = 128L
                    + sortedIds.length
                    + (long) parentOffsets.length * Integer.BYTES
                    + (long) parentIndices.length * Integer.BYTES;
            if (reachesShallow != null) {
                bytes += reachesShallow.size() / 8L + 64L;
            }
            return bytes;
        }

        boolean contains(ObjectId id)
        {
            return indexOf(id) >= 0;
        }

        int indexOf(ObjectId id)
        {
            byte[] raw = new byte[OBJECT_ID_LENGTH];
            id.copyRawTo(raw, 0);
            return binarySearchRaw(sortedIds, count, raw);
        }

        boolean reachesShallow(int index)
        {
            return reachesShallow != null && reachesShallow.get(index);
        }

        void findByPrefix(String lowerPrefix, Set<ObjectId> out, int maxMatches)
        {
            byte[] lowerBound = hexPrefixToLowerBound(lowerPrefix);
            int rawPos = binarySearchRaw(sortedIds, count, lowerBound);
            int start = rawPos >= 0 ? rawPos : -(rawPos + 1);
            for (int i = start; i < count && out.size() < maxMatches; i++) {
                ObjectId candidate = ObjectId.fromRaw(sortedIds, i * OBJECT_ID_LENGTH);
                if (!candidate.getName().startsWith(lowerPrefix)) {
                    break;
                }
                out.add(candidate);
            }
        }

        String abbreviate(ObjectId targetId)
        {
            String targetHex = targetId.getName();
            int minLength = DEFAULT_ABBREV_LENGTH;
            int rawPos = indexOf(targetId);
            int neighborBefore = rawPos >= 0 ? rawPos - 1 : -(rawPos + 1) - 1;
            int neighborAfter = rawPos >= 0 ? rawPos + 1 : -(rawPos + 1);
            if (neighborBefore >= 0) {
                ObjectId before = ObjectId.fromRaw(sortedIds, neighborBefore * OBJECT_ID_LENGTH);
                minLength = updateMinAbbrevLength(targetId, targetHex, before, minLength);
            }
            if (neighborAfter < count) {
                ObjectId after = ObjectId.fromRaw(sortedIds, neighborAfter * OBJECT_ID_LENGTH);
                minLength = updateMinAbbrevLength(targetId, targetHex, after, minLength);
            }
            return targetHex.substring(0, minLength);
        }

        boolean isAncestorDirect(int ancestorIdx, int descendantIdx)
        {
            if (ancestorIdx == descendantIdx) {
                return true;
            }
            BitSet visited = new BitSet(count);
            Deque<Integer> queue = new ArrayDeque<>();
            visited.set(descendantIdx);
            queue.addLast(descendantIdx);
            while (!queue.isEmpty()) {
                int u = queue.pollFirst();
                int start = parentOffsets[u];
                int end = parentOffsets[u + 1];
                for (int e = start; e < end; e++) {
                    int p = parentIndices[e];
                    if (p == ancestorIdx) {
                        return true;
                    }
                    if (!visited.get(p)) {
                        visited.set(p);
                        queue.addLast(p);
                    }
                }
            }
            return false;
        }

        BitSet buildAncestorBitSet(int descendantIdx)
        {
            BitSet ancestors = new BitSet(count);
            Deque<Integer> queue = new ArrayDeque<>();
            ancestors.set(descendantIdx);
            queue.addLast(descendantIdx);
            while (!queue.isEmpty()) {
                int u = queue.pollFirst();
                int start = parentOffsets[u];
                int end = parentOffsets[u + 1];
                for (int e = start; e < end; e++) {
                    int p = parentIndices[e];
                    if (!ancestors.get(p)) {
                        ancestors.set(p);
                        queue.addLast(p);
                    }
                }
            }
            return ancestors;
        }

        BitSet buildDescendantBitSet(int ancestorIdx)
        {
            int[] postOrder = computePostOrder(count, parentOffsets, parentIndices);
            BitSet descendants = new BitSet(count);
            descendants.set(ancestorIdx);
            for (int u : postOrder) {
                if (descendants.get(u)) {
                    continue;
                }
                int start = parentOffsets[u];
                int end = parentOffsets[u + 1];
                for (int e = start; e < end; e++) {
                    if (descendants.get(parentIndices[e])) {
                        descendants.set(u);
                        break;
                    }
                }
            }
            return descendants;
        }

        private static BitSet computeReachesShallow(int n, int[] parentOffsets, int[] parentIndices, BitSet shallowBits)
        {
            int[] postOrder = computePostOrder(n, parentOffsets, parentIndices);
            BitSet reaches = (BitSet) shallowBits.clone();
            for (int u : postOrder) {
                if (reaches.get(u)) {
                    continue;
                }
                int start = parentOffsets[u];
                int end = parentOffsets[u + 1];
                for (int e = start; e < end; e++) {
                    if (reaches.get(parentIndices[e])) {
                        reaches.set(u);
                        break;
                    }
                }
            }
            return reaches;
        }

        /**
         * Iterative post-order DFS over the parent DAG so every parent appears strictly before its children
         * without recursion depth limits.
         */
        private static int[] computePostOrder(int n, int[] parentOffsets, int[] parentIndices)
        {
            byte[] state = new byte[n];
            int[] stackNode = new int[n];
            int[] stackEdge = new int[n];
            int[] postOrder = new int[n];
            int postLen = 0;
            for (int root = 0; root < n; root++) {
                if (state[root] != 0) {
                    continue;
                }
                int top = 0;
                stackNode[0] = root;
                stackEdge[0] = parentOffsets[root];
                state[root] = 1;
                while (top >= 0) {
                    int u = stackNode[top];
                    int edge = stackEdge[top];
                    int end = parentOffsets[u + 1];
                    if (edge < end) {
                        stackEdge[top] = edge + 1;
                        int p = parentIndices[edge];
                        if (state[p] == 0) {
                            state[p] = 1;
                            top++;
                            stackNode[top] = p;
                            stackEdge[top] = parentOffsets[p];
                        }
                    }
                    else {
                        state[u] = 2;
                        postOrder[postLen++] = u;
                        top--;
                    }
                }
            }
            return postOrder;
        }

        private static int binarySearchRaw(byte[] sortedIds, int count, byte[] target20)
        {
            int low = 0;
            int high = count - 1;
            while (low <= high) {
                int mid = (low + high) >>> 1;
                int offset = mid * OBJECT_ID_LENGTH;
                int cmp = Arrays.compareUnsigned(sortedIds, offset, offset + OBJECT_ID_LENGTH, target20, 0, OBJECT_ID_LENGTH);
                if (cmp < 0) {
                    low = mid + 1;
                }
                else if (cmp > 0) {
                    high = mid - 1;
                }
                else {
                    return mid;
                }
            }
            return -(low + 1);
        }

        private static byte[] hexPrefixToLowerBound(String lowerPrefix)
        {
            byte[] raw = new byte[OBJECT_ID_LENGTH];
            int len = lowerPrefix.length();
            for (int i = 0; i < len; i++) {
                int nibble = Character.digit(lowerPrefix.charAt(i), 16);
                int byteIndex = i >> 1;
                if ((i & 1) == 0) {
                    raw[byteIndex] = (byte) (nibble << 4);
                }
                else {
                    raw[byteIndex] |= (byte) nibble;
                }
            }
            return raw;
        }
    }

    static boolean isValidObjectId(String value)
    {
        if (value == null || value.length() != 40) {
            return false;
        }
        for (int i = 0; i < 40; i++) {
            char c = value.charAt(i);
            boolean hex = (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F');
            if (!hex) {
                return false;
            }
        }
        return true;
    }

    static Set<ObjectId> collectReachableTagObjects(Repository repository, List<Ref> refs)
            throws IOException
    {
        Set<ObjectId> tags = new HashSet<>();
        try (RevWalk walk = new RevWalk(repository)) {
            walk.setRetainBody(false);
            for (Ref ref : refs) {
                if (ref.getObjectId() == null) {
                    continue;
                }
                RevObject current = walk.parseAny(ref.getObjectId());
                while (current instanceof RevTag revTag) {
                    tags.add(revTag.copy());
                    RevObject next = revTag.getObject();
                    if (next instanceof RevTag) {
                        walk.parseHeaders(next);
                    }
                    current = next;
                }
            }
        }
        return Collections.unmodifiableSet(tags);
    }

    static Optional<String> resolveHeadCommit(Repository repository, List<Ref> refs)
            throws IOException
    {
        Optional<ObjectId> headId = refs.stream()
                .filter(ref -> HEAD.equals(ref.getName()) && ref.getObjectId() != null)
                .map(Ref::getObjectId)
                .findFirst();
        if (headId.isEmpty()) {
            return Optional.empty();
        }
        try (RevWalk walk = new RevWalk(repository)) {
            walk.setRetainBody(false);
            RevObject peeled = TagsTable.peelTagChain(walk, walk.parseAny(headId.orElseThrow()));
            return peeled.getType() == OBJ_COMMIT ? Optional.of(walk.parseCommit(peeled).getName()) : Optional.empty();
        }
    }

    static String resolveRefCommit(Repository repository, List<Ref> refs, String refSpec)
            throws IOException
    {
        return resolveRefCommit(repository, refs, refSpec, Optional.empty());
    }

    static String resolveRefCommit(
            Repository repository,
            List<Ref> refs,
            String refSpec,
            Optional<QueryGraphCache> graphCache)
            throws IOException
    {
        if (refSpec == null || refSpec.isBlank()) {
            throw new TrinoException(INVALID_ARGUMENTS, "Version reference must not be empty");
        }
        // follow gitrevisions(7) precedence: exact ref, refs/<name>, refs/tags/<name>, refs/heads/<name>, refs/remotes/<name>, refs/remotes/<name>/HEAD
        Optional<ObjectId> fromRef = findRefObjectId(refs, refSpec);
        if (fromRef.isPresent()) {
            return peelToRequiredCommit(repository, fromRef.orElseThrow(), refSpec, graphCache);
        }
        ObjectId reachableObject = resolveReachableCommitOrTagHex(repository, refs, refSpec, graphCache);
        if (reachableObject == null) {
            throw new TrinoException(INVALID_ARGUMENTS, "Unknown version reference: " + refSpec);
        }
        return peelToRequiredCommit(repository, reachableObject, refSpec, graphCache);
    }

    static String resolveCommitExpression(Repository repository, List<Ref> refs, String refSpec)
            throws IOException
    {
        return resolveCommitExpression(repository, refs, refSpec, Optional.empty());
    }

    static String resolveCommitExpression(
            Repository repository,
            List<Ref> refs,
            String refSpec,
            Optional<QueryGraphCache> graphCache)
            throws IOException
    {
        if (refSpec == null || refSpec.isBlank()) {
            throw new TrinoException(INVALID_ARGUMENTS, "Version reference must not be empty");
        }
        if (findPathSeparator(refSpec) >= 0) {
            throw new TrinoException(INVALID_ARGUMENTS, "Commit reference must not contain tree path lookup ':': " + refSpec);
        }
        if (findFirstModifier(refSpec) < 0) {
            return resolveRefCommit(repository, refs, refSpec, graphCache);
        }
        Optional<String> resolved = resolveRevisionExpression(repository, refs, refSpec, graphCache);
        if (resolved.isEmpty()) {
            throw new TrinoException(INVALID_ARGUMENTS, "Unknown version reference: " + refSpec);
        }
        return peelToRequiredCommit(repository, ObjectId.fromString(resolved.orElseThrow()), refSpec, graphCache);
    }

    static Optional<String> resolveOptionalCommit(Repository repository, List<Ref> refs, String refSpec)
            throws IOException
    {
        if (HEAD.equals(refSpec)) {
            return resolveHeadCommit(repository, refs);
        }
        return Optional.of(resolveCommitExpression(repository, refs, refSpec));
    }

    /**
     * Resolves a revision expression (ref, reachable full/abbreviated SHA, ~N/^N ancestry, ^{type} peel, or rev:path)
     * strictly against the supplied pinned refs.
     */
    static Optional<String> resolveRevisionExpression(Repository repository, List<Ref> refs, String revExpr)
            throws IOException
    {
        return resolveRevisionExpression(repository, refs, revExpr, Optional.empty());
    }

    static Optional<String> resolveRevisionExpression(
            Repository repository,
            List<Ref> refs,
            String revExpr,
            Optional<QueryGraphCache> graphCache)
            throws IOException
    {
        if (revExpr == null || revExpr.isEmpty()) {
            return Optional.empty();
        }

        // handle rev:path (tree path lookup) when ':' is not part of ^{...}
        int pathSeparator = findPathSeparator(revExpr);
        String baseExpr = pathSeparator >= 0 ? revExpr.substring(0, pathSeparator) : revExpr;
        String treePath = pathSeparator >= 0 ? revExpr.substring(pathSeparator + 1) : null;
        if (baseExpr.isEmpty()) {
            return Optional.empty();
        }

        int modifierStart = findFirstModifier(baseExpr);
        String refPart = modifierStart >= 0 ? baseExpr.substring(0, modifierStart) : baseExpr;
        String modifiers = modifierStart >= 0 ? baseExpr.substring(modifierStart) : "";
        if (refPart.isEmpty()) {
            return Optional.empty();
        }

        try {
            ObjectId baseId = findRefObjectId(refs, refPart).orElse(null);
            if (baseId == null) {
                baseId = resolveReachableObjectHex(repository, refs, refPart, graphCache);
            }
            if (baseId == null) {
                return Optional.empty();
            }

            try (RevWalk walk = new RevWalk(repository)) {
                walk.setRetainBody(false);
                RevObject current = walk.parseAny(baseId);
                current = applyModifiers(walk, current, modifiers);
                if (current == null) {
                    return Optional.empty();
                }

                if (treePath != null) {
                    RevObject peeled = TagsTable.peelTagChain(walk, current);
                    RevTree tree;
                    if (peeled.getType() == OBJ_COMMIT) {
                        tree = walk.parseCommit(peeled).getTree();
                    }
                    else if (peeled.getType() == OBJ_TREE) {
                        tree = walk.parseTree(peeled);
                    }
                    else {
                        return Optional.empty();
                    }
                    if (treePath.isEmpty()) {
                        return Optional.of(tree.getName());
                    }
                    if (treePath.startsWith("/") || treePath.contains("//")) {
                        return Optional.empty();
                    }
                    boolean requireDirectory = treePath.endsWith("/");
                    String lookupPath = requireDirectory ? treePath.substring(0, treePath.length() - 1) : treePath;
                    if (lookupPath.isEmpty()) {
                        return Optional.empty();
                    }
                    try (TreeWalk treeWalk = TreeWalk.forPath(repository, lookupPath, tree)) {
                        if (treeWalk == null) {
                            return Optional.empty();
                        }
                        if (requireDirectory && treeWalk.getFileMode(0) != FileMode.TREE) {
                            return Optional.empty();
                        }
                        return Optional.of(treeWalk.getObjectId(0).getName());
                    }
                }
                return Optional.of(current.getName());
            }
        }
        catch (MissingObjectException e) {
            if (TagsTable.isFilteredClone(repository)) {
                throw new TrinoException(
                        NOT_SUPPORTED,
                        "Cannot resolve revision '%s' in filtered partial clone because required objects are omitted".formatted(revExpr),
                        e);
            }
            return Optional.empty();
        }
        catch (AmbiguousObjectException | IllegalArgumentException _) {
            return Optional.empty();
        }
    }

    static boolean isAncestor(Repository repository, List<Ref> refs, String ancestorRef, String descendantRef)
            throws IOException
    {
        return isAncestor(repository, refs, ancestorRef, descendantRef, Optional.empty());
    }

    static boolean isAncestor(
            Repository repository,
            List<Ref> refs,
            String ancestorRef,
            String descendantRef,
            Optional<QueryGraphCache> graphCache)
            throws IOException
    {
        String ancestorId = resolveCommitExpression(repository, refs, ancestorRef, graphCache);
        String descendantId = resolveCommitExpression(repository, refs, descendantRef, graphCache);
        if (ancestorId.equals(descendantId)) {
            return true;
        }
        ObjectId ancestorOid = ObjectId.fromString(ancestorId);
        ObjectId descendantOid = ObjectId.fromString(descendantId);
        Set<ObjectId> shallowCommits = repository.getObjectDatabase().getShallowCommits();
        if (graphCache.isPresent()) {
            AncestryLookupResult cached = graphCache.orElseThrow().lookupAncestry(repository, refs, ancestorOid, descendantOid, shallowCommits);
            switch (cached) {
                case TRUE -> {
                    return true;
                }
                case FALSE -> {
                    return false;
                }
                case INDETERMINATE_SHALLOW -> throw new TrinoException(
                        NOT_SUPPORTED,
                        "Cannot determine ancestry across shallow clone boundary between '%s' and '%s'".formatted(ancestorRef, descendantRef));
                case UNCACHED -> {}
            }
        }
        try (RevWalk walk = new RevWalk(repository)) {
            walk.setRetainBody(false);
            RevCommit ancestor = walk.parseCommit(ancestorOid);
            RevCommit descendant = walk.parseCommit(descendantOid);
            if (walk.isMergedInto(ancestor, descendant)) {
                return true;
            }
            if (!shallowCommits.isEmpty() && reachesShallowBoundary(repository, descendant, shallowCommits)) {
                throw new TrinoException(
                        NOT_SUPPORTED,
                        "Cannot determine ancestry across shallow clone boundary between '%s' and '%s'".formatted(ancestorRef, descendantRef));
            }
            return false;
        }
    }

    static Optional<String> mergeBase(Repository repository, List<Ref> refs, String ref1, String ref2)
            throws IOException
    {
        return mergeBase(repository, refs, ref1, ref2, Optional.empty());
    }

    static Optional<String> mergeBase(
            Repository repository,
            List<Ref> refs,
            String ref1,
            String ref2,
            Optional<QueryGraphCache> graphCache)
            throws IOException
    {
        String id1 = resolveCommitExpression(repository, refs, ref1, graphCache);
        String id2 = resolveCommitExpression(repository, refs, ref2, graphCache);
        if (id1.equals(id2)) {
            return Optional.of(id1);
        }
        ObjectId oid1 = ObjectId.fromString(id1);
        ObjectId oid2 = ObjectId.fromString(id2);
        Set<ObjectId> shallowCommits = repository.getObjectDatabase().getShallowCommits();
        try (RevWalk walk = new RevWalk(repository)) {
            walk.setRetainBody(false);
            RevCommit c1 = walk.parseCommit(oid1);
            RevCommit c2 = walk.parseCommit(oid2);
            if (walk.isMergedInto(c1, c2)) {
                return Optional.of(id1);
            }
            walk.reset();
            c1 = walk.parseCommit(oid1);
            c2 = walk.parseCommit(oid2);
            if (walk.isMergedInto(c2, c1)) {
                return Optional.of(id2);
            }

            walk.reset();
            walk.setRevFilter(RevFilter.MERGE_BASE);
            walk.markStart(walk.parseCommit(oid1));
            walk.markStart(walk.parseCommit(oid2));
            RevCommit base = walk.next();
            if (base != null) {
                ObjectId baseId = base.copy();
                // if either branch hits a shallow boundary above the candidate base, a hidden commit behind
                // the shallow boundary could be a closer common ancestor
                if (!shallowCommits.isEmpty()
                        && (reachesShallowExcluding(repository, oid1, baseId, shallowCommits)
                        || reachesShallowExcluding(repository, oid2, baseId, shallowCommits))) {
                    throw new TrinoException(
                            NOT_SUPPORTED,
                            "Cannot compute merge base across shallow clone boundary between '%s' and '%s'".formatted(ref1, ref2));
                }
                return Optional.of(baseId.getName());
            }
            if (!shallowCommits.isEmpty()
                    && (reachesShallowBoundary(repository, oid1, shallowCommits)
                    || reachesShallowBoundary(repository, oid2, shallowCommits))) {
                throw new TrinoException(
                        NOT_SUPPORTED,
                        "Cannot compute merge base across shallow clone boundary between '%s' and '%s'".formatted(ref1, ref2));
            }
            return Optional.empty();
        }
    }

    static Optional<String> describe(Repository repository, List<Ref> refs, String refSpec)
            throws IOException
    {
        return describe(repository, refs, refSpec, Optional.empty());
    }

    static Optional<String> describe(
            Repository repository,
            List<Ref> refs,
            String refSpec,
            Optional<QueryGraphCache> graphCache)
            throws IOException
    {
        String targetCommitId = resolveCommitExpression(repository, refs, refSpec, graphCache);
        ObjectId targetId = ObjectId.fromString(targetCommitId);
        Set<ObjectId> shallowCommits = repository.getObjectDatabase().getShallowCommits();

        Map<ObjectId, TagCandidate> tagsByCommit = new HashMap<>();
        try (RevWalk walk = new RevWalk(repository)) {
            for (Ref ref : refs) {
                if (!ref.getName().startsWith(R_TAGS) || ref.getObjectId() == null) {
                    continue;
                }
                RevObject object = walk.parseAny(ref.getObjectId());
                if (!(object instanceof RevTag revTag)) {
                    continue;
                }
                RevObject peeled = TagsTable.peelTagChain(walk, revTag);
                if (peeled.getType() != OBJ_COMMIT) {
                    continue;
                }
                walk.parseBody(revTag);
                PersonIdent tagger = revTag.getTaggerIdent();
                long tagEpochSeconds = tagger != null ? tagger.getWhenAsInstant().getEpochSecond() : Long.MIN_VALUE;
                revTag.disposeBody();
                String shortTagName = ref.getName().substring(R_TAGS.length());
                TagCandidate candidate = new TagCandidate(shortTagName, tagEpochSeconds);
                tagsByCommit.merge(peeled.copy(), candidate, TagCandidate::preferNewer);
            }
        }

        // exact tag match on target commit is always definitive even on shallow clones
        TagCandidate exact = tagsByCommit.get(targetId);
        if (exact != null) {
            return Optional.of(exact.name());
        }

        // collect maximal reachable annotated tag ancestors (stopping branch expansion at tagged commits)
        // and track whether any untagged path reaches a shallow boundary
        List<TagMatch> candidates = new ArrayList<>();
        boolean hitShallowBeforeTag = false;
        try (RevWalk walk = new RevWalk(repository)) {
            walk.setRetainBody(false);
            RevCommit targetCommit = walk.parseCommit(targetId);
            Deque<RevCommit> queue = new ArrayDeque<>();
            Set<ObjectId> visited = new HashSet<>();
            queue.addLast(targetCommit);
            visited.add(targetCommit.copy());

            while (!queue.isEmpty()) {
                RevCommit current = queue.pollFirst();
                TagCandidate candidate = tagsByCommit.get(current);
                if (candidate != null) {
                    candidates.add(new TagMatch(current.copy(), candidate));
                    continue;
                }
                if (!shallowCommits.isEmpty() && shallowCommits.contains(current)) {
                    hitShallowBeforeTag = true;
                }
                for (RevCommit parent : current.getParents()) {
                    walk.parseHeaders(parent);
                    if (visited.add(parent.copy())) {
                        queue.addLast(parent);
                    }
                }
            }
        }

        if (hitShallowBeforeTag) {
            throw new TrinoException(
                    NOT_SUPPORTED,
                    "Cannot describe '%s' accurately across shallow clone boundary".formatted(refSpec));
        }
        if (candidates.isEmpty()) {
            return Optional.empty();
        }

        // rank candidates by exact commit count in tag..target (matching git describe), breaking ties by newest tagger date then name
        TagMatch bestMatch = null;
        int bestDistance = Integer.MAX_VALUE;
        for (TagMatch candidate : candidates) {
            int distance = countCommitsInRange(repository, targetId, candidate.commitId(), shallowCommits, refSpec);
            if (distance < bestDistance
                    || (distance == bestDistance && bestMatch != null && TagCandidate.preferNewer(bestMatch.tag(), candidate.tag()) == candidate.tag())) {
                bestDistance = distance;
                bestMatch = candidate;
            }
        }

        String abbrev = abbreviateCommitDeterministically(repository, refs, targetId, graphCache);
        return Optional.of("%s-%d-g%s".formatted(bestMatch.tag().name(), bestDistance, abbrev));
    }

    private static int countCommitsInRange(
            Repository repository,
            ObjectId targetId,
            ObjectId baseTagCommitId,
            Set<ObjectId> shallowCommits,
            String refSpec)
            throws IOException
    {
        boolean checkShallow = !shallowCommits.isEmpty();
        boolean tagAncestryHasShallow = checkShallow && reachesShallowBoundary(repository, baseTagCommitId, shallowCommits);
        List<RevCommit> rangeCommits = tagAncestryHasShallow ? new ArrayList<>() : null;
        Set<ObjectId> rangeIds = tagAncestryHasShallow ? new HashSet<>() : null;
        int distance = 0;
        try (RevWalk countWalk = new RevWalk(repository)) {
            countWalk.setRetainBody(false);
            countWalk.markStart(countWalk.parseCommit(targetId));
            countWalk.markUninteresting(countWalk.parseCommit(baseTagCommitId));
            RevCommit commit;
            while ((commit = countWalk.next()) != null) {
                if (checkShallow && shallowCommits.contains(commit)) {
                    throw new TrinoException(
                            NOT_SUPPORTED,
                            "Cannot describe '%s' accurately across shallow clone boundary".formatted(refSpec));
                }
                if (tagAncestryHasShallow) {
                    rangeCommits.add(commit);
                    rangeIds.add(commit.copy());
                }
                distance++;
            }
        }
        // If the excluded tag ancestry contains a shallow boundary, hidden ancestors of the tag could
        // overlap commits in tag..target unless every commit in tag..target is strictly dominated by baseTagCommitId.
        if (tagAncestryHasShallow) {
            for (RevCommit commit : rangeCommits) {
                if (commit.getParentCount() == 0) {
                    throw new TrinoException(
                            NOT_SUPPORTED,
                            "Cannot describe '%s' accurately across shallow clone boundary".formatted(refSpec));
                }
                for (RevCommit parent : commit.getParents()) {
                    if (!parent.equals(baseTagCommitId) && !rangeIds.contains(parent)) {
                        throw new TrinoException(
                                NOT_SUPPORTED,
                                "Cannot describe '%s' accurately across shallow clone boundary".formatted(refSpec));
                    }
                }
            }
        }
        return distance;
    }

    private static String abbreviateCommitDeterministically(
            Repository repository,
            List<Ref> refs,
            ObjectId targetId,
            Optional<QueryGraphCache> graphCache)
            throws IOException
    {
        Optional<CommitGraphIndex> cachedGraph = graphCache.flatMap(QueryGraphCache::commitGraph);
        if (cachedGraph.isPresent()) {
            return cachedGraph.orElseThrow().abbreviate(targetId);
        }
        String targetHex = targetId.getName();
        int minLength = DEFAULT_ABBREV_LENGTH;
        try (RevWalk walk = new RevWalk(repository)) {
            walk.setRetainBody(false);
            markCommitRefTips(walk, refs);
            RevCommit commit;
            while ((commit = walk.next()) != null) {
                minLength = updateMinAbbrevLength(targetId, targetHex, commit, minLength);
            }
        }
        return targetHex.substring(0, minLength);
    }

    private static int updateMinAbbrevLength(ObjectId targetId, String targetHex, ObjectId other, int currentMin)
    {
        if (other.equals(targetId)) {
            return currentMin;
        }
        String otherHex = other.getName();
        int common = 0;
        while (common < 40 && targetHex.charAt(common) == otherHex.charAt(common)) {
            common++;
        }
        return common >= currentMin ? Math.min(40, common + 1) : currentMin;
    }

    private static String peelToRequiredCommit(
            Repository repository,
            ObjectId objectId,
            String refSpec,
            Optional<QueryGraphCache> graphCache)
            throws IOException
    {
        if (graphCache.isPresent()) {
            Optional<CommitGraphIndex> graph = graphCache.orElseThrow().commitGraph();
            if (graph.isPresent() && graph.orElseThrow().contains(objectId)) {
                return objectId.getName();
            }
        }
        try (RevWalk walk = new RevWalk(repository)) {
            walk.setRetainBody(false);
            RevObject peeled = TagsTable.peelTagChain(walk, walk.parseAny(objectId));
            if (peeled.getType() != OBJ_COMMIT) {
                throw new TrinoException(INVALID_ARGUMENTS, "Version reference does not point to a commit: " + refSpec);
            }
            return walk.parseCommit(peeled).getName();
        }
        catch (MissingObjectException | AmbiguousObjectException e) {
            throw new TrinoException(INVALID_ARGUMENTS, "Unknown version reference: " + refSpec, e);
        }
    }

    private static ObjectId resolveReachableCommitOrTagHex(
            Repository repository,
            List<Ref> refs,
            String refSpec,
            Optional<QueryGraphCache> graphCache)
            throws IOException
    {
        if (refSpec.length() < 4 || refSpec.length() > 40 || !isHexPrefix(refSpec)) {
            return null;
        }
        String lower = refSpec.toLowerCase(Locale.ENGLISH);
        Set<ObjectId> reachableTags = graphCache.flatMap(QueryGraphCache::reachableTagObjects)
                .orElse(null);
        if (reachableTags == null) {
            reachableTags = collectReachableTagObjects(repository, refs);
        }

        if (lower.length() == 40) {
            ObjectId exact = ObjectId.fromString(lower);
            if (reachableTags.contains(exact)) {
                return exact;
            }
            return isCommitReachable(repository, refs, exact, graphCache) ? exact : null;
        }

        Set<ObjectId> matches = new HashSet<>();
        for (ObjectId tagId : reachableTags) {
            if (tagId.getName().startsWith(lower)) {
                matches.add(tagId);
                if (matches.size() > 1) {
                    throw new TrinoException(INVALID_ARGUMENTS, "Ambiguous version reference: " + refSpec);
                }
            }
        }
        collectReachableCommitsByPrefix(repository, refs, lower, graphCache, matches, 2);
        if (matches.isEmpty()) {
            return null;
        }
        if (matches.size() > 1) {
            throw new TrinoException(INVALID_ARGUMENTS, "Ambiguous version reference: " + refSpec);
        }
        return matches.iterator().next();
    }

    private static ObjectId resolveReachableObjectHex(
            Repository repository,
            List<Ref> refs,
            String refSpec,
            Optional<QueryGraphCache> graphCache)
            throws IOException
    {
        if (refSpec.length() < 4 || refSpec.length() > 40 || !isHexPrefix(refSpec)) {
            return null;
        }
        String lower = refSpec.toLowerCase(Locale.ENGLISH);
        boolean filteredClone = TagsTable.isFilteredClone(repository);

        Set<ObjectId> reachableTags = graphCache.flatMap(QueryGraphCache::reachableTagObjects)
                .orElse(null);
        if (reachableTags == null) {
            reachableTags = collectReachableTagObjects(repository, refs);
        }

        // Exact 40-char SHA: check reachable commits and tags first
        if (lower.length() == 40) {
            ObjectId exact = ObjectId.fromString(lower);
            if (reachableTags.contains(exact) || isCommitReachable(repository, refs, exact, graphCache)) {
                return exact;
            }
            if (filteredClone) {
                // On filtered partial clones, a non-commit/non-tag SHA could refer to an omitted reachable blob or tree;
                // fail consistently regardless of whether the object happens to be cached locally.
                throw new TrinoException(
                        NOT_SUPPORTED,
                        "Resolving non-commit object IDs by hash is not supported on filtered partial clones");
            }
            if (!repository.getObjectDatabase().has(exact)) {
                return null;
            }
            try (RevWalk walk = new RevWalk(repository)) {
                walk.setRetainBody(false);
                int type = walk.parseAny(exact).getType();
                if (type == OBJ_COMMIT || type == OBJ_TAG) {
                    // Already checked against reachable commits and tags above
                    return null;
                }
            }
            List<ObjectId> found = filterReachableNonCommitObjects(repository, refs, Set.of(exact));
            return found.size() == 1 ? found.get(0) : null;
        }

        // Abbreviated SHA (< 40 hex chars)
        if (filteredClone) {
            throw new TrinoException(
                    NOT_SUPPORTED,
                    "Resolving abbreviated object IDs by hash is not supported on filtered partial clones");
        }

        Set<ObjectId> reachableMatches = new HashSet<>();
        for (ObjectId tagId : reachableTags) {
            if (tagId.getName().startsWith(lower)) {
                reachableMatches.add(tagId);
                if (reachableMatches.size() > 1) {
                    return null;
                }
            }
        }
        collectReachableCommitsByPrefix(repository, refs, lower, graphCache, reachableMatches, 2);
        if (reachableMatches.size() > 1) {
            return null;
        }

        List<String> localMatches = resolveLocalHexMatches(repository, lower);
        if (localMatches.size() >= SAFE_LOCAL_ABBREV_MATCH_THRESHOLD) {
            // Avoid JGit's 256-entry local ODB resolution cap by walking reachable trees/blobs directly
            collectReachableNonCommitObjectsByPrefix(repository, refs, lower, reachableMatches, 2);
            return reachableMatches.size() == 1 ? reachableMatches.iterator().next() : null;
        }

        Set<ObjectId> nonCommitCandidates = new HashSet<>();
        try (RevWalk walk = new RevWalk(repository)) {
            walk.setRetainBody(false);
            for (String hex : localMatches) {
                ObjectId id = ObjectId.fromString(hex);
                int type = walk.parseAny(id).getType();
                if (type != OBJ_COMMIT && type != OBJ_TAG) {
                    nonCommitCandidates.add(id);
                }
            }
        }
        if (!nonCommitCandidates.isEmpty()) {
            reachableMatches.addAll(filterReachableNonCommitObjects(repository, refs, nonCommitCandidates));
        }
        return reachableMatches.size() == 1 ? reachableMatches.iterator().next() : null;
    }

    private static boolean isCommitReachable(
            Repository repository,
            List<Ref> refs,
            ObjectId commitId,
            Optional<QueryGraphCache> graphCache)
            throws IOException
    {
        Optional<CommitGraphIndex> cached = graphCache.flatMap(QueryGraphCache::commitGraph);
        if (cached.isPresent()) {
            return cached.orElseThrow().contains(commitId);
        }
        if (!repository.getObjectDatabase().has(commitId)) {
            return false;
        }
        try (RevWalk walk = new RevWalk(repository)) {
            walk.setRetainBody(false);
            if (walk.parseAny(commitId).getType() != OBJ_COMMIT) {
                return false;
            }
            markCommitRefTips(walk, refs);
            RevCommit commit;
            while ((commit = walk.next()) != null) {
                if (commit.equals(commitId)) {
                    return true;
                }
            }
        }
        return false;
    }

    private static void collectReachableCommitsByPrefix(
            Repository repository,
            List<Ref> refs,
            String lowerPrefix,
            Optional<QueryGraphCache> graphCache,
            Set<ObjectId> out,
            int maxMatches)
            throws IOException
    {
        Optional<CommitGraphIndex> cached = graphCache.flatMap(QueryGraphCache::commitGraph);
        if (cached.isPresent()) {
            cached.orElseThrow().findByPrefix(lowerPrefix, out, maxMatches);
            return;
        }
        try (RevWalk walk = new RevWalk(repository)) {
            walk.setRetainBody(false);
            markCommitRefTips(walk, refs);
            RevCommit commit;
            while ((commit = walk.next()) != null) {
                if (commit.getName().startsWith(lowerPrefix)) {
                    out.add(commit.copy());
                    if (out.size() >= maxMatches) {
                        return;
                    }
                }
            }
        }
    }

    private static void collectReachableNonCommitObjectsByPrefix(
            Repository repository,
            List<Ref> refs,
            String lowerPrefix,
            Set<ObjectId> out,
            int maxMatches)
            throws IOException
    {
        try (ObjectWalk walk = new ObjectWalk(repository)) {
            walk.setRetainBody(false);
            for (Ref ref : refs) {
                if (ref.getObjectId() == null) {
                    continue;
                }
                RevObject peeled = TagsTable.peelTagChain(walk, walk.parseAny(ref.getObjectId()));
                walk.markStart(peeled);
            }
            while (walk.next() != null) {
                // advance past commits to trees and blobs
            }
            RevObject object;
            while (out.size() < maxMatches && (object = walk.nextObject()) != null) {
                if (object.getName().startsWith(lowerPrefix)) {
                    out.add(object.copy());
                }
            }
        }
    }

    private static List<ObjectId> filterReachableNonCommitObjects(Repository repository, List<Ref> refs, Set<ObjectId> targets)
            throws IOException
    {
        Set<ObjectId> remaining = new HashSet<>(targets);
        List<ObjectId> found = new ArrayList<>();
        try (ObjectWalk walk = new ObjectWalk(repository)) {
            walk.setRetainBody(false);
            for (Ref ref : refs) {
                if (ref.getObjectId() == null) {
                    continue;
                }
                RevObject peeled = TagsTable.peelTagChain(walk, walk.parseAny(ref.getObjectId()));
                walk.markStart(peeled);
            }
            while (walk.next() != null) {
                // advance past commits to trees and blobs
            }
            RevObject object;
            while (!remaining.isEmpty() && (object = walk.nextObject()) != null) {
                if (remaining.remove(object)) {
                    found.add(object.copy());
                }
            }
        }
        return found;
    }

    private static void markCommitRefTips(RevWalk walk, List<Ref> refs)
            throws IOException
    {
        for (Ref ref : refs) {
            if (ref.getObjectId() == null) {
                continue;
            }
            RevObject peeled = TagsTable.peelTagChain(walk, walk.parseAny(ref.getObjectId()));
            if (peeled.getType() == OBJ_COMMIT) {
                walk.markStart(walk.parseCommit(peeled));
            }
        }
    }

    private static List<String> resolveLocalHexMatches(Repository repository, String lowerHex)
            throws IOException
    {
        if (lowerHex.length() == 40) {
            ObjectId exact = ObjectId.fromString(lowerHex);
            return repository.getObjectDatabase().has(exact) ? List.of(exact.getName()) : List.of();
        }
        try (ObjectReader reader = repository.newObjectReader()) {
            Collection<ObjectId> matches = reader.resolve(AbbreviatedObjectId.fromString(lowerHex));
            List<String> result = new ArrayList<>(matches.size());
            for (ObjectId id : matches) {
                result.add(id.getName());
            }
            return result;
        }
    }

    private static boolean reachesShallowBoundary(Repository repository, ObjectId startCommit, Set<ObjectId> shallowCommits)
            throws IOException
    {
        try (RevWalk walk = new RevWalk(repository)) {
            walk.setRetainBody(false);
            walk.markStart(walk.parseCommit(startCommit));
            RevCommit commit;
            while ((commit = walk.next()) != null) {
                if (shallowCommits.contains(commit)) {
                    return true;
                }
            }
            return false;
        }
    }

    private static boolean reachesShallowExcluding(Repository repository, ObjectId startCommit, ObjectId excludeCommit, Set<ObjectId> shallowCommits)
            throws IOException
    {
        try (RevWalk walk = new RevWalk(repository)) {
            walk.setRetainBody(false);
            walk.markStart(walk.parseCommit(startCommit));
            walk.markUninteresting(walk.parseCommit(excludeCommit));
            RevCommit commit;
            while ((commit = walk.next()) != null) {
                if (shallowCommits.contains(commit)) {
                    return true;
                }
            }
            return false;
        }
    }

    private static RevObject applyModifiers(RevWalk walk, RevObject start, String modifiers)
            throws IOException
    {
        RevObject current = start;
        int i = 0;
        int len = modifiers.length();
        while (i < len) {
            char op = modifiers.charAt(i);
            if (op == '~') {
                i++;
                int numStart = i;
                while (i < len && Character.isDigit(modifiers.charAt(i))) {
                    i++;
                }
                int count = numStart == i ? 1 : parseNonNegativeInt(modifiers.substring(numStart, i));
                current = peelToCommitOrNull(walk, current);
                if (current == null) {
                    return null;
                }
                RevCommit commit = (RevCommit) current;
                for (int step = 0; step < count; step++) {
                    if (commit.getParentCount() == 0) {
                        return null;
                    }
                    commit = walk.parseCommit(commit.getParent(0));
                }
                current = commit;
            }
            else if (op == '^') {
                i++;
                if (i < len && modifiers.charAt(i) == '{') {
                    int close = modifiers.indexOf('}', i + 1);
                    if (close < 0) {
                        return null;
                    }
                    String typeSpec = modifiers.substring(i + 1, close);
                    i = close + 1;
                    current = peelToType(walk, current, typeSpec);
                    if (current == null) {
                        return null;
                    }
                }
                else {
                    int numStart = i;
                    while (i < len && Character.isDigit(modifiers.charAt(i))) {
                        i++;
                    }
                    int parentNum = numStart == i ? 1 : parseNonNegativeInt(modifiers.substring(numStart, i));
                    current = peelToCommitOrNull(walk, current);
                    if (current == null) {
                        return null;
                    }
                    RevCommit commit = (RevCommit) current;
                    if (parentNum == 0) {
                        current = commit;
                    }
                    else if (parentNum <= commit.getParentCount()) {
                        current = walk.parseCommit(commit.getParent(parentNum - 1));
                    }
                    else {
                        return null;
                    }
                }
            }
            else {
                return null;
            }
        }
        return current;
    }

    private static RevObject peelToType(RevWalk walk, RevObject current, String typeSpec)
            throws IOException
    {
        return switch (typeSpec) {
            case "" -> TagsTable.peelTagChain(walk, current);
            case "object" -> current;
            case "commit" -> peelToCommitOrNull(walk, current);
            case "tree" -> {
                RevObject peeled = TagsTable.peelTagChain(walk, current);
                if (peeled.getType() == OBJ_COMMIT) {
                    yield walk.parseCommit(peeled).getTree();
                }
                yield peeled.getType() == OBJ_TREE ? walk.parseTree(peeled) : null;
            }
            case "blob" -> {
                RevObject peeled = TagsTable.peelTagChain(walk, current);
                yield peeled.getType() == OBJ_BLOB ? peeled : null;
            }
            case "tag" -> current.getType() == OBJ_TAG ? current : null;
            default -> null;
        };
    }

    private static RevCommit peelToCommitOrNull(RevWalk walk, RevObject object)
            throws IOException
    {
        RevObject peeled = TagsTable.peelTagChain(walk, object);
        return peeled.getType() == OBJ_COMMIT ? walk.parseCommit(peeled) : null;
    }

    private static Optional<ObjectId> findRefObjectId(List<Ref> refs, String refSpec)
    {
        return findExactRef(refs, refSpec)
                .or(() -> findExactRef(refs, R_REFS + refSpec))
                .or(() -> findExactRef(refs, R_TAGS + refSpec))
                .or(() -> findExactRef(refs, R_HEADS + refSpec))
                .or(() -> findExactRef(refs, R_REMOTES + refSpec))
                .or(() -> findExactRef(refs, R_REMOTES + refSpec + "/" + HEAD));
    }

    private static Optional<ObjectId> findExactRef(List<Ref> refs, String name)
    {
        return refs.stream()
                .filter(ref -> name.equals(ref.getName()) && ref.getObjectId() != null)
                .map(Ref::getObjectId)
                .findFirst();
    }

    private static int findPathSeparator(String expr)
    {
        int braceDepth = 0;
        for (int i = 0; i < expr.length(); i++) {
            char c = expr.charAt(i);
            if (c == '{') {
                braceDepth++;
            }
            else if (c == '}' && braceDepth > 0) {
                braceDepth--;
            }
            else if (c == ':' && braceDepth == 0) {
                return i;
            }
        }
        return -1;
    }

    private static int findFirstModifier(String expr)
    {
        for (int i = 0; i < expr.length(); i++) {
            char c = expr.charAt(i);
            if (c == '~' || c == '^') {
                return i;
            }
        }
        return -1;
    }

    private static boolean isHexPrefix(String value)
    {
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            boolean hex = (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F');
            if (!hex) {
                return false;
            }
        }
        return true;
    }

    private static int parseNonNegativeInt(String value)
    {
        int parsed = Integer.parseInt(value);
        if (parsed < 0) {
            throw new IllegalArgumentException("Negative revision offset: " + value);
        }
        return parsed;
    }

    private record TagCandidate(String name, long tagEpochSeconds)
    {
        static TagCandidate preferNewer(TagCandidate first, TagCandidate second)
        {
            if (second.tagEpochSeconds != first.tagEpochSeconds) {
                return second.tagEpochSeconds > first.tagEpochSeconds ? second : first;
            }
            return second.name.compareTo(first.name) < 0 ? second : first;
        }
    }

    private record TagMatch(ObjectId commitId, TagCandidate tag) {}
}
