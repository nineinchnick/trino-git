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

import com.google.common.collect.AbstractIterator;
import com.google.common.collect.ImmutableList;
import io.trino.spi.TrinoException;
import org.eclipse.jgit.errors.IncorrectObjectTypeException;
import org.eclipse.jgit.errors.InvalidObjectIdException;
import org.eclipse.jgit.errors.MissingObjectException;
import org.eclipse.jgit.lib.ObjectId;
import org.eclipse.jgit.lib.Ref;
import org.eclipse.jgit.revwalk.RevCommit;
import org.eclipse.jgit.revwalk.RevObject;
import org.eclipse.jgit.revwalk.RevWalk;

import java.io.IOException;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

import static org.eclipse.jgit.lib.Constants.OBJ_COMMIT;
import static pl.net.was.trino.git.GitErrorCode.GIT_READ_ERROR;

final class CommitWalks
{
    private CommitWalks() {}

    /**
     * Returns the selected commits, or all commits reachable from any of the refs, if none are selected.
     */
    static Iterator<RevCommit> walkCommits(RevWalk revWalk, List<Ref> refs, Optional<List<String>> commitIds)
    {
        if (commitIds.isEmpty()) {
            try {
                for (Ref ref : refs) {
                    markStart(revWalk, ref);
                }
            }
            catch (IOException e) {
                throw new TrinoException(GIT_READ_ERROR, "Failed to read refs", e);
            }
            return new AbstractIterator<>()
            {
                @Override
                protected RevCommit computeNext()
                {
                    try {
                        RevCommit next = revWalk.next();
                        return next != null ? next : endOfData();
                    }
                    catch (IOException e) {
                        throw new TrinoException(GIT_READ_ERROR, "Failed to read commits", e);
                    }
                }
            };
        }
        return commitIds.orElseThrow().stream().map(id -> parseExactCommit(revWalk, id)).filter(Objects::nonNull).iterator();
    }

    static List<String> filterReachableCommits(RevWalk revWalk, List<Ref> refs, List<String> commitIds)
    {
        if (commitIds.isEmpty()) {
            return List.of();
        }
        Set<ObjectId> remaining = new HashSet<>();
        for (String id : commitIds) {
            RevCommit commit = parseExactCommit(revWalk, id);
            if (commit != null) {
                remaining.add(commit.copy());
            }
        }
        if (remaining.isEmpty()) {
            return List.of();
        }
        List<RevCommit> tips = peelCommitRefs(revWalk, refs);
        if (tips.isEmpty()) {
            return List.of();
        }
        revWalk.reset();
        Set<ObjectId> found = new HashSet<>(remaining.size());
        try {
            for (RevCommit tip : tips) {
                revWalk.markStart(tip);
            }
            RevCommit current;
            while (!remaining.isEmpty() && (current = revWalk.next()) != null) {
                if (Thread.currentThread().isInterrupted()) {
                    throw new TrinoException(GIT_READ_ERROR, "Interrupted while checking commit reachability");
                }
                if (remaining.remove(current)) {
                    found.add(current.copy());
                }
            }
        }
        catch (IOException e) {
            throw new TrinoException(GIT_READ_ERROR, "Failed to read commits", e);
        }
        if (found.isEmpty()) {
            return List.of();
        }
        ImmutableList.Builder<String> reachable = ImmutableList.builderWithExpectedSize(found.size());
        for (String id : commitIds) {
            try {
                if (found.contains(ObjectId.fromString(id))) {
                    reachable.add(id);
                }
            }
            catch (InvalidObjectIdException _) {
                // invalid ids were never added to found
            }
        }
        return reachable.build();
    }

    private static RevCommit parseExactCommit(RevWalk revWalk, String id)
    {
        try {
            RevCommit commit = revWalk.parseCommit(ObjectId.fromString(id));
            // annotated tags are peeled to the commit they point to, which has a different id
            return commit.getId().getName().equals(id) ? commit : null;
        }
        catch (InvalidObjectIdException | MissingObjectException | IncorrectObjectTypeException _) {
            // ids from filters don't have to exist or point to commits, they just don't match any rows
            return null;
        }
        catch (IOException e) {
            throw new TrinoException(GIT_READ_ERROR, "Failed to read commit " + id, e);
        }
    }

    private static List<RevCommit> peelCommitRefs(RevWalk revWalk, List<Ref> refs)
    {
        ImmutableList.Builder<RevCommit> tips = ImmutableList.builder();
        try {
            for (Ref ref : refs) {
                if (ref.getObjectId() == null) {
                    continue;
                }
                RevObject object = TagsTable.peelTagChain(revWalk, revWalk.parseAny(ref.getObjectId()));
                if (object.getType() == OBJ_COMMIT) {
                    tips.add(revWalk.parseCommit(object));
                }
            }
        }
        catch (IOException e) {
            throw new TrinoException(GIT_READ_ERROR, "Failed to read refs", e);
        }
        return tips.build();
    }

    private static void markStart(RevWalk revWalk, Ref ref)
            throws IOException
    {
        // symbolic refs to unborn branches, like HEAD in an empty repository, don't point to any object
        if (ref.getObjectId() == null) {
            return;
        }
        // refs can point to annotated tags, and these, like any ref, to trees or blobs
        RevObject object = TagsTable.peelTagChain(revWalk, revWalk.parseAny(ref.getObjectId()));
        if (object.getType() == OBJ_COMMIT) {
            revWalk.markStart(revWalk.parseCommit(object));
        }
    }
}
