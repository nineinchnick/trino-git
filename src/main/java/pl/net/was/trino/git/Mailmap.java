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

import com.google.common.collect.ImmutableListMultimap;
import org.eclipse.jgit.lib.FileMode;
import org.eclipse.jgit.lib.ObjectId;
import org.eclipse.jgit.lib.ObjectLoader;
import org.eclipse.jgit.lib.Ref;
import org.eclipse.jgit.lib.Repository;
import org.eclipse.jgit.revwalk.RevCommit;
import org.eclipse.jgit.revwalk.RevObject;
import org.eclipse.jgit.revwalk.RevWalk;
import org.eclipse.jgit.treewalk.TreeWalk;

import java.io.IOException;
import java.util.List;
import java.util.Optional;

import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.Locale.ENGLISH;
import static java.util.Objects.requireNonNull;
import static org.eclipse.jgit.lib.Constants.HEAD;
import static org.eclipse.jgit.lib.Constants.OBJ_BLOB;

/**
 * Maps names and emails used in commits to the ones people want to be known by, like git does with a .mailmap file.
 *
 * @see <a href="https://git-scm.com/docs/gitmailmap">gitmailmap</a>
 */
public final class Mailmap
{
    public static final Mailmap EMPTY = new Mailmap(ImmutableListMultimap.of());

    private static final int MAX_MAILMAP_BYTES = 1024 * 1024;

    private final ImmutableListMultimap<String, Entry> entries;

    private Mailmap(ImmutableListMultimap<String, Entry> entries)
    {
        this.entries = requireNonNull(entries, "entries is null");
    }

    public static Mailmap read(Repository repository, List<Ref> refs)
            throws IOException
    {
        // like git in a bare repository, read the file from HEAD
        Optional<ObjectId> headId = refs.stream()
                .filter(ref -> ref.getName().equals(HEAD) && ref.getObjectId() != null)
                .map(Ref::getObjectId)
                .findFirst();
        if (headId.isEmpty()) {
            return EMPTY;
        }
        try (RevWalk walk = new RevWalk(repository)) {
            walk.setRetainBody(false);
            RevObject peeled = walk.peel(walk.parseAny(headId.orElseThrow()));
            if (!(peeled instanceof RevCommit head)) {
                return EMPTY;
            }
            try (TreeWalk treeWalk = TreeWalk.forPath(repository, ".mailmap", head.getTree())) {
                if (treeWalk == null) {
                    return EMPTY;
                }
                FileMode mode = treeWalk.getFileMode(0);
                if (mode != FileMode.REGULAR_FILE && mode != FileMode.EXECUTABLE_FILE) {
                    return EMPTY;
                }
                ObjectLoader loader = repository.open(treeWalk.getObjectId(0), OBJ_BLOB);
                if (loader.isLarge() || loader.getSize() > MAX_MAILMAP_BYTES) {
                    return EMPTY;
                }
                return parse(new String(loader.getCachedBytes(MAX_MAILMAP_BYTES), UTF_8));
            }
        }
    }

    public static Mailmap parse(String contents)
    {
        ImmutableListMultimap.Builder<String, Entry> entries = ImmutableListMultimap.builder();
        contents.lines().forEach(rawLine -> parseLine(rawLine, entries));
        return new Mailmap(entries.build());
    }

    public Identity map(Identity identity)
    {
        List<Entry> candidates = entries.get(identity.email().toLowerCase(ENGLISH));
        if (candidates.isEmpty()) {
            return identity;
        }
        String commitName = identity.name().toLowerCase(ENGLISH);
        Optional<String> properName = Optional.empty();
        Optional<String> properEmail = Optional.empty();
        // entries matching both commit name and email take precedence over email-only entries
        for (Entry candidate : candidates) {
            if (candidate.commitName().map(commitName::equals).orElse(false)) {
                if (properName.isEmpty() && candidate.properName().isPresent()) {
                    properName = candidate.properName();
                }
                if (properEmail.isEmpty() && candidate.properEmail().isPresent()) {
                    properEmail = candidate.properEmail();
                }
            }
        }
        for (Entry candidate : candidates) {
            if (candidate.commitName().isEmpty()) {
                if (properName.isEmpty() && candidate.properName().isPresent()) {
                    properName = candidate.properName();
                }
                if (properEmail.isEmpty() && candidate.properEmail().isPresent()) {
                    properEmail = candidate.properEmail();
                }
            }
        }
        if (properName.isEmpty() && properEmail.isEmpty()) {
            return identity;
        }
        return new Identity(properName.orElse(identity.name()), properEmail.orElse(identity.email()));
    }

    private static void parseLine(String rawLine, ImmutableListMultimap.Builder<String, Entry> entries)
    {
        int comment = rawLine.indexOf('#');
        String line = (comment >= 0 ? rawLine.substring(0, comment) : rawLine).strip();
        if (line.isEmpty()) {
            return;
        }
        int firstOpen = line.indexOf('<');
        if (firstOpen < 0) {
            return;
        }
        int firstClose = line.indexOf('>', firstOpen + 1);
        if (firstClose < 0) {
            return;
        }
        Optional<String> firstName = nonEmpty(line.substring(0, firstOpen));
        Optional<String> firstEmail = nonEmpty(line.substring(firstOpen + 1, firstClose));
        if (firstEmail.isEmpty()) {
            return;
        }
        String rest = line.substring(firstClose + 1).strip();
        if (rest.isEmpty()) {
            // Proper Name <commit@email> (a bare <email> without proper name is a no-op)
            if (firstName.isPresent()) {
                entries.put(firstEmail.orElseThrow().toLowerCase(ENGLISH), new Entry(firstName, Optional.empty(), Optional.empty()));
            }
            return;
        }
        int secondOpen = rest.indexOf('<');
        if (secondOpen < 0) {
            return;
        }
        int secondClose = rest.indexOf('>', secondOpen + 1);
        if (secondClose < 0 || !rest.substring(secondClose + 1).isBlank()) {
            return;
        }
        Optional<String> commitName = nonEmpty(rest.substring(0, secondOpen)).map(name -> name.toLowerCase(ENGLISH));
        Optional<String> commitEmail = nonEmpty(rest.substring(secondOpen + 1, secondClose));
        if (commitEmail.isEmpty()) {
            return;
        }
        // [Proper Name] <proper@email> [Commit Name] <commit@email>
        entries.put(commitEmail.orElseThrow().toLowerCase(ENGLISH), new Entry(firstName, firstEmail, commitName));
    }

    private static Optional<String> nonEmpty(String value)
    {
        return Optional.ofNullable(value).map(String::strip).filter(stripped -> !stripped.isEmpty());
    }

    public record Identity(String name, String email)
    {
        public Identity
        {
            requireNonNull(name, "name is null");
            requireNonNull(email, "email is null");
        }
    }

    private record Entry(Optional<String> properName, Optional<String> properEmail, Optional<String> commitName) {}
}
