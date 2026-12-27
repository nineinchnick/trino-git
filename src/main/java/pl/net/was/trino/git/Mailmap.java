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

import com.google.common.collect.ImmutableMap;
import org.eclipse.jgit.lib.FileMode;
import org.eclipse.jgit.lib.ObjectId;
import org.eclipse.jgit.lib.ObjectLoader;
import org.eclipse.jgit.lib.ObjectReader;
import org.eclipse.jgit.lib.Ref;
import org.eclipse.jgit.lib.Repository;
import org.eclipse.jgit.revwalk.RevCommit;
import org.eclipse.jgit.revwalk.RevObject;
import org.eclipse.jgit.revwalk.RevWalk;
import org.eclipse.jgit.treewalk.TreeWalk;

import java.io.IOException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static com.google.common.base.Ascii.toLowerCase;
import static java.nio.charset.StandardCharsets.UTF_8;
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
    public static final Mailmap EMPTY = new Mailmap(ImmutableMap.of());

    static final int MAX_MAILMAP_BYTES = 1024 * 1024;

    private final Map<String, EmailRules> entries;

    private Mailmap(Map<String, EmailRules> entries)
    {
        this.entries = ImmutableMap.copyOf(requireNonNull(entries, "entries is null"));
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
        try (RevWalk walk = new RevWalk(repository);
                ObjectReader reader = repository.newObjectReader()) {
            walk.setRetainBody(false);
            RevObject peeled = walk.peel(walk.parseAny(headId.orElseThrow()));
            if (!(peeled instanceof RevCommit head)) {
                return EMPTY;
            }
            try (TreeWalk treeWalk = TreeWalk.forPath(reader, ".mailmap", head.getTree())) {
                if (treeWalk == null) {
                    return EMPTY;
                }
                FileMode mode = treeWalk.getFileMode(0);
                if (mode != FileMode.REGULAR_FILE && mode != FileMode.EXECUTABLE_FILE) {
                    return EMPTY;
                }
                ObjectId blobId = treeWalk.getObjectId(0);
                // check blob size before open() so oversized packed blobs are not materialized into heap
                if (reader.getObjectSize(blobId, OBJ_BLOB) > MAX_MAILMAP_BYTES) {
                    return EMPTY;
                }
                ObjectLoader loader = reader.open(blobId, OBJ_BLOB);
                if (loader.isLarge() || loader.getSize() > MAX_MAILMAP_BYTES) {
                    return EMPTY;
                }
                return parse(new String(loader.getCachedBytes(MAX_MAILMAP_BYTES), UTF_8));
            }
        }
    }

    public static Mailmap parse(String contents)
    {
        Map<String, MutableEmailRules> builders = new HashMap<>();
        contents.lines().forEach(rawLine -> parseLine(rawLine, builders));
        ImmutableMap.Builder<String, EmailRules> entries = ImmutableMap.builderWithExpectedSize(builders.size());
        for (Map.Entry<String, MutableEmailRules> entry : builders.entrySet()) {
            entries.put(entry.getKey(), entry.getValue().build());
        }
        return new Mailmap(entries.buildOrThrow());
    }

    public Identity map(Identity identity)
    {
        EmailRules rules = entries.get(toLowerCase(identity.email()));
        if (rules == null) {
            return identity;
        }
        // name-specific rules do not inherit fields from generic email-only rules, matching git check-mailmap
        Rule rule = rules.byCommitName().get(toLowerCase(identity.name()));
        if (rule == null) {
            rule = rules.generic();
        }
        if (rule == null || (rule.properName().isEmpty() && rule.properEmail().isEmpty())) {
            return identity;
        }
        return new Identity(rule.properName().orElse(identity.name()), rule.properEmail().orElse(identity.email()));
    }

    private static void parseLine(String rawLine, Map<String, MutableEmailRules> entries)
    {
        String line = rawLine.strip();
        if (line.isEmpty() || line.startsWith("#")) {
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
        String rest = line.substring(firstClose + 1).strip();
        // parse a second <commit@email> before treating '#' as a comment so names like '#Joe <j@j>' work
        int secondOpen = rest.indexOf('<');
        int secondClose = secondOpen >= 0 ? rest.indexOf('>', secondOpen + 1) : -1;
        if (secondOpen < 0 || secondClose < 0) {
            // Proper Name <commit@email> [ignored trailing text] (a bare <email> without proper name is a no-op)
            if (firstName.isPresent() && firstEmail.isPresent()) {
                entries.computeIfAbsent(toLowerCase(firstEmail.orElseThrow()), _ -> new MutableEmailRules())
                        .setGeneric(firstName, Optional.empty());
            }
            return;
        }
        // two-address forms require a non-empty replacement email (matching git mailmap.c)
        if (firstEmail.isEmpty()) {
            return;
        }
        Optional<String> commitName = nonEmpty(rest.substring(0, secondOpen)).map(Mailmap::asciiLower);
        String commitEmail = toLowerCase(rest.substring(secondOpen + 1, secondClose).strip());
        // [Proper Name] <proper@email> [Commit Name] <commit@email> [ignored trailing text]
        MutableEmailRules rules = entries.computeIfAbsent(commitEmail, _ -> new MutableEmailRules());
        if (commitName.isPresent()) {
            rules.setForCommitName(commitName.orElseThrow(), firstName, firstEmail);
        }
        else {
            rules.setGeneric(firstName, firstEmail);
        }
    }

    private static String asciiLower(String value)
    {
        return toLowerCase(value);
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

    private record Rule(Optional<String> properName, Optional<String> properEmail) {}

    private record EmailRules(Rule generic, Map<String, Rule> byCommitName) {}

    private static final class MutableEmailRules
    {
        private Optional<String> genericName = Optional.empty();
        private Optional<String> genericEmail = Optional.empty();
        private final Map<String, Rule> byCommitName = new HashMap<>();

        void setGeneric(Optional<String> properName, Optional<String> properEmail)
        {
            // later rules override earlier rules while allowing split name-only and email-only lines to combine
            if (properName.isPresent()) {
                genericName = properName;
            }
            if (properEmail.isPresent()) {
                genericEmail = properEmail;
            }
        }

        void setForCommitName(String commitName, Optional<String> properName, Optional<String> properEmail)
        {
            byCommitName.put(commitName, new Rule(properName, properEmail));
        }

        EmailRules build()
        {
            Rule generic = genericName.isPresent() || genericEmail.isPresent()
                    ? new Rule(genericName, genericEmail)
                    : null;
            return new EmailRules(generic, ImmutableMap.copyOf(byCommitName));
        }
    }
}
