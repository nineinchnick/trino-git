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

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSortedSet;
import org.eclipse.jgit.lib.PersonIdent;
import org.eclipse.jgit.lib.Ref;
import org.eclipse.jgit.lib.Repository;
import org.eclipse.jgit.revwalk.RevCommit;
import org.eclipse.jgit.revwalk.RevWalk;
import pl.net.was.trino.git.Mailmap.Identity;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static java.util.Locale.ENGLISH;
import static java.util.Objects.requireNonNull;
import static pl.net.was.trino.git.CommitWalks.walkCommits;

/**
 * Groups names and emails of authors and committers that belong to the same person:
 * all names used with the same email, and all emails used with the same name, transitively.
 */
public final class Identities
{
    private Identities() {}

    public static List<Group> group(Repository repository, List<Ref> refs, Mailmap mailmap)
    {
        UnionFind<Key> groups = new UnionFind<>();
        Map<Identity, Set<Identity>> rawByMapped = new HashMap<>();
        Set<Identity> mapped = new HashSet<>();
        try (RevWalk revWalk = new RevWalk(repository)) {
            Iterator<RevCommit> commits = walkCommits(revWalk, refs, Optional.empty());
            while (commits.hasNext()) {
                RevCommit commit = commits.next();
                for (PersonIdent person : List.of(commit.getAuthorIdent(), commit.getCommitterIdent())) {
                    Identity raw = new Identity(person.getName(), person.getEmailAddress());
                    Identity mappedIdentity = mailmap.map(raw);
                    Key identityKey = Key.identity(mappedIdentity);
                    groups.add(identityKey);
                    // union after mailmap so disambiguated shared emails/names stay separate, and never bridge on empty values
                    if (!mappedIdentity.name().isEmpty()) {
                        groups.union(identityKey, Key.name(mappedIdentity.name()));
                    }
                    if (!mappedIdentity.email().isEmpty()) {
                        groups.union(identityKey, Key.email(mappedIdentity.email().toLowerCase(ENGLISH)));
                    }
                    rawByMapped.computeIfAbsent(mappedIdentity, _ -> new HashSet<>()).add(raw);
                    if (!mappedIdentity.equals(raw)) {
                        mapped.add(mappedIdentity);
                    }
                }
                commit.disposeBody();
            }
        }

        Map<Key, List<Identity>> mappedByRoot = new HashMap<>();
        for (Identity mappedIdentity : mapped) {
            Key root = groups.find(Key.identity(mappedIdentity));
            mappedByRoot.computeIfAbsent(root, _ -> new ArrayList<>()).add(mappedIdentity);
        }

        Map<Key, List<Key>> members = groups.groups();
        ImmutableList.Builder<Group> result = ImmutableList.builder();
        for (Map.Entry<Key, List<Key>> entry : members.entrySet()) {
            ImmutableSortedSet.Builder<String> namesBuilder = ImmutableSortedSet.naturalOrder();
            ImmutableSortedSet.Builder<String> emailsBuilder = ImmutableSortedSet.naturalOrder();
            for (Key key : entry.getValue()) {
                if (key.identity() == null) {
                    continue;
                }
                Identity mappedIdentity = key.identity();
                namesBuilder.add(mappedIdentity.name());
                emailsBuilder.add(mappedIdentity.email());
                for (Identity raw : rawByMapped.getOrDefault(mappedIdentity, Set.of())) {
                    namesBuilder.add(raw.name());
                    emailsBuilder.add(raw.email());
                }
            }
            ImmutableSortedSet<String> names = namesBuilder.build();
            ImmutableSortedSet<String> emails = emailsBuilder.build();
            // prefer the identity set in the mailmap, and otherwise the first one in alphabetical order
            Identity primary = mappedByRoot.getOrDefault(entry.getKey(), List.of()).stream()
                    .min(Comparator.comparing(Identity::email).thenComparing(Identity::name))
                    .orElseGet(() -> new Identity(names.first(), emails.first()));
            result.add(new Group(
                    primary,
                    emails.stream().filter(email -> !email.equals(primary.email())).collect(toImmutableList()),
                    names.stream().filter(name -> !name.equals(primary.name())).collect(toImmutableList())));
        }
        return result.build();
    }

    public record Group(Identity primary, List<String> extraEmails, List<String> extraNames)
    {
        public Group
        {
            requireNonNull(primary, "primary is null");
            extraEmails = ImmutableList.copyOf(extraEmails);
            extraNames = ImmutableList.copyOf(extraNames);
        }
    }

    private enum KeyKind
    {
        IDENTITY,
        NAME,
        EMAIL,
    }

    private record Key(KeyKind kind, String value, Identity identity)
    {
        static Key identity(Identity identity)
        {
            return new Key(KeyKind.IDENTITY, null, identity);
        }

        static Key name(String value)
        {
            return new Key(KeyKind.NAME, value, null);
        }

        static Key email(String value)
        {
            return new Key(KeyKind.EMAIL, value, null);
        }
    }

    private static class UnionFind<T>
    {
        private final Map<T, T> parents = new HashMap<>();
        private final Map<T, Integer> ranks = new HashMap<>();

        void add(T element)
        {
            parents.putIfAbsent(element, element);
        }

        void union(T first, T second)
        {
            T firstRoot = find(first);
            T secondRoot = find(second);
            if (firstRoot.equals(secondRoot)) {
                return;
            }
            int firstRank = ranks.getOrDefault(firstRoot, 0);
            int secondRank = ranks.getOrDefault(secondRoot, 0);
            if (firstRank < secondRank) {
                parents.put(firstRoot, secondRoot);
                return;
            }
            parents.put(secondRoot, firstRoot);
            if (firstRank == secondRank) {
                ranks.put(firstRoot, firstRank + 1);
            }
        }

        Map<T, List<T>> groups()
        {
            Map<T, List<T>> groups = new HashMap<>();
            for (T element : List.copyOf(parents.keySet())) {
                groups.computeIfAbsent(find(element), _ -> new ArrayList<>()).add(element);
            }
            return groups;
        }

        T find(T element)
        {
            parents.putIfAbsent(element, element);
            T root = element;
            while (!parents.get(root).equals(root)) {
                root = parents.get(root);
            }
            T current = element;
            while (!current.equals(root)) {
                T next = parents.get(current);
                parents.put(current, root);
                current = next;
            }
            return root;
        }
    }
}
