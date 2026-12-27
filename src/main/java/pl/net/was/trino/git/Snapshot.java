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

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.google.common.collect.ImmutableMap;
import io.airlift.slice.SizeOf;
import org.eclipse.jgit.lib.ObjectId;
import org.eclipse.jgit.lib.ObjectIdRef;
import org.eclipse.jgit.lib.Ref;
import org.eclipse.jgit.lib.Repository;
import org.eclipse.jgit.lib.SymbolicRef;

import java.io.IOException;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

import static io.airlift.slice.SizeOf.estimatedSizeOf;
import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.SizeOf.sizeOf;
import static java.util.Objects.requireNonNull;
import static org.eclipse.jgit.lib.Constants.HEAD;

/**
 * State of a repository to read: refs pinned to commits, so all scans of a query read the same commits, or the latest
 * refs, and the refresh generation the repository must have been fetched for.
 */
public final class Snapshot
{
    private static final int INSTANCE_SIZE = instanceSize(Snapshot.class);

    private final long refreshGeneration;
    private final Optional<Map<String, String>> refs;
    private final Optional<String> headTarget;
    private final Map<String, String> symbolicTargets;

    @JsonCreator
    Snapshot(
            @JsonProperty("refreshGeneration") long refreshGeneration,
            @JsonProperty("refs") Optional<Map<String, String>> refs,
            @JsonProperty("headTarget") Optional<String> headTarget,
            @JsonProperty("symbolicTargets") Optional<Map<String, String>> symbolicTargets)
    {
        this.refreshGeneration = refreshGeneration;
        this.refs = requireNonNull(refs, "refs is null").map(ImmutableMap::copyOf);
        Optional<String> effectiveHeadTarget = headTarget == null ? Optional.empty() : headTarget;
        Map<String, String> targets = new HashMap<>();
        if (symbolicTargets != null && symbolicTargets.isPresent()) {
            targets.putAll(symbolicTargets.orElseThrow());
        }
        if (effectiveHeadTarget.isPresent()) {
            targets.putIfAbsent(HEAD, effectiveHeadTarget.orElseThrow());
        }
        this.symbolicTargets = ImmutableMap.copyOf(targets);
        this.headTarget = Optional.ofNullable(this.symbolicTargets.get(HEAD));
    }

    public Snapshot(long refreshGeneration, Optional<Map<String, String>> refs, Optional<String> headTarget)
    {
        this(refreshGeneration, refs, headTarget, Optional.empty());
    }

    public Snapshot(long refreshGeneration, Optional<Map<String, String>> refs)
    {
        this(refreshGeneration, refs, Optional.empty(), Optional.empty());
    }

    public static Snapshot latest(long refreshGeneration)
    {
        return new Snapshot(refreshGeneration, Optional.empty(), Optional.empty(), Optional.empty());
    }

    public static Snapshot pinned(long refreshGeneration, Map<String, String> refs, Map<String, String> symbolicTargets)
    {
        return new Snapshot(
                refreshGeneration,
                Optional.of(refs),
                Optional.ofNullable(symbolicTargets.get(HEAD)),
                Optional.of(symbolicTargets));
    }

    @JsonProperty
    public long refreshGeneration()
    {
        return refreshGeneration;
    }

    @JsonProperty
    public Optional<Map<String, String>> refs()
    {
        return refs;
    }

    @JsonProperty
    public Optional<String> headTarget()
    {
        return headTarget;
    }

    @JsonProperty
    public Map<String, String> symbolicTargets()
    {
        return symbolicTargets;
    }

    public List<Ref> getRefs(Repository repository)
            throws IOException
    {
        if (refs.isEmpty()) {
            return repository.getRefDatabase().getRefs();
        }
        Map<String, String> pinned = refs.orElseThrow();
        Map<String, Ref> resolved = new HashMap<>(pinned.size() + symbolicTargets.size());
        for (Map.Entry<String, String> entry : pinned.entrySet()) {
            if (!symbolicTargets.containsKey(entry.getKey())) {
                resolved.put(entry.getKey(), new ObjectIdRef.Unpeeled(Ref.Storage.NETWORK, entry.getKey(), ObjectId.fromString(entry.getValue())));
            }
        }
        for (String name : symbolicTargets.keySet()) {
            resolveSymbolicRef(name, resolved, new HashSet<>());
        }
        return List.copyOf(resolved.values());
    }

    private Ref resolveSymbolicRef(String name, Map<String, Ref> resolved, Set<String> visiting)
    {
        Ref existing = resolved.get(name);
        if (existing != null) {
            return existing;
        }
        String targetName = symbolicTargets.get(name);
        if (targetName == null) {
            return new ObjectIdRef.Unpeeled(Ref.Storage.NEW, name, null);
        }
        if (!visiting.add(name)) {
            return new ObjectIdRef.Unpeeled(Ref.Storage.NEW, name, null);
        }
        Ref target = symbolicTargets.containsKey(targetName)
                ? resolveSymbolicRef(targetName, resolved, visiting)
                : resolved.getOrDefault(targetName, new ObjectIdRef.Unpeeled(Ref.Storage.NEW, targetName, null));
        SymbolicRef symbolicRef = new SymbolicRef(name, target);
        resolved.put(name, symbolicRef);
        visiting.remove(name);
        return symbolicRef;
    }

    @JsonIgnore
    public long getRetainedSizeInBytes()
    {
        return INSTANCE_SIZE
                + sizeOf(refs, map -> estimatedSizeOf(map, SizeOf::estimatedSizeOf, SizeOf::estimatedSizeOf))
                + sizeOf(headTarget, SizeOf::estimatedSizeOf)
                + estimatedSizeOf(symbolicTargets, SizeOf::estimatedSizeOf, SizeOf::estimatedSizeOf);
    }

    @Override
    public boolean equals(Object o)
    {
        if (this == o) {
            return true;
        }
        if (!(o instanceof Snapshot other)) {
            return false;
        }
        return refreshGeneration == other.refreshGeneration
                && refs.equals(other.refs)
                && headTarget.equals(other.headTarget)
                && symbolicTargets.equals(other.symbolicTargets);
    }

    @Override
    public int hashCode()
    {
        return Objects.hash(refreshGeneration, refs, headTarget, symbolicTargets);
    }

    @Override
    public String toString()
    {
        return "Snapshot[refreshGeneration=%d, refs=%s, symbolicTargets=%s]".formatted(refreshGeneration, refs, symbolicTargets);
    }
}
