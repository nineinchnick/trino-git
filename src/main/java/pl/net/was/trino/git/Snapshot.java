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

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.google.common.collect.ImmutableMap;
import io.airlift.slice.SizeOf;
import org.eclipse.jgit.lib.ObjectId;
import org.eclipse.jgit.lib.ObjectIdRef;
import org.eclipse.jgit.lib.Ref;
import org.eclipse.jgit.lib.Repository;
import org.eclipse.jgit.lib.SymbolicRef;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static io.airlift.slice.SizeOf.estimatedSizeOf;
import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.SizeOf.sizeOf;
import static java.util.Objects.requireNonNull;
import static org.eclipse.jgit.lib.Constants.HEAD;

/**
 * State of a repository to read: refs pinned to commits, so all scans of a query read the same commits, or the latest
 * refs, and the refresh generation the repository must have been fetched for.
 */
public record Snapshot(long refreshGeneration, Optional<Map<String, String>> refs, Optional<String> headTarget)
{
    private static final int INSTANCE_SIZE = instanceSize(Snapshot.class);

    public Snapshot
    {
        refs = requireNonNull(refs, "refs is null").map(ImmutableMap::copyOf);
        requireNonNull(headTarget, "headTarget is null");
    }

    public Snapshot(long refreshGeneration, Optional<Map<String, String>> refs)
    {
        this(refreshGeneration, refs, Optional.empty());
    }

    public static Snapshot latest(long refreshGeneration)
    {
        return new Snapshot(refreshGeneration, Optional.empty(), Optional.empty());
    }

    public List<Ref> getRefs(Repository repository)
            throws IOException
    {
        if (refs.isEmpty()) {
            return repository.getRefDatabase().getRefs();
        }
        Map<String, String> pinned = refs.orElseThrow();
        Map<String, Ref> byName = new HashMap<>(pinned.size());
        for (Map.Entry<String, String> entry : pinned.entrySet()) {
            byName.put(entry.getKey(), new ObjectIdRef.Unpeeled(Ref.Storage.NETWORK, entry.getKey(), ObjectId.fromString(entry.getValue())));
        }
        if (headTarget.isPresent()) {
            Ref target = byName.get(headTarget.orElseThrow());
            if (target != null) {
                byName.put(HEAD, new SymbolicRef(HEAD, target));
            }
        }
        return List.copyOf(new ArrayList<>(byName.values()));
    }

    @JsonIgnore
    public long getRetainedSizeInBytes()
    {
        return INSTANCE_SIZE
                + sizeOf(refs, map -> estimatedSizeOf(map, SizeOf::estimatedSizeOf, SizeOf::estimatedSizeOf))
                + sizeOf(headTarget, SizeOf::estimatedSizeOf);
    }
}
