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

import com.google.inject.Inject;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

import static java.util.Objects.requireNonNull;

/**
 * Tracks when users asked to refresh repositories, on the coordinator, so the generation can be sent to workers in splits.
 * Aliased schemas pointing to the same repository storage instance share one generation counter.
 */
public class RefreshGenerations
{
    private final RepositoryRegistry registry;
    private final ConcurrentMap<String, Long> generations = new ConcurrentHashMap<>();
    private final Object mutationLock = new Object();

    @Inject
    public RefreshGenerations(RepositoryRegistry registry)
    {
        this.registry = requireNonNull(registry, "registry is null");
    }

    RefreshGenerations(GitConfig config)
    {
        this(new RepositoryRegistry(requireNonNull(config, "config is null")));
    }

    public long get(String schemaName)
    {
        return registry.findSpec(schemaName)
                .map(spec -> getByKey(spec.repositoryKey()))
                .orElse(0L);
    }

    public long getByKey(String repositoryKey)
    {
        return generations.getOrDefault(requireNonNull(repositoryKey, "repositoryKey is null"), 0L);
    }

    public boolean refresh(String schemaName)
    {
        return registry.findSpec(schemaName)
                .map(spec -> refreshByKey(spec.repositoryKey()))
                .orElse(false);
    }

    public boolean refreshByKey(String repositoryKey)
    {
        requireNonNull(repositoryKey, "repositoryKey is null");
        synchronized (mutationLock) {
            if (!registry.hasRepositoryKey(repositoryKey)) {
                return false;
            }
            // generations start at the current time, so they keep growing after the coordinator restarts
            generations.merge(repositoryKey, System.currentTimeMillis(), (previous, now) -> Math.max(previous + 1, now));
            return true;
        }
    }

    public void removeKey(String repositoryKey)
    {
        requireNonNull(repositoryKey, "repositoryKey is null");
        synchronized (mutationLock) {
            if (!registry.hasRepositoryKey(repositoryKey)) {
                generations.remove(repositoryKey);
            }
        }
    }
}
