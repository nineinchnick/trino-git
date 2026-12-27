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
import com.google.inject.Inject;

import java.net.URI;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

import static java.util.Objects.requireNonNull;

/**
 * Tracks when users asked to refresh repositories, on the coordinator, so the generation can be sent to workers in splits.
 * Aliased schemas pointing to the same repository URL share one generation counter.
 */
public class RefreshGenerations
{
    private final Map<String, String> schemaToRepositoryKey;
    private final ConcurrentMap<String, Long> generations = new ConcurrentHashMap<>();

    @Inject
    public RefreshGenerations(GitConfig config)
    {
        requireNonNull(config, "config is null");
        ImmutableMap.Builder<String, String> keys = ImmutableMap.builder();
        for (Map.Entry<String, URI> entry : config.getAllRepositories().entrySet()) {
            keys.put(entry.getKey(), GitRepositoryManager.repositoryKey(entry.getValue()));
        }
        this.schemaToRepositoryKey = keys.buildOrThrow();
    }

    public long get(String schemaName)
    {
        return generations.getOrDefault(keyFor(schemaName), 0L);
    }

    public void refresh(String schemaName)
    {
        // generations start at the current time, so they keep growing after the coordinator restarts
        generations.merge(keyFor(schemaName), System.currentTimeMillis(), (previous, now) -> Math.max(previous + 1, now));
    }

    private String keyFor(String schemaName)
    {
        return schemaToRepositoryKey.getOrDefault(schemaName, schemaName);
    }
}
