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
import com.google.common.collect.ImmutableSet;

import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.Set;

final class ScanFilter
{
    private static final ScanFilter EMPTY = builder().build();

    private final Optional<List<String>> ids;
    private final Optional<List<String>> paths;
    private final Optional<List<String>> objectIds;
    private final Optional<String> pathPrefix;
    private final OptionalInt maxDepth;
    private final Optional<Set<String>> changeTypes;
    private final Optional<List<String>> oldPaths;
    private final Optional<Set<String>> refNames;
    private final OptionalLong minCommitEpochSeconds;
    private final OptionalLong maxCommitEpochSeconds;
    private final OptionalLong limit;

    private ScanFilter(Builder builder)
    {
        this.ids = builder.ids.map(ImmutableList::copyOf);
        this.paths = builder.paths.map(ImmutableList::copyOf);
        this.objectIds = builder.objectIds.map(ImmutableList::copyOf);
        this.pathPrefix = builder.pathPrefix;
        this.maxDepth = builder.maxDepth;
        this.changeTypes = builder.changeTypes.map(ImmutableSet::copyOf);
        this.oldPaths = builder.oldPaths.map(ImmutableList::copyOf);
        this.refNames = builder.refNames.map(ImmutableSet::copyOf);
        this.minCommitEpochSeconds = builder.minCommitEpochSeconds;
        this.maxCommitEpochSeconds = builder.maxCommitEpochSeconds;
        this.limit = builder.limit;
    }

    static ScanFilter empty()
    {
        return EMPTY;
    }

    static Builder builder()
    {
        return new Builder();
    }

    Optional<List<String>> ids()
    {
        return ids;
    }

    Optional<List<String>> paths()
    {
        return paths;
    }

    Optional<List<String>> objectIds()
    {
        return objectIds;
    }

    Optional<String> pathPrefix()
    {
        return pathPrefix;
    }

    OptionalInt maxDepth()
    {
        return maxDepth;
    }

    Optional<Set<String>> changeTypes()
    {
        return changeTypes;
    }

    Optional<List<String>> oldPaths()
    {
        return oldPaths;
    }

    Optional<Set<String>> refNames()
    {
        return refNames;
    }

    OptionalLong minCommitEpochSeconds()
    {
        return minCommitEpochSeconds;
    }

    OptionalLong maxCommitEpochSeconds()
    {
        return maxCommitEpochSeconds;
    }

    OptionalLong limit()
    {
        return limit;
    }

    boolean hasCommitTimeBounds()
    {
        return minCommitEpochSeconds.isPresent() || maxCommitEpochSeconds.isPresent();
    }

    boolean matchesCommitTime(long epochSeconds)
    {
        if (minCommitEpochSeconds.isPresent() && epochSeconds < minCommitEpochSeconds.orElseThrow()) {
            return false;
        }
        if (maxCommitEpochSeconds.isPresent() && epochSeconds > maxCommitEpochSeconds.orElseThrow()) {
            return false;
        }
        return true;
    }

    static final class Builder
    {
        private Optional<List<String>> ids = Optional.empty();
        private Optional<List<String>> paths = Optional.empty();
        private Optional<List<String>> objectIds = Optional.empty();
        private Optional<String> pathPrefix = Optional.empty();
        private OptionalInt maxDepth = OptionalInt.empty();
        private Optional<Set<String>> changeTypes = Optional.empty();
        private Optional<List<String>> oldPaths = Optional.empty();
        private Optional<Set<String>> refNames = Optional.empty();
        private OptionalLong minCommitEpochSeconds = OptionalLong.empty();
        private OptionalLong maxCommitEpochSeconds = OptionalLong.empty();
        private OptionalLong limit = OptionalLong.empty();

        Builder setIds(Optional<List<String>> ids)
        {
            this.ids = ids;
            return this;
        }

        Builder setPaths(Optional<List<String>> paths)
        {
            this.paths = paths;
            return this;
        }

        Builder setObjectIds(Optional<List<String>> objectIds)
        {
            this.objectIds = objectIds;
            return this;
        }

        Builder setPathPrefix(Optional<String> pathPrefix)
        {
            this.pathPrefix = pathPrefix;
            return this;
        }

        Builder setMaxDepth(OptionalInt maxDepth)
        {
            this.maxDepth = maxDepth;
            return this;
        }

        Builder setChangeTypes(Optional<Set<String>> changeTypes)
        {
            this.changeTypes = changeTypes;
            return this;
        }

        Builder setOldPaths(Optional<List<String>> oldPaths)
        {
            this.oldPaths = oldPaths;
            return this;
        }

        Builder setRefNames(Optional<Set<String>> refNames)
        {
            this.refNames = refNames;
            return this;
        }

        Builder setMinCommitEpochSeconds(OptionalLong minCommitEpochSeconds)
        {
            this.minCommitEpochSeconds = minCommitEpochSeconds;
            return this;
        }

        Builder setMaxCommitEpochSeconds(OptionalLong maxCommitEpochSeconds)
        {
            this.maxCommitEpochSeconds = maxCommitEpochSeconds;
            return this;
        }

        Builder setLimit(OptionalLong limit)
        {
            this.limit = limit;
            return this;
        }

        ScanFilter build()
        {
            return new ScanFilter(this);
        }
    }
}
