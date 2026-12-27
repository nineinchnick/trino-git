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
import com.fasterxml.jackson.annotation.JsonProperty;

import java.util.Objects;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.OptionalLong;

import static java.util.Locale.ENGLISH;
import static java.util.Objects.requireNonNull;

public final class GitTableFunctionSpec
{
    public enum Kind
    {
        LOG,
        DIFF,
        BLAME,
        TREE,
        GREP;

        public String syntheticTableName()
        {
            return "$ptf_" + name().toLowerCase(ENGLISH);
        }
    }

    private final Kind kind;
    private final Optional<String> fromRef;
    private final Optional<String> toRef;
    private final boolean firstParent;
    private final boolean threeDot;
    private final boolean detectRenames;
    private final boolean includePatch;
    private final boolean followRenames;
    private final boolean ignoreWhitespace;
    private final boolean recursive;
    private final boolean ignoreCase;
    private final Optional<String> path;
    private final Optional<String> pattern;
    private final Optional<String> pathGlob;
    private final OptionalLong maxCount;
    private final OptionalInt maxMatchesPerFile;

    @JsonCreator
    GitTableFunctionSpec(
            @JsonProperty("kind") Kind kind,
            @JsonProperty("fromRef") Optional<String> fromRef,
            @JsonProperty("toRef") Optional<String> toRef,
            @JsonProperty("firstParent") boolean firstParent,
            @JsonProperty("threeDot") boolean threeDot,
            @JsonProperty("detectRenames") boolean detectRenames,
            @JsonProperty("includePatch") boolean includePatch,
            @JsonProperty("followRenames") boolean followRenames,
            @JsonProperty("ignoreWhitespace") boolean ignoreWhitespace,
            @JsonProperty("recursive") boolean recursive,
            @JsonProperty("ignoreCase") boolean ignoreCase,
            @JsonProperty("path") Optional<String> path,
            @JsonProperty("pattern") Optional<String> pattern,
            @JsonProperty("pathGlob") Optional<String> pathGlob,
            @JsonProperty("maxCount") OptionalLong maxCount,
            @JsonProperty("maxMatchesPerFile") OptionalInt maxMatchesPerFile)
    {
        this.kind = requireNonNull(kind, "kind is null");
        this.fromRef = fromRef == null ? Optional.empty() : fromRef;
        this.toRef = toRef == null ? Optional.empty() : toRef;
        this.firstParent = firstParent;
        this.threeDot = threeDot;
        this.detectRenames = detectRenames;
        this.includePatch = includePatch;
        this.followRenames = followRenames;
        this.ignoreWhitespace = ignoreWhitespace;
        this.recursive = recursive;
        this.ignoreCase = ignoreCase;
        this.path = path == null ? Optional.empty() : path;
        this.pattern = pattern == null ? Optional.empty() : pattern;
        this.pathGlob = pathGlob == null ? Optional.empty() : pathGlob;
        this.maxCount = maxCount == null ? OptionalLong.empty() : maxCount;
        this.maxMatchesPerFile = maxMatchesPerFile == null ? OptionalInt.empty() : maxMatchesPerFile;
    }

    public static Builder builder(Kind kind)
    {
        return new Builder(kind);
    }

    @JsonProperty
    public Kind kind()
    {
        return kind;
    }

    @JsonProperty
    public Optional<String> fromRef()
    {
        return fromRef;
    }

    @JsonProperty
    public Optional<String> toRef()
    {
        return toRef;
    }

    @JsonProperty
    public boolean firstParent()
    {
        return firstParent;
    }

    @JsonProperty
    public boolean threeDot()
    {
        return threeDot;
    }

    @JsonProperty
    public boolean detectRenames()
    {
        return detectRenames;
    }

    @JsonProperty
    public boolean includePatch()
    {
        return includePatch;
    }

    @JsonProperty
    public boolean followRenames()
    {
        return followRenames;
    }

    @JsonProperty
    public boolean ignoreWhitespace()
    {
        return ignoreWhitespace;
    }

    @JsonProperty
    public boolean recursive()
    {
        return recursive;
    }

    @JsonProperty
    public boolean ignoreCase()
    {
        return ignoreCase;
    }

    @JsonProperty
    public Optional<String> path()
    {
        return path;
    }

    @JsonProperty
    public Optional<String> pattern()
    {
        return pattern;
    }

    @JsonProperty
    public Optional<String> pathGlob()
    {
        return pathGlob;
    }

    @JsonProperty
    public OptionalLong maxCount()
    {
        return maxCount;
    }

    @JsonProperty
    public OptionalInt maxMatchesPerFile()
    {
        return maxMatchesPerFile;
    }

    @Override
    public boolean equals(Object o)
    {
        if (this == o) {
            return true;
        }
        if (!(o instanceof GitTableFunctionSpec other)) {
            return false;
        }
        return kind == other.kind
                && firstParent == other.firstParent
                && threeDot == other.threeDot
                && detectRenames == other.detectRenames
                && includePatch == other.includePatch
                && followRenames == other.followRenames
                && ignoreWhitespace == other.ignoreWhitespace
                && recursive == other.recursive
                && ignoreCase == other.ignoreCase
                && fromRef.equals(other.fromRef)
                && toRef.equals(other.toRef)
                && path.equals(other.path)
                && pattern.equals(other.pattern)
                && pathGlob.equals(other.pathGlob)
                && maxCount.equals(other.maxCount)
                && maxMatchesPerFile.equals(other.maxMatchesPerFile);
    }

    @Override
    public int hashCode()
    {
        return Objects.hash(
                kind,
                fromRef,
                toRef,
                firstParent,
                threeDot,
                detectRenames,
                includePatch,
                followRenames,
                ignoreWhitespace,
                recursive,
                ignoreCase,
                path,
                pattern,
                pathGlob,
                maxCount,
                maxMatchesPerFile);
    }

    @Override
    public String toString()
    {
        return "GitTableFunctionSpec[kind=%s, fromRef=%s, toRef=%s, path=%s]"
                .formatted(kind, fromRef, toRef, path);
    }

    public static final class Builder
    {
        private final Kind kind;
        private Optional<String> fromRef = Optional.empty();
        private Optional<String> toRef = Optional.empty();
        private boolean firstParent;
        private boolean threeDot;
        private boolean detectRenames = true;
        private boolean includePatch = true;
        private boolean followRenames = true;
        private boolean ignoreWhitespace;
        private boolean recursive = true;
        private boolean ignoreCase;
        private Optional<String> path = Optional.empty();
        private Optional<String> pattern = Optional.empty();
        private Optional<String> pathGlob = Optional.empty();
        private OptionalLong maxCount = OptionalLong.empty();
        private OptionalInt maxMatchesPerFile = OptionalInt.empty();

        private Builder(Kind kind)
        {
            this.kind = requireNonNull(kind, "kind is null");
        }

        public Builder setFromRef(Optional<String> fromRef)
        {
            this.fromRef = requireNonNull(fromRef, "fromRef is null");
            return this;
        }

        public Builder setToRef(Optional<String> toRef)
        {
            this.toRef = requireNonNull(toRef, "toRef is null");
            return this;
        }

        public Builder setFirstParent(boolean firstParent)
        {
            this.firstParent = firstParent;
            return this;
        }

        public Builder setThreeDot(boolean threeDot)
        {
            this.threeDot = threeDot;
            return this;
        }

        public Builder setDetectRenames(boolean detectRenames)
        {
            this.detectRenames = detectRenames;
            return this;
        }

        public Builder setIncludePatch(boolean includePatch)
        {
            this.includePatch = includePatch;
            return this;
        }

        public Builder setFollowRenames(boolean followRenames)
        {
            this.followRenames = followRenames;
            return this;
        }

        public Builder setIgnoreWhitespace(boolean ignoreWhitespace)
        {
            this.ignoreWhitespace = ignoreWhitespace;
            return this;
        }

        public Builder setRecursive(boolean recursive)
        {
            this.recursive = recursive;
            return this;
        }

        public Builder setIgnoreCase(boolean ignoreCase)
        {
            this.ignoreCase = ignoreCase;
            return this;
        }

        public Builder setPath(Optional<String> path)
        {
            this.path = requireNonNull(path, "path is null");
            return this;
        }

        public Builder setPattern(Optional<String> pattern)
        {
            this.pattern = requireNonNull(pattern, "pattern is null");
            return this;
        }

        public Builder setPathGlob(Optional<String> pathGlob)
        {
            this.pathGlob = requireNonNull(pathGlob, "pathGlob is null");
            return this;
        }

        public Builder setMaxCount(OptionalLong maxCount)
        {
            this.maxCount = requireNonNull(maxCount, "maxCount is null");
            return this;
        }

        public Builder setMaxMatchesPerFile(OptionalInt maxMatchesPerFile)
        {
            this.maxMatchesPerFile = requireNonNull(maxMatchesPerFile, "maxMatchesPerFile is null");
            return this;
        }

        public GitTableFunctionSpec build()
        {
            return new GitTableFunctionSpec(
                    kind,
                    fromRef,
                    toRef,
                    firstParent,
                    threeDot,
                    detectRenames,
                    includePatch,
                    followRenames,
                    ignoreWhitespace,
                    recursive,
                    ignoreCase,
                    path,
                    pattern,
                    pathGlob,
                    maxCount,
                    maxMatchesPerFile);
        }
    }
}
