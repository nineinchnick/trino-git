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

import java.time.Instant;
import java.util.Optional;
import java.util.OptionalLong;

import static java.util.Objects.requireNonNull;

public final class RepositoryStatus
{
    private final String schemaName;
    private final String url;
    private final RepositoryMode mode;
    private final boolean writable;
    private final Optional<String> headRef;
    private final Optional<String> headCommitId;
    private final OptionalLong branchCount;
    private final OptionalLong tagCount;
    private final OptionalLong refCount;
    private final Optional<Instant> lastFetchTime;
    private final long refreshGeneration;
    private final OptionalLong cacheSizeBytes;
    private final String status;
    private final Optional<String> lastError;

    private RepositoryStatus(Builder builder)
    {
        this.schemaName = requireNonNull(builder.schemaName, "schemaName is null");
        this.url = requireNonNull(builder.url, "url is null");
        this.mode = requireNonNull(builder.mode, "mode is null");
        this.writable = builder.writable;
        this.headRef = requireNonNull(builder.headRef, "headRef is null");
        this.headCommitId = requireNonNull(builder.headCommitId, "headCommitId is null");
        this.branchCount = requireNonNull(builder.branchCount, "branchCount is null");
        this.tagCount = requireNonNull(builder.tagCount, "tagCount is null");
        this.refCount = requireNonNull(builder.refCount, "refCount is null");
        this.lastFetchTime = requireNonNull(builder.lastFetchTime, "lastFetchTime is null");
        this.refreshGeneration = builder.refreshGeneration;
        this.cacheSizeBytes = requireNonNull(builder.cacheSizeBytes, "cacheSizeBytes is null");
        this.status = requireNonNull(builder.status, "status is null");
        this.lastError = requireNonNull(builder.lastError, "lastError is null");
    }

    public static Builder builder(String schemaName, String url, RepositoryMode mode)
    {
        return new Builder(schemaName, url, mode);
    }

    public String schemaName()
    {
        return schemaName;
    }

    public String url()
    {
        return url;
    }

    public RepositoryMode mode()
    {
        return mode;
    }

    public boolean writable()
    {
        return writable;
    }

    public Optional<String> headRef()
    {
        return headRef;
    }

    public Optional<String> headCommitId()
    {
        return headCommitId;
    }

    public OptionalLong branchCount()
    {
        return branchCount;
    }

    public OptionalLong tagCount()
    {
        return tagCount;
    }

    public OptionalLong refCount()
    {
        return refCount;
    }

    public Optional<Instant> lastFetchTime()
    {
        return lastFetchTime;
    }

    public long refreshGeneration()
    {
        return refreshGeneration;
    }

    public OptionalLong cacheSizeBytes()
    {
        return cacheSizeBytes;
    }

    public String status()
    {
        return status;
    }

    public Optional<String> lastError()
    {
        return lastError;
    }

    public static final class Builder
    {
        private final String schemaName;
        private final String url;
        private final RepositoryMode mode;
        private boolean writable;
        private Optional<String> headRef = Optional.empty();
        private Optional<String> headCommitId = Optional.empty();
        private OptionalLong branchCount = OptionalLong.empty();
        private OptionalLong tagCount = OptionalLong.empty();
        private OptionalLong refCount = OptionalLong.empty();
        private Optional<Instant> lastFetchTime = Optional.empty();
        private long refreshGeneration;
        private OptionalLong cacheSizeBytes = OptionalLong.empty();
        private String status = "not_loaded";
        private Optional<String> lastError = Optional.empty();

        private Builder(String schemaName, String url, RepositoryMode mode)
        {
            this.schemaName = requireNonNull(schemaName, "schemaName is null");
            this.url = requireNonNull(url, "url is null");
            this.mode = requireNonNull(mode, "mode is null");
        }

        public Builder setWritable(boolean writable)
        {
            this.writable = writable;
            return this;
        }

        public Builder setHeadRef(Optional<String> headRef)
        {
            this.headRef = requireNonNull(headRef, "headRef is null");
            return this;
        }

        public Builder setHeadCommitId(Optional<String> headCommitId)
        {
            this.headCommitId = requireNonNull(headCommitId, "headCommitId is null");
            return this;
        }

        public Builder setBranchCount(OptionalLong branchCount)
        {
            this.branchCount = requireNonNull(branchCount, "branchCount is null");
            return this;
        }

        public Builder setTagCount(OptionalLong tagCount)
        {
            this.tagCount = requireNonNull(tagCount, "tagCount is null");
            return this;
        }

        public Builder setRefCount(OptionalLong refCount)
        {
            this.refCount = requireNonNull(refCount, "refCount is null");
            return this;
        }

        public Builder setLastFetchTime(Optional<Instant> lastFetchTime)
        {
            this.lastFetchTime = requireNonNull(lastFetchTime, "lastFetchTime is null");
            return this;
        }

        public Builder setRefreshGeneration(long refreshGeneration)
        {
            this.refreshGeneration = refreshGeneration;
            return this;
        }

        public Builder setCacheSizeBytes(OptionalLong cacheSizeBytes)
        {
            this.cacheSizeBytes = requireNonNull(cacheSizeBytes, "cacheSizeBytes is null");
            return this;
        }

        public Builder setStatus(String status)
        {
            this.status = requireNonNull(status, "status is null");
            return this;
        }

        public Builder setLastError(Optional<String> lastError)
        {
            this.lastError = requireNonNull(lastError, "lastError is null");
            return this;
        }

        public RepositoryStatus build()
        {
            return new RepositoryStatus(this);
        }
    }
}
