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

import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;
import com.google.common.collect.ImmutableList;
import com.google.common.util.concurrent.UncheckedExecutionException;
import com.google.inject.Inject;
import io.airlift.slice.Slice;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.function.BoundSignature;
import io.trino.spi.function.FunctionDependencies;
import io.trino.spi.function.FunctionId;
import io.trino.spi.function.FunctionMetadata;
import io.trino.spi.function.FunctionProvider;
import io.trino.spi.function.InvocationConvention;
import io.trino.spi.function.ScalarFunctionAdapter;
import io.trino.spi.function.ScalarFunctionImplementation;
import io.trino.spi.function.Signature;
import io.trino.spi.type.TypeDescriptor;
import jakarta.annotation.PreDestroy;
import org.eclipse.jgit.api.Git;
import org.eclipse.jgit.lib.ObjectId;
import org.eclipse.jgit.lib.Ref;
import org.eclipse.jgit.lib.Repository;
import pl.net.was.trino.git.GitRevisionResolver.AncestryLookupResult;
import pl.net.was.trino.git.GitRevisionResolver.CommitGraphIndex;
import pl.net.was.trino.git.GitRevisionResolver.QueryGraphCache;

import java.io.IOException;
import java.lang.invoke.MethodHandle;
import java.time.Duration;
import java.util.BitSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.spi.StandardErrorCode.INVALID_FUNCTION_ARGUMENT;
import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.NEVER_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.FAIL_ON_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.NULLABLE_RETURN;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static java.lang.invoke.MethodHandles.lookup;
import static java.lang.invoke.MethodType.methodType;
import static java.util.Collections.nCopies;
import static java.util.Objects.requireNonNull;
import static pl.net.was.trino.git.GitErrorCode.GIT_READ_ERROR;

public class GitFunctionProvider
        implements FunctionProvider
{
    public static final String SCHEMA_NAME = "system";

    private static final TypeDescriptor TEXT = VARCHAR.getTypeDescriptor();
    private static final TypeDescriptor BOOL = BOOLEAN.getTypeDescriptor();
    private static final long MAX_QUERY_REPO_CACHE_BYTES = 8L * 1024 * 1024;
    private static final long MAX_WORKER_SNAPSHOT_CACHE_BYTES = 8L * 1024 * 1024;
    private static final long MAX_SHARED_DATA_CACHE_BYTES = 24L * 1024 * 1024;
    // compact CSR commit graph uses ~28 bytes/commit (~5.6 MiB at 200,000 commits) and BitSet indexes ~25 KiB each
    private static final int MAX_INDEXED_COMMITS = 200_000;
    private static final int OBJECT_ID_ENTRY_BYTES = 64;
    private static final int REF_ENTRY_BYTES = 160;
    private static final int MAX_ENDPOINT_TRACKER_ENTRIES = 128;
    private static final long ENDPOINT_TRACKER_ENTRY_BYTES = 96L;
    private static final long MAX_TRACKERS_BYTES = 2L * MAX_ENDPOINT_TRACKER_ENTRIES * ENDPOINT_TRACKER_ENTRY_BYTES;

    public static final List<FunctionMetadata> FUNCTIONS = ImmutableList.<FunctionMetadata>builder()
            .add(FunctionMetadata.scalarBuilder("is_ancestor")
                    .functionId(new FunctionId("is_ancestor"))
                    .description("Returns true if ancestor_ref is an ancestor of (or equal to) descendant_ref in the repository schema")
                    .signature(Signature.builder()
                            .returnType(BOOL)
                            .argumentType(TEXT)
                            .argumentType(TEXT)
                            .argumentType(TEXT)
                            .build())
                    .build())
            .add(FunctionMetadata.scalarBuilder("merge_base")
                    .functionId(new FunctionId("merge_base"))
                    .description("Returns the best common ancestor commit ID of ref1 and ref2, or NULL if none exists")
                    .nullable()
                    .signature(Signature.builder()
                            .returnType(TEXT)
                            .argumentType(TEXT)
                            .argumentType(TEXT)
                            .argumentType(TEXT)
                            .build())
                    .build())
            .add(FunctionMetadata.scalarBuilder("resolve_ref")
                    .functionId(new FunctionId("resolve_ref"))
                    .description("Resolves a Git revision expression (ref, SHA, ~N/^N, ^{type}, or rev:path) to its 40-character object ID, or NULL if unresolved")
                    .nullable()
                    .signature(Signature.builder()
                            .returnType(TEXT)
                            .argumentType(TEXT)
                            .argumentType(TEXT)
                            .build())
                    .build())
            .add(FunctionMetadata.scalarBuilder("describe")
                    .alias("git_describe")
                    .functionId(new FunctionId("describe"))
                    .description("Describes a ref from the nearest reachable annotated tag by commit count, or NULL if no annotated tag is reachable")
                    .nullable()
                    .signature(Signature.builder()
                            .returnType(TEXT)
                            .argumentType(TEXT)
                            .argumentType(TEXT)
                            .build())
                    .build())
            .add(FunctionMetadata.scalarBuilder("verify_signature")
                    .functionId(new FunctionId("verify_signature"))
                    .description("Verifies the cryptographic signature of a commit or annotated tag and returns status: good, bad, expired, unsigned, unconfigured, unsupported_format, or unsupported_object")
                    .nullable()
                    .signature(Signature.builder()
                            .returnType(TEXT)
                            .argumentType(TEXT)
                            .argumentType(TEXT)
                            .build())
                    .build())
            .build();

    private static final MethodHandle IS_ANCESTOR;
    private static final MethodHandle MERGE_BASE;
    private static final MethodHandle RESOLVE_REF;
    private static final MethodHandle DESCRIBE;
    private static final MethodHandle VERIFY_SIGNATURE;

    static {
        try {
            IS_ANCESTOR = lookup().findVirtual(
                    GitFunctionProvider.class,
                    "isAncestor",
                    methodType(boolean.class, ConnectorSession.class, Slice.class, Slice.class, Slice.class));
            MERGE_BASE = lookup().findVirtual(
                    GitFunctionProvider.class,
                    "mergeBase",
                    methodType(Slice.class, ConnectorSession.class, Slice.class, Slice.class, Slice.class));
            RESOLVE_REF = lookup().findVirtual(
                    GitFunctionProvider.class,
                    "resolveRef",
                    methodType(Slice.class, ConnectorSession.class, Slice.class, Slice.class));
            DESCRIBE = lookup().findVirtual(
                    GitFunctionProvider.class,
                    "describe",
                    methodType(Slice.class, ConnectorSession.class, Slice.class, Slice.class));
            VERIFY_SIGNATURE = lookup().findVirtual(
                    GitFunctionProvider.class,
                    "verifySignature",
                    methodType(Slice.class, ConnectorSession.class, Slice.class, Slice.class));
        }
        catch (ReflectiveOperationException e) {
            throw new AssertionError(e);
        }
    }

    private final GitRepositoryManager repositoryManager;
    private final PinnedSnapshots pinnedSnapshots;
    private final RepositoryRegistry registry;
    private final GitSigningService signingService;
    // active snapshots registered by open GitPageSource splits on workers so worker-side scalar functions
    // read the exact coordinator-pinned Snapshot alongside table scans without mid-query eviction
    private final ConcurrentMap<QueryRepoKey, ActiveSplitSnapshot> activeSplitSnapshots = new ConcurrentHashMap<>();
    // retains recently-closed split snapshots on workers so downstream operators evaluating buffered pages
    // after pageSource.close() continue reading the same coordinator-pinned Snapshot and RepositorySpec
    private final Cache<QueryRepoKey, WorkerSplitState> workerSnapshots = CacheBuilder.newBuilder()
            .maximumWeight(MAX_WORKER_SNAPSHOT_CACHE_BYTES)
            .weigher((QueryRepoKey key, WorkerSplitState state) -> clampWeight(key.estimatedBytes() + state.snapshot().getRetainedSizeInBytes()))
            .expireAfterAccess(Duration.ofMinutes(30))
            .build();
    private final Cache<QueryRepoKey, QueryRepoContext> queryRepos = CacheBuilder.newBuilder()
            .maximumWeight(MAX_QUERY_REPO_CACHE_BYTES)
            .weigher((QueryRepoKey key, QueryRepoContext context) -> clampWeight(key.estimatedBytes() + context.estimatedBytes()))
            .expireAfterAccess(Duration.ofMinutes(5))
            .removalListener(notification -> {
                QueryRepoContext removed = (QueryRepoContext) notification.getValue();
                if (removed != null) {
                    removed.retire();
                }
            })
            .build();
    // single node-wide weight-bounded cache accounting for scalar results, commit graphs, tag sets, and BitSet ancestry indexes
    private final Cache<SharedCacheKey, Object> sharedCache = CacheBuilder.newBuilder()
            .maximumWeight(MAX_SHARED_DATA_CACHE_BYTES)
            .weigher((SharedCacheKey key, Object value) -> clampWeight(key.estimatedBytes() + estimateValueBytes(value)))
            .expireAfterAccess(Duration.ofMinutes(5))
            .build();

    @Inject
    public GitFunctionProvider(
            GitRepositoryManager repositoryManager,
            PinnedSnapshots pinnedSnapshots,
            RepositoryRegistry registry,
            GitSigningService signingService)
    {
        this.repositoryManager = requireNonNull(repositoryManager, "repositoryManager is null");
        this.pinnedSnapshots = requireNonNull(pinnedSnapshots, "pinnedSnapshots is null");
        this.registry = requireNonNull(registry, "registry is null");
        this.signingService = requireNonNull(signingService, "signingService is null");
    }

    GitFunctionProvider(
            GitRepositoryManager repositoryManager,
            PinnedSnapshots pinnedSnapshots,
            RepositoryRegistry registry)
    {
        this(repositoryManager, pinnedSnapshots, registry, GitSigningService.disabled());
    }

    void registerSplitSnapshot(String queryId, String schema, RepositorySpec spec, Snapshot snapshot)
    {
        if (snapshot.refs().isEmpty()) {
            return;
        }
        QueryRepoKey key = new QueryRepoKey(queryId, schema);
        WorkerSplitState state = new WorkerSplitState(spec, snapshot);
        activeSplitSnapshots.compute(key, (_, existing) -> {
            if (existing == null) {
                return new ActiveSplitSnapshot(state, 1);
            }
            return new ActiveSplitSnapshot(existing.state(), existing.refCount() + 1);
        });
        workerSnapshots.put(key, state);
    }

    void unregisterSplitSnapshot(String queryId, String schema)
    {
        QueryRepoKey key = new QueryRepoKey(queryId, schema);
        activeSplitSnapshots.computeIfPresent(key, (_, existing) ->
                existing.refCount() <= 1 ? null : new ActiveSplitSnapshot(existing.state(), existing.refCount() - 1));
    }

    void cleanupQuery(String queryId)
    {
        queryRepos.asMap().keySet().removeIf(key -> key.queryId().equals(queryId));
        queryRepos.cleanUp();
        workerSnapshots.asMap().keySet().removeIf(key -> key.queryId().equals(queryId));
        activeSplitSnapshots.keySet().removeIf(key -> key.queryId().equals(queryId));
        sharedCache.asMap().keySet().removeIf(key -> key.queryId().equals(queryId));
    }

    @PreDestroy
    public void close()
    {
        queryRepos.invalidateAll();
        queryRepos.cleanUp();
        workerSnapshots.invalidateAll();
        activeSplitSnapshots.clear();
        sharedCache.invalidateAll();
    }

    @Override
    public ScalarFunctionImplementation getScalarFunctionImplementation(
            FunctionId functionId,
            BoundSignature boundSignature,
            FunctionDependencies functionDependencies,
            InvocationConvention invocationConvention)
    {
        String name = functionId.toString();
        boolean nullableReturn;
        MethodHandle handle = switch (name) {
            case "is_ancestor" -> {
                nullableReturn = false;
                yield IS_ANCESTOR;
            }
            case "merge_base" -> {
                nullableReturn = true;
                yield MERGE_BASE;
            }
            case "resolve_ref" -> {
                nullableReturn = true;
                yield RESOLVE_REF;
            }
            case "describe" -> {
                nullableReturn = true;
                yield DESCRIBE;
            }
            case "verify_signature" -> {
                nullableReturn = true;
                yield VERIFY_SIGNATURE;
            }
            default -> throw new IllegalArgumentException("Unknown function ID: " + functionId);
        };

        handle = handle.bindTo(this);
        InvocationConvention actualConvention = new InvocationConvention(
                nCopies(boundSignature.getArity(), NEVER_NULL),
                nullableReturn ? NULLABLE_RETURN : FAIL_ON_NULL,
                true,
                false);

        handle = ScalarFunctionAdapter.adapt(
                handle,
                boundSignature.getReturnType(),
                boundSignature.getArgumentTypes(),
                actualConvention,
                invocationConvention);

        return ScalarFunctionImplementation.builder()
                .methodHandle(handle)
                .build();
    }

    public boolean isAncestor(ConnectorSession session, Slice schemaSlice, Slice ancestorSlice, Slice descendantSlice)
    {
        String schema = requireSchema(session, schemaSlice);
        String ancestorRef = ancestorSlice.toStringUtf8();
        String descendantRef = descendantSlice.toStringUtf8();
        try (ContextLease lease = acquireQueryContext(session, schema)) {
            QueryRepoContext context = lease.context();
            return (Boolean) getOrComputeShared(
                    new ResultCacheKey(session.getQueryId(), schema, "is_ancestor", ancestorRef, descendantRef),
                    () -> {
                        try {
                            return GitRevisionResolver.isAncestor(
                                    context.repo().getRepository(),
                                    context.refs(),
                                    ancestorRef,
                                    descendantRef,
                                    Optional.of(context.graphCache()));
                        }
                        catch (IOException e) {
                            throw new TrinoException(GIT_READ_ERROR, "Failed to check ancestry in schema " + schema, e);
                        }
                    });
        }
    }

    public Slice mergeBase(ConnectorSession session, Slice schemaSlice, Slice ref1Slice, Slice ref2Slice)
    {
        String schema = requireSchema(session, schemaSlice);
        String ref1 = ref1Slice.toStringUtf8();
        String ref2 = ref2Slice.toStringUtf8();
        try (ContextLease lease = acquireQueryContext(session, schema)) {
            QueryRepoContext context = lease.context();
            Optional<?> result = (Optional<?>) getOrComputeShared(
                    new ResultCacheKey(session.getQueryId(), schema, "merge_base", ref1, ref2),
                    () -> {
                        try {
                            return GitRevisionResolver.mergeBase(
                                    context.repo().getRepository(),
                                    context.refs(),
                                    ref1,
                                    ref2,
                                    Optional.of(context.graphCache()));
                        }
                        catch (IOException e) {
                            throw new TrinoException(GIT_READ_ERROR, "Failed to compute merge base in schema " + schema, e);
                        }
                    });
            return result.map(value -> utf8Slice((String) value)).orElse(null);
        }
    }

    public Slice resolveRef(ConnectorSession session, Slice schemaSlice, Slice revSlice)
    {
        String schema = requireSchema(session, schemaSlice);
        String revExpr = revSlice.toStringUtf8();
        try (ContextLease lease = acquireQueryContext(session, schema)) {
            QueryRepoContext context = lease.context();
            Optional<?> result = (Optional<?>) getOrComputeShared(
                    new ResultCacheKey(session.getQueryId(), schema, "resolve_ref", revExpr, ""),
                    () -> {
                        try {
                            return GitRevisionResolver.resolveRevisionExpression(
                                    context.repo().getRepository(),
                                    context.refs(),
                                    revExpr,
                                    Optional.of(context.graphCache()));
                        }
                        catch (IOException e) {
                            throw new TrinoException(GIT_READ_ERROR, "Failed to resolve revision '%s' in schema %s".formatted(revExpr, schema), e);
                        }
                    });
            return result.map(value -> utf8Slice((String) value)).orElse(null);
        }
    }

    public Slice describe(ConnectorSession session, Slice schemaSlice, Slice refSlice)
    {
        String schema = requireSchema(session, schemaSlice);
        String refSpec = refSlice.toStringUtf8();
        try (ContextLease lease = acquireQueryContext(session, schema)) {
            QueryRepoContext context = lease.context();
            Optional<?> result = (Optional<?>) getOrComputeShared(
                    new ResultCacheKey(session.getQueryId(), schema, "describe", refSpec, ""),
                    () -> {
                        try {
                            return GitRevisionResolver.describe(
                                    context.repo().getRepository(),
                                    context.refs(),
                                    refSpec,
                                    Optional.of(context.graphCache()));
                        }
                        catch (IOException e) {
                            throw new TrinoException(GIT_READ_ERROR, "Failed to describe '%s' in schema %s".formatted(refSpec, schema), e);
                        }
                    });
            return result.map(value -> utf8Slice((String) value)).orElse(null);
        }
    }

    public Slice verifySignature(ConnectorSession session, Slice schemaSlice, Slice refSlice)
    {
        String schema = requireSchema(session, schemaSlice);
        String refExpr = refSlice.toStringUtf8();
        try (ContextLease lease = acquireQueryContext(session, schema)) {
            QueryRepoContext context = lease.context();
            Optional<?> result = (Optional<?>) getOrComputeShared(
                    new ResultCacheKey(session.getQueryId(), schema, "verify_signature", refExpr, ""),
                    () -> {
                        try {
                            Optional<String> resolved = GitRevisionResolver.resolveRevisionExpression(
                                    context.repo().getRepository(),
                                    context.refs(),
                                    refExpr,
                                    Optional.of(context.graphCache()));
                            if (resolved.isEmpty()) {
                                return Optional.empty();
                            }
                            GitSigningService.VerificationSummary summary = signingService.verifyObject(
                                    context.repo().getRepository(),
                                    ObjectId.fromString(resolved.orElseThrow()));
                            return Optional.of(summary.status());
                        }
                        catch (IOException e) {
                            throw new TrinoException(GIT_READ_ERROR, "Failed to verify signature for '%s' in schema %s".formatted(refExpr, schema), e);
                        }
                    });
            return result.map(value -> utf8Slice((String) value)).orElse(null);
        }
    }

    private String requireSchema(ConnectorSession session, Slice schemaSlice)
    {
        String schema = schemaSlice.toStringUtf8();
        QueryRepoKey key = new QueryRepoKey(session.getQueryId(), schema);
        if (registry.findSpec(schema).isEmpty()
                && !activeSplitSnapshots.containsKey(key)
                && workerSnapshots.getIfPresent(key) == null) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "Unknown repository schema: " + schema);
        }
        return schema;
    }

    private ContextLease acquireQueryContext(ConnectorSession session, String schema)
    {
        QueryRepoKey key = new QueryRepoKey(session.getQueryId(), schema);
        QueryRepoContext cached = queryRepos.getIfPresent(key);
        if (cached != null && cached.tryAcquire()) {
            return new ContextLease(cached);
        }

        QueryRepoContext created;
        try {
            created = loadQueryContext(key);
        }
        catch (IOException e) {
            throw new TrinoException(GIT_READ_ERROR, "Failed to read refs for schema " + schema, e);
        }
        // acquire before publishing so eviction due to cache weight limits can never close the lease mid-call
        if (!created.tryAcquire()) {
            created.retire();
            throw new TrinoException(GIT_READ_ERROR, "Failed to acquire query context for schema " + schema);
        }
        if (key.estimatedBytes() + created.estimatedBytes() > MAX_QUERY_REPO_CACHE_BYTES) {
            // oversized contexts bypass the cache cleanly instead of entering an eviction retry loop
            created.retire();
            return new ContextLease(created);
        }
        QueryRepoContext existing = queryRepos.asMap().putIfAbsent(key, created);
        if (existing != null) {
            if (existing.tryAcquire()) {
                created.release();
                created.retire();
                return new ContextLease(existing);
            }
            // created was not published in the cache; retire it so its lease closes when this call finishes
            created.retire();
        }
        return new ContextLease(created);
    }

    private QueryRepoContext loadQueryContext(QueryRepoKey key)
            throws IOException
    {
        String queryId = key.queryId();
        String schema = key.schema();
        ActiveSplitSnapshot activeSplit = activeSplitSnapshots.get(key);
        WorkerSplitState retainedWorkerState = workerSnapshots.getIfPresent(key);
        RepositorySpec spec;
        Snapshot snapshot;
        if (activeSplit != null) {
            spec = activeSplit.state().spec();
            snapshot = activeSplit.state().snapshot();
        }
        else if (retainedWorkerState != null) {
            spec = retainedWorkerState.spec();
            snapshot = retainedWorkerState.snapshot();
        }
        else {
            Optional<PinnedSnapshots.PinnedEntry> coordinatorPinned = pinnedSnapshots.findForQuery(queryId, schema);
            if (coordinatorPinned.isEmpty()) {
                throw new TrinoException(
                        NOT_SUPPORTED,
                        "Catalog scalar function requires a pinned transaction snapshot for schema '%s'; pass constant arguments or evaluate alongside a scan of the same repository schema without a remote exchange"
                                .formatted(schema));
            }
            spec = coordinatorPinned.orElseThrow().spec();
            snapshot = coordinatorPinned.orElseThrow().snapshot();
        }
        GitRepositoryManager.RepositoryLease repoLease = repositoryManager.openRepositoryLease(spec, snapshot, Optional.empty());
        try {
            List<Ref> refs = List.copyOf(snapshot.getRefs(repoLease.repository()));
            return new QueryRepoContext(queryId, schema, repoLease, refs, sharedCache);
        }
        catch (Throwable t) {
            repoLease.close();
            throw t;
        }
    }

    private Object getOrComputeShared(SharedCacheKey key, Supplier<Object> loader)
    {
        try {
            return sharedCache.get(key, loader::get);
        }
        catch (ExecutionException | UncheckedExecutionException e) {
            throw propagateCause(e);
        }
    }

    private static RuntimeException propagateCause(Throwable wrapper)
    {
        Throwable cause = wrapper.getCause();
        if (cause instanceof RuntimeException runtimeException) {
            return runtimeException;
        }
        if (cause instanceof Error error) {
            throw error;
        }
        return new RuntimeException(cause);
    }

    private static int clampWeight(long bytes)
    {
        return (int) Math.min(Integer.MAX_VALUE, Math.max(1L, bytes));
    }

    private static long estimateValueBytes(Object value)
    {
        if (value instanceof Optional<?> optional) {
            if (optional.isEmpty()) {
                return 32L;
            }
            Object inner = optional.orElseThrow();
            if (inner instanceof String text) {
                return 64L + text.length() * 2L;
            }
            if (inner instanceof CommitGraphIndex graph) {
                return graph.estimatedBytes();
            }
            if (inner instanceof Set<?> set) {
                return 64L + (long) set.size() * OBJECT_ID_ENTRY_BYTES;
            }
        }
        if (value instanceof BitSet bitSet) {
            return 64L + bitSet.size() / 8L;
        }
        if (value instanceof Set<?> set) {
            return 64L + (long) set.size() * OBJECT_ID_ENTRY_BYTES;
        }
        return 64L;
    }

    private record QueryRepoKey(String queryId, String schema)
    {
        long estimatedBytes()
        {
            return 64L + (queryId.length() + schema.length()) * 2L;
        }
    }

    private record WorkerSplitState(RepositorySpec spec, Snapshot snapshot) {}

    private record ActiveSplitSnapshot(WorkerSplitState state, int refCount) {}

    private sealed interface SharedCacheKey
            permits AncestorBitSetKey,
                    CommitGraphKey,
                    DescendantBitSetKey,
                    ReachableTagsKey,
                    ResultCacheKey
    {
        String queryId();

        long estimatedBytes();
    }

    private record ResultCacheKey(String queryId, String schema, String function, String arg1, String arg2)
            implements SharedCacheKey
    {
        @Override
        public long estimatedBytes()
        {
            return 128L + (queryId.length() + schema.length() + function.length() + arg1.length() + arg2.length()) * 2L;
        }
    }

    private record CommitGraphKey(String queryId, String schema)
            implements SharedCacheKey
    {
        @Override
        public long estimatedBytes()
        {
            return 64L + (queryId.length() + schema.length()) * 2L;
        }
    }

    private record ReachableTagsKey(String queryId, String schema)
            implements SharedCacheKey
    {
        @Override
        public long estimatedBytes()
        {
            return 64L + (queryId.length() + schema.length()) * 2L;
        }
    }

    private record AncestorBitSetKey(String queryId, String schema, int descendantIdx)
            implements SharedCacheKey
    {
        @Override
        public long estimatedBytes()
        {
            return 72L + (queryId.length() + schema.length()) * 2L;
        }
    }

    private record DescendantBitSetKey(String queryId, String schema, int ancestorIdx)
            implements SharedCacheKey
    {
        @Override
        public long estimatedBytes()
        {
            return 72L + (queryId.length() + schema.length()) * 2L;
        }
    }

    private static final class ContextLease
            implements AutoCloseable
    {
        private final QueryRepoContext context;

        private ContextLease(QueryRepoContext context)
        {
            this.context = context;
        }

        private QueryRepoContext context()
        {
            return context;
        }

        @Override
        public void close()
        {
            context.release();
        }
    }

    private static final class QueryRepoContext
    {
        private final GitRepositoryManager.RepositoryLease repoLease;
        private final List<Ref> refs;
        private final long estimatedBytes;
        private final QueryGraphCache graphCache;
        private final AtomicInteger activeCalls = new AtomicInteger(0);
        private final AtomicBoolean retired = new AtomicBoolean(false);
        private final AtomicBoolean closed = new AtomicBoolean(false);

        private QueryRepoContext(
                String queryId,
                String schema,
                GitRepositoryManager.RepositoryLease repoLease,
                List<Ref> refs,
                Cache<SharedCacheKey, Object> sharedCache)
        {
            this.repoLease = repoLease;
            this.refs = refs;
            // account for copied refs and the maximum retained size of both bounded endpoint-hit trackers
            this.estimatedBytes = 256L + (long) refs.size() * REF_ENTRY_BYTES + MAX_TRACKERS_BYTES;
            this.graphCache = new BoundedQueryGraphCache(queryId, schema, repoLease.git(), refs, sharedCache);
        }

        private Git repo()
        {
            return repoLease.git();
        }

        private List<Ref> refs()
        {
            return refs;
        }

        private long estimatedBytes()
        {
            return estimatedBytes;
        }

        private QueryGraphCache graphCache()
        {
            return graphCache;
        }

        private boolean tryAcquire()
        {
            while (true) {
                if (retired.get()) {
                    return false;
                }
                int current = activeCalls.get();
                if (activeCalls.compareAndSet(current, current + 1)) {
                    if (retired.get()) {
                        release();
                        return false;
                    }
                    return true;
                }
            }
        }

        private void release()
        {
            if (activeCalls.decrementAndGet() == 0 && retired.get()) {
                closeLease();
            }
        }

        private void retire()
        {
            if (retired.compareAndSet(false, true) && activeCalls.get() == 0) {
                closeLease();
            }
        }

        private void closeLease()
        {
            if (closed.compareAndSet(false, true)) {
                repoLease.close();
            }
        }
    }

    private static final class BoundedQueryGraphCache
            implements QueryGraphCache
    {
        private final String queryId;
        private final String schema;
        private final Git repo;
        private final List<Ref> refs;
        private final Cache<SharedCacheKey, Object> sharedCache;
        private final ConcurrentMap<ObjectId, AtomicInteger> ancestorHits = new ConcurrentHashMap<>();
        private final ConcurrentMap<ObjectId, AtomicInteger> descendantHits = new ConcurrentHashMap<>();

        private BoundedQueryGraphCache(String queryId, String schema, Git repo, List<Ref> refs, Cache<SharedCacheKey, Object> sharedCache)
        {
            this.queryId = queryId;
            this.schema = schema;
            this.repo = repo;
            this.refs = refs;
            this.sharedCache = sharedCache;
        }

        @Override
        @SuppressWarnings("unchecked")
        public Optional<CommitGraphIndex> commitGraph()
        {
            CommitGraphKey key = new CommitGraphKey(queryId, schema);
            try {
                return (Optional<CommitGraphIndex>) sharedCache.get(key, () -> {
                    Repository repository = repo.getRepository();
                    Set<ObjectId> shallowCommits = repository.getObjectDatabase().getShallowCommits();
                    return CommitGraphIndex.buildBounded(repository, refs, shallowCommits, MAX_INDEXED_COMMITS);
                });
            }
            catch (ExecutionException | UncheckedExecutionException e) {
                throw propagateCause(e);
            }
        }

        @Override
        @SuppressWarnings("unchecked")
        public Optional<Set<ObjectId>> reachableTagObjects()
        {
            ReachableTagsKey key = new ReachableTagsKey(queryId, schema);
            try {
                return Optional.of((Set<ObjectId>) sharedCache.get(key, () ->
                        GitRevisionResolver.collectReachableTagObjects(repo.getRepository(), refs)));
            }
            catch (ExecutionException | UncheckedExecutionException e) {
                throw propagateCause(e);
            }
        }

        @Override
        public AncestryLookupResult lookupAncestry(
                Repository repository,
                List<Ref> refs,
                ObjectId ancestorId,
                ObjectId descendantId,
                Set<ObjectId> shallowCommits)
        {
            Optional<CommitGraphIndex> graphOptional = commitGraph();
            if (graphOptional.isEmpty()) {
                return AncestryLookupResult.UNCACHED;
            }
            CommitGraphIndex graph = graphOptional.orElseThrow();
            int ancestorIdx = graph.indexOf(ancestorId);
            int descendantIdx = graph.indexOf(descendantId);
            if (ancestorIdx < 0 || descendantIdx < 0) {
                return AncestryLookupResult.UNCACHED;
            }

            // Check any already-cached BitSet index first
            AncestorBitSetKey ancestorKey = new AncestorBitSetKey(queryId, schema, descendantIdx);
            Object cachedAncestors = sharedCache.getIfPresent(ancestorKey);
            if (cachedAncestors instanceof BitSet ancestors) {
                return evaluateIndex(ancestors.get(ancestorIdx), graph.reachesShallow(descendantIdx));
            }

            DescendantBitSetKey descendantKey = new DescendantBitSetKey(queryId, schema, ancestorIdx);
            Object cachedDescendants = sharedCache.getIfPresent(descendantKey);
            if (cachedDescendants instanceof BitSet descendants) {
                return evaluateIndex(descendants.get(descendantIdx), graph.reachesShallow(descendantIdx));
            }

            // Build compact O(V/8) BitSet index once an endpoint repeats across rows
            if (incrementBounded(descendantHits, descendantId) >= 2) {
                BitSet ancestors;
                try {
                    ancestors = (BitSet) sharedCache.get(ancestorKey, () -> graph.buildAncestorBitSet(descendantIdx));
                }
                catch (ExecutionException | UncheckedExecutionException e) {
                    throw propagateCause(e);
                }
                return evaluateIndex(ancestors.get(ancestorIdx), graph.reachesShallow(descendantIdx));
            }

            if (incrementBounded(ancestorHits, ancestorId) >= 2) {
                BitSet descendants;
                try {
                    descendants = (BitSet) sharedCache.get(descendantKey, () -> graph.buildDescendantBitSet(ancestorIdx));
                }
                catch (ExecutionException | UncheckedExecutionException e) {
                    throw propagateCause(e);
                }
                return evaluateIndex(descendants.get(descendantIdx), graph.reachesShallow(descendantIdx));
            }

            // Single-use lookup still runs in-memory on the CSR graph with zero JGit object opens
            return evaluateIndex(graph.isAncestorDirect(ancestorIdx, descendantIdx), graph.reachesShallow(descendantIdx));
        }

        private static AncestryLookupResult evaluateIndex(boolean isAncestor, boolean descendantReachesShallow)
        {
            if (isAncestor) {
                return AncestryLookupResult.TRUE;
            }
            return descendantReachesShallow ? AncestryLookupResult.INDETERMINATE_SHALLOW : AncestryLookupResult.FALSE;
        }

        private static int incrementBounded(ConcurrentMap<ObjectId, AtomicInteger> tracker, ObjectId id)
        {
            AtomicInteger existing = tracker.get(id);
            if (existing != null) {
                return existing.incrementAndGet();
            }
            synchronized (tracker) {
                existing = tracker.get(id);
                if (existing != null) {
                    return existing.incrementAndGet();
                }
                if (tracker.size() >= MAX_ENDPOINT_TRACKER_ENTRIES) {
                    return 1;
                }
                tracker.put(id, new AtomicInteger(1));
                return 1;
            }
        }
    }
}
