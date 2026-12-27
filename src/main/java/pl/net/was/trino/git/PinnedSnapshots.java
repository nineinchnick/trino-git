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

import com.google.common.util.concurrent.Striped;
import com.google.inject.Inject;
import io.trino.spi.TrinoException;

import java.io.IOException;
import java.util.HashSet;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.function.Supplier;

import static io.trino.spi.StandardErrorCode.TRANSACTION_ALREADY_ABORTED;
import static java.util.Objects.requireNonNull;
import static pl.net.was.trino.git.GitErrorCode.GIT_CONFLICT;

/**
 * Pins the refs of every repository read in a transaction to the commits they pointed to when it was first read,
 * on the coordinator, so all scans in a query read the same commits, even if workers fetch in the meantime.
 */
public class PinnedSnapshots
{
    // coordinates snapshot registration and GC exclusivity per physical repository without holding locks over network I/O
    private static final Striped<ReadWriteLock> GC_BARRIER_LOCKS = Striped.readWriteLock(64);

    private final GitRepositoryManager repositoryManager;
    private final RefreshGenerations refreshGenerations;
    private final ConcurrentMap<GitTransactionHandle, TransactionSnapshots> snapshots = new ConcurrentHashMap<>();
    private final ConcurrentMap<String, GitTransactionHandle> queryTransactions = new ConcurrentHashMap<>();
    private final Set<String> scalarFunctionQueries = ConcurrentHashMap.newKeySet();

    @Inject
    public PinnedSnapshots(GitRepositoryManager repositoryManager, RefreshGenerations refreshGenerations)
    {
        this.repositoryManager = requireNonNull(repositoryManager, "repositoryManager is null");
        this.refreshGenerations = requireNonNull(refreshGenerations, "refreshGenerations is null");
    }

    public void begin(GitTransactionHandle transaction)
    {
        snapshots.put(transaction, new TransactionSnapshots());
    }

    public Snapshot get(GitTransactionHandle transaction, String schemaName)
    {
        return get(transaction, repositoryManager.getRepositorySpec(schemaName));
    }

    public Snapshot get(GitTransactionHandle transaction, RepositorySpec spec)
    {
        requireNonNull(spec, "spec is null");
        TransactionSnapshots transactionSnapshots = snapshots.get(transaction);
        if (transactionSnapshots == null) {
            throw new TrinoException(TRANSACTION_ALREADY_ABORTED, "Transaction is not active: " + transaction);
        }
        String physicalId = repositoryManager.resolvePhysicalRepositoryId(spec);
        return transactionSnapshots.getOrCompute(spec.repositoryKey(), physicalId, () -> pin(spec, physicalId)).snapshot();
    }

    public boolean hasActiveSnapshots(String repositoryKey, String physicalRepositoryId)
    {
        requireNonNull(repositoryKey, "repositoryKey is null");
        requireNonNull(physicalRepositoryId, "physicalRepositoryId is null");
        for (TransactionSnapshots tx : snapshots.values()) {
            if (!tx.isReleased() && tx.containsRepositoryOrPhysicalId(repositoryKey, physicalRepositoryId)) {
                return true;
            }
        }
        return false;
    }

    @FunctionalInterface
    interface GcAction<T>
    {
        T execute()
                throws IOException;
    }

    <T> T runExclusiveForGc(String schemaName, String repositoryKey, String physicalRepositoryId, GcAction<T> action)
            throws IOException
    {
        requireNonNull(schemaName, "schemaName is null");
        requireNonNull(repositoryKey, "repositoryKey is null");
        requireNonNull(physicalRepositoryId, "physicalRepositoryId is null");
        requireNonNull(action, "action is null");
        Lock gcLock = GC_BARRIER_LOCKS.get(physicalRepositoryId).writeLock();
        gcLock.lock();
        try {
            if (hasActiveSnapshots(repositoryKey, physicalRepositoryId)) {
                throw new TrinoException(
                        GIT_CONFLICT,
                        "Cannot run gc while repository '%s' has active pinned transaction snapshots; retry after active queries complete"
                                .formatted(schemaName));
            }
            return action.execute();
        }
        finally {
            gcLock.unlock();
        }
    }

    public void bindQuery(String queryId, GitTransactionHandle transaction)
    {
        TransactionSnapshots transactionSnapshots = snapshots.get(transaction);
        if (transactionSnapshots == null) {
            return;
        }
        transactionSnapshots.bindQuery(queryId, transaction, queryTransactions);
    }

    public void unbindQuery(String queryId, GitTransactionHandle transaction)
    {
        scalarFunctionQueries.remove(queryId);
        TransactionSnapshots transactionSnapshots = snapshots.get(transaction);
        if (transactionSnapshots != null) {
            transactionSnapshots.unbindQuery(queryId, transaction, queryTransactions);
        }
        else {
            queryTransactions.remove(queryId, transaction);
        }
    }

    public void markUsesScalarFunctions(String queryId)
    {
        scalarFunctionQueries.add(queryId);
    }

    public boolean usesScalarFunctions(String queryId)
    {
        return scalarFunctionQueries.contains(queryId);
    }

    public Optional<PinnedEntry> findForQuery(String queryId, String schemaName)
    {
        GitTransactionHandle transaction = queryTransactions.get(queryId);
        if (transaction == null) {
            return Optional.empty();
        }
        TransactionSnapshots transactionSnapshots = snapshots.get(transaction);
        if (transactionSnapshots == null || transactionSnapshots.isReleased()) {
            return Optional.empty();
        }
        RepositorySpec spec = repositoryManager.getRepositorySpec(schemaName);
        String physicalId = repositoryManager.resolvePhysicalRepositoryId(spec);
        return Optional.of(transactionSnapshots.getOrCompute(spec.repositoryKey(), physicalId, () -> pin(spec, physicalId)));
    }

    public void release(GitTransactionHandle transaction)
    {
        TransactionSnapshots removed = snapshots.remove(transaction);
        if (removed != null) {
            removed.release(transaction, queryTransactions, scalarFunctionQueries);
        }
    }

    private PinnedEntry pin(RepositorySpec spec, String physicalId)
    {
        long refreshGeneration = refreshGenerations.getByKey(spec.repositoryKey());
        Snapshot snapshot = repositoryManager.pinSnapshot(spec, refreshGeneration);
        return new PinnedEntry(spec, physicalId, snapshot);
    }

    public record PinnedEntry(RepositorySpec spec, String physicalRepositoryId, Snapshot snapshot) {}

    private record ActivePin(String physicalRepositoryId, CompletableFuture<PinnedEntry> future) {}

    private static final class TransactionSnapshots
    {
        private final ConcurrentMap<String, ActivePin> byRepository = new ConcurrentHashMap<>();
        private final Set<String> queryIds = new HashSet<>();
        private volatile boolean released;

        synchronized void bindQuery(String queryId, GitTransactionHandle transaction, ConcurrentMap<String, GitTransactionHandle> registry)
        {
            if (released) {
                return;
            }
            queryIds.add(queryId);
            registry.put(queryId, transaction);
        }

        synchronized void unbindQuery(String queryId, GitTransactionHandle transaction, ConcurrentMap<String, GitTransactionHandle> registry)
        {
            queryIds.remove(queryId);
            registry.remove(queryId, transaction);
        }

        synchronized void release(
                GitTransactionHandle transaction,
                ConcurrentMap<String, GitTransactionHandle> registry,
                Set<String> scalarFunctionQueries)
        {
            released = true;
            for (String queryId : queryIds) {
                registry.remove(queryId, transaction);
                scalarFunctionQueries.remove(queryId);
            }
            queryIds.clear();
            byRepository.clear();
        }

        boolean isReleased()
        {
            return released;
        }

        boolean containsRepositoryOrPhysicalId(String repositoryKey, String physicalRepositoryId)
        {
            if (byRepository.containsKey(repositoryKey)) {
                return true;
            }
            for (ActivePin pin : byRepository.values()) {
                if (physicalRepositoryId.equals(pin.physicalRepositoryId())) {
                    return true;
                }
            }
            return false;
        }

        PinnedEntry getOrCompute(String repositoryKey, String physicalRepositoryId, Supplier<PinnedEntry> loader)
        {
            if (released) {
                throw new TrinoException(TRANSACTION_ALREADY_ABORTED, "Transaction has already ended");
            }
            ActivePin existing = byRepository.get(repositoryKey);
            if (existing != null) {
                return join(existing.future());
            }
            CompletableFuture<PinnedEntry> created = new CompletableFuture<>();
            ActivePin activePin = new ActivePin(physicalRepositoryId, created);
            Lock pinLock = GC_BARRIER_LOCKS.get(physicalRepositoryId).readLock();
            pinLock.lock();
            try {
                if (released) {
                    throw new TrinoException(TRANSACTION_ALREADY_ABORTED, "Transaction has already ended");
                }
                existing = byRepository.putIfAbsent(repositoryKey, activePin);
            }
            finally {
                pinLock.unlock();
            }
            if (existing != null) {
                return join(existing.future());
            }
            try {
                // perform blocking repository I/O outside map bucket and GC barrier locks while deduplicating concurrent callers
                PinnedEntry computed = loader.get();
                created.complete(computed);
                if (released) {
                    byRepository.remove(repositoryKey, activePin);
                }
                return computed;
            }
            catch (Throwable t) {
                byRepository.remove(repositoryKey, activePin);
                created.completeExceptionally(t);
                throw t;
            }
        }

        private static PinnedEntry join(CompletableFuture<PinnedEntry> future)
        {
            try {
                return future.join();
            }
            catch (CompletionException e) {
                if (e.getCause() instanceof RuntimeException runtimeException) {
                    throw runtimeException;
                }
                if (e.getCause() instanceof Error error) {
                    throw error;
                }
                throw e;
            }
        }
    }
}
