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
import io.trino.spi.TrinoException;

import java.util.HashSet;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.function.Supplier;

import static io.trino.spi.StandardErrorCode.TRANSACTION_ALREADY_ABORTED;
import static java.util.Objects.requireNonNull;

/**
 * Pins the refs of every repository read in a transaction to the commits they pointed to when it was first read,
 * on the coordinator, so all scans in a query read the same commits, even if workers fetch in the meantime.
 */
public class PinnedSnapshots
{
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
        TransactionSnapshots transactionSnapshots = snapshots.get(transaction);
        if (transactionSnapshots == null) {
            throw new TrinoException(TRANSACTION_ALREADY_ABORTED, "Transaction is not active: " + transaction);
        }
        String repositoryKey = repositoryManager.getRepositoryKey(schemaName);
        return transactionSnapshots.getOrCompute(repositoryKey, () -> pin(schemaName));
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

    public Optional<Snapshot> findForQuery(String queryId, String schemaName)
    {
        GitTransactionHandle transaction = queryTransactions.get(queryId);
        if (transaction == null) {
            return Optional.empty();
        }
        TransactionSnapshots transactionSnapshots = snapshots.get(transaction);
        if (transactionSnapshots == null || transactionSnapshots.isReleased()) {
            return Optional.empty();
        }
        String repositoryKey = repositoryManager.getRepositoryKey(schemaName);
        return Optional.of(transactionSnapshots.getOrCompute(repositoryKey, () -> pin(schemaName)));
    }

    public void release(GitTransactionHandle transaction)
    {
        TransactionSnapshots removed = snapshots.remove(transaction);
        if (removed != null) {
            removed.release(transaction, queryTransactions, scalarFunctionQueries);
        }
    }

    private Snapshot pin(String schemaName)
    {
        long refreshGeneration = refreshGenerations.get(schemaName);
        return repositoryManager.pinSnapshot(schemaName, refreshGeneration);
    }

    private static final class TransactionSnapshots
    {
        private final ConcurrentMap<String, CompletableFuture<Snapshot>> byRepository = new ConcurrentHashMap<>();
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

        Snapshot getOrCompute(String repositoryKey, Supplier<Snapshot> loader)
        {
            if (released) {
                throw new TrinoException(TRANSACTION_ALREADY_ABORTED, "Transaction has already ended");
            }
            CompletableFuture<Snapshot> existing = byRepository.get(repositoryKey);
            if (existing != null) {
                return join(existing);
            }
            CompletableFuture<Snapshot> created = new CompletableFuture<>();
            existing = byRepository.putIfAbsent(repositoryKey, created);
            if (existing != null) {
                return join(existing);
            }
            try {
                // perform blocking repository I/O outside map bucket locks while deduplicating concurrent callers
                Snapshot computed = loader.get();
                created.complete(computed);
                if (released) {
                    byRepository.remove(repositoryKey, created);
                }
                return computed;
            }
            catch (Throwable t) {
                byRepository.remove(repositoryKey, created);
                created.completeExceptionally(t);
                throw t;
            }
        }

        private static Snapshot join(CompletableFuture<Snapshot> future)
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
