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
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;
import com.google.common.collect.ImmutableMap;
import com.google.common.hash.Hashing;
import com.google.common.io.InsecureRecursiveDeleteException;
import com.google.common.util.concurrent.Striped;
import com.google.inject.Inject;
import io.airlift.json.JsonMapperProvider;
import io.airlift.log.Logger;
import io.trino.spi.TrinoException;
import jakarta.annotation.PreDestroy;
import org.eclipse.jgit.api.FetchCommand;
import org.eclipse.jgit.api.Git;
import org.eclipse.jgit.api.TransportConfigCallback;
import org.eclipse.jgit.api.errors.GitAPIException;
import org.eclipse.jgit.errors.ConfigInvalidException;
import org.eclipse.jgit.errors.NoRemoteRepositoryException;
import org.eclipse.jgit.errors.PackProtocolException;
import org.eclipse.jgit.errors.TransportException;
import org.eclipse.jgit.lib.Config;
import org.eclipse.jgit.lib.ObjectId;
import org.eclipse.jgit.lib.PersonIdent;
import org.eclipse.jgit.lib.Ref;
import org.eclipse.jgit.lib.RefUpdate;
import org.eclipse.jgit.lib.Repository;
import org.eclipse.jgit.lib.StoredConfig;
import org.eclipse.jgit.storage.file.FileBasedConfig;
import org.eclipse.jgit.storage.file.FileRepositoryBuilder;
import org.eclipse.jgit.storage.file.WindowCacheConfig;
import org.eclipse.jgit.transport.CredentialItem;
import org.eclipse.jgit.transport.CredentialsProvider;
import org.eclipse.jgit.transport.FetchResult;
import org.eclipse.jgit.transport.FilterSpec;
import org.eclipse.jgit.transport.PackTransport;
import org.eclipse.jgit.transport.RefSpec;
import org.eclipse.jgit.transport.RemoteConfig;
import org.eclipse.jgit.transport.SshTransport;
import org.eclipse.jgit.transport.TagOpt;
import org.eclipse.jgit.transport.TrackingRefUpdate;
import org.eclipse.jgit.transport.Transport;
import org.eclipse.jgit.transport.TransportHttp;
import org.eclipse.jgit.transport.URIish;
import org.eclipse.jgit.transport.UsernamePasswordCredentialsProvider;
import org.eclipse.jgit.transport.sshd.SshdSessionFactory;
import org.eclipse.jgit.util.FS;
import org.eclipse.jgit.util.SystemReader;

import javax.net.ssl.SSLException;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.ConnectException;
import java.net.SocketTimeoutException;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.UnknownHostException;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.attribute.BasicFileAttributes;
import java.nio.file.attribute.PosixFilePermission;
import java.nio.file.attribute.PosixFilePermissions;
import java.nio.file.attribute.UserPrincipal;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Throwables.getCausalChain;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.io.MoreFiles.deleteRecursively;
import static com.google.common.io.RecursiveDeleteOption.ALLOW_INSECURE;
import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static java.lang.Math.toIntExact;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.nio.file.LinkOption.NOFOLLOW_LINKS;
import static java.nio.file.StandardCopyOption.ATOMIC_MOVE;
import static java.nio.file.StandardCopyOption.REPLACE_EXISTING;
import static java.nio.file.StandardOpenOption.CREATE;
import static java.nio.file.StandardOpenOption.READ;
import static java.nio.file.StandardOpenOption.WRITE;
import static java.util.Locale.ENGLISH;
import static java.util.Objects.requireNonNull;
import static java.util.UUID.randomUUID;
import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.eclipse.jgit.lib.ConfigConstants.CONFIG_FETCH_SECTION;
import static org.eclipse.jgit.lib.ConfigConstants.CONFIG_KEY_AUTOGC;
import static org.eclipse.jgit.lib.Constants.HEAD;
import static pl.net.was.trino.git.GitConfig.sanitizeUrl;
import static pl.net.was.trino.git.GitErrorCode.GIT_AUTHENTICATION_ERROR;
import static pl.net.was.trino.git.GitErrorCode.GIT_CLONE_ERROR;
import static pl.net.was.trino.git.GitErrorCode.GIT_CONFLICT;
import static pl.net.was.trino.git.GitErrorCode.GIT_FETCH_ERROR;
import static pl.net.was.trino.git.GitErrorCode.GIT_OPEN_ERROR;
import static pl.net.was.trino.git.GitErrorCode.GIT_PUSH_ERROR;
import static pl.net.was.trino.git.GitErrorCode.GIT_READ_ERROR;
import static pl.net.was.trino.git.GitErrorCode.GIT_REPOSITORY_NOT_FOUND;

public class GitRepositoryManager
{
    private static final Logger log = Logger.get(GitRepositoryManager.class);
    private static final JsonMapper PENDING_JSON_MAPPER = new JsonMapperProvider().get();
    private static final String PENDING_STATE_FILE = ".trino-pending.json";
    private static final String STAGING_SUFFIX = ".staging";
    private static final Set<PosixFilePermission> OWNER_ONLY = PosixFilePermissions.fromString("rwx------");
    private static final Set<PosixFilePermission> LOCK_FILE_PERMISSIONS = PosixFilePermissions.fromString("rw-------");
    private static final Set<RefUpdate.Result> SUCCESSFUL_REF_UPDATES = EnumSet.of(
            RefUpdate.Result.NEW,
            RefUpdate.Result.FAST_FORWARD,
            RefUpdate.Result.FORCED,
            RefUpdate.Result.NO_CHANGE);
    private static final Pattern URL_PATTERN = Pattern.compile("[a-zA-Z][a-zA-Z0-9+.-]*://\\S+");
    private static final Pattern HTTP_REDIRECT_PATTERN = Pattern.compile("\\b(301|302|307|308)\\s+[A-Z]");
    private static final Pattern HTTP_STATUS_PATTERN = Pattern.compile("\\b([45]\\d{2})\\s+[A-Z]");
    private static final int MAX_ERROR_MESSAGE_LENGTH = 256;
    private static final int MAX_OPEN_REPOSITORIES = 512;
    private static final int MAX_TRANSPORT_FACTORIES = 512;
    private static final Duration CACHE_IDLE_TTL = Duration.ofMinutes(30);
    private static final Striped<Lock> LOCKS = Striped.lock(64);
    // separate lock pool for opening/evicting local_direct handles so write locks on LOCKS never deadlock with cache-fill locks
    private static final Striped<Lock> LOCAL_OPEN_LOCKS = Striped.lock(64);
    // leaf lock pool serializing managed-directory lease acquisition and physical deletion per canonical path
    private static final Striped<Lock> MANAGED_PATH_LOCKS = Striped.lock(64);
    // JVM-wide lease tracker per managed directory path independently of openRepositories cache residency
    private static final ConcurrentMap<Path, ManagedPathLeaseState> ACTIVE_MANAGED_PATHS = new ConcurrentHashMap<>();
    private static final Object WINDOW_CACHE_LOCK = new Object();
    private static volatile WindowCacheSettings installedWindowCache;
    private static final String REMOTE = "origin";
    private static final String MISSING_REMOTE_HEAD_ERROR = "Remote does not have HEAD available for fetch";
    // messages of TransportException from JGitText, which is not a public API
    private static final List<String> AUTHENTICATION_ERRORS = List.of(
            "not authorized",
            "authentication not supported",
            "Authentication is required but no CredentialsProvider has been registered",
            "Auth fail",
            "USERAUTH fail",
            "No more authentication methods available",
            "401 Unauthorized",
            "403 Forbidden");

    private final RepositoryRegistry registry;
    private final GitTracing tracing;
    private final Cache<TransportFactoryKey, UsernamePasswordCredentialsProvider> credentialsProviders = CacheBuilder.newBuilder()
            .maximumSize(MAX_TRANSPORT_FACTORIES)
            .expireAfterAccess(CACHE_IDLE_TTL)
            .removalListener(notification -> {
                UsernamePasswordCredentialsProvider provider = (UsernamePasswordCredentialsProvider) notification.getValue();
                if (provider != null) {
                    provider.clear();
                }
            })
            .build();
    private final Cache<TransportFactoryKey, GitHttpConnectionFactory> httpConnectionFactories = CacheBuilder.newBuilder()
            .maximumSize(MAX_TRANSPORT_FACTORIES)
            .expireAfterAccess(CACHE_IDLE_TTL)
            .build();
    private final Cache<TransportFactoryKey, SshdSessionFactory> sshSessionFactories = CacheBuilder.newBuilder()
            .maximumSize(MAX_TRANSPORT_FACTORIES)
            .expireAfterAccess(CACHE_IDLE_TTL)
            .removalListener(notification -> {
                SshdSessionFactory factory = (SshdSessionFactory) notification.getValue();
                if (factory != null) {
                    factory.close();
                }
            })
            .build();
    private final Path cacheDirectory;
    private final boolean sharedManagedStorage;
    private final int timeoutSeconds;
    private final Cache<String, OpenRepository> openRepositories = CacheBuilder.newBuilder()
            .maximumSize(MAX_OPEN_REPOSITORIES)
            .expireAfterAccess(CACHE_IDLE_TTL)
            .removalListener(notification -> {
                if (notification.wasEvicted()) {
                    OpenRepository evicted = (OpenRepository) notification.getValue();
                    if (evicted != null) {
                        evicted.handle().retire();
                    }
                }
            })
            .build();
    private final Cache<String, RepositoryRuntimeState> runtimeStates = CacheBuilder.newBuilder()
            .maximumSize(MAX_OPEN_REPOSITORIES * 2L)
            .expireAfterAccess(CACHE_IDLE_TTL)
            .build();
    private final Cache<String, LocalRevisionState> localRevisions = CacheBuilder.newBuilder()
            .maximumSize(MAX_OPEN_REPOSITORIES * 2L)
            .build();
    private final ReadWriteLock lifecycleLock = new ReentrantReadWriteLock();
    private volatile boolean closed;

    @Inject
    public GitRepositoryManager(GitConfig config, RepositoryRegistry registry, GitTracing tracing)
    {
        isolateFromHostGitConfig();
        configureWindowCache(config);
        this.registry = requireNonNull(registry, "registry is null");
        this.tracing = requireNonNull(tracing, "tracing is null");
        this.cacheDirectory = config.getCacheDirectory().toPath().toAbsolutePath().normalize();
        this.sharedManagedStorage = config.isSharedManagedStorage();
        this.timeoutSeconds = toIntExact(config.getTimeout().roundTo(SECONDS));
    }

    GitRepositoryManager(GitConfig config)
    {
        this(config, new RepositoryRegistry(requireNonNull(config, "config is null")), GitTracing.noop());
    }

    @PreDestroy
    public void close()
    {
        lifecycleLock.writeLock().lock();
        try {
            if (closed) {
                return;
            }
            closed = true;
            List<OpenRepository> toRetire = List.copyOf(openRepositories.asMap().values());
            openRepositories.invalidateAll();
            toRetire.forEach(openRepository -> openRepository.handle().retire());
            runtimeStates.invalidateAll();
            localRevisions.invalidateAll();
            credentialsProviders.invalidateAll();
            credentialsProviders.cleanUp();
            httpConnectionFactories.invalidateAll();
            httpConnectionFactories.cleanUp();
            sshSessionFactories.invalidateAll();
            sshSessionFactories.cleanUp();
        }
        finally {
            lifecycleLock.writeLock().unlock();
        }
    }

    public static String repositoryKey(URI url)
    {
        return Hashing.sha256().hashString(url.toString(), UTF_8).toString();
    }

    public Set<String> getSchemaNames()
    {
        return registry.getSchemaNames();
    }

    public boolean isDynamicSchema(String schemaName)
    {
        return registry.isDynamicSchema(schemaName);
    }

    public String getRepositoryKey(String schemaName)
    {
        return getSpec(schemaName).repositoryKey();
    }

    public RepositorySpec getRepositorySpec(String schemaName)
    {
        return getSpec(schemaName);
    }

    public RepositorySpec requireCurrentRegistration(String schemaName, Optional<String> expectedRegistrationId)
    {
        RepositorySpec spec = getSpec(schemaName);
        if (expectedRegistrationId.isPresent() && !spec.registrationId().equals(expectedRegistrationId.orElseThrow())) {
            throw new TrinoException(
                    GIT_CONFLICT,
                    "Schema '%s' was dropped and recreated during the query; retry the operation".formatted(schemaName));
        }
        return spec;
    }

    public RepositorySpec registerWorkerSplitSpec(DynamicRepositorySpec splitSpec)
    {
        return registry.resolveWorkerSpec(splitSpec);
    }

    public String resolvePhysicalRepositoryId(RepositorySpec spec)
    {
        requireNonNull(spec, "spec is null");
        if (spec.mode() != RepositoryMode.LOCAL_DIRECT) {
            return "cache:" + spec.repositoryKey();
        }
        try {
            Path gitDir = resolveLocalDirectGitDir(spec);
            return "local:" + canonicalOrNormalized(gitDir);
        }
        catch (RuntimeException _) {
            try {
                return "local:" + canonicalOrNormalized(Path.of(spec.url()));
            }
            catch (RuntimeException _) {
                return "local:" + spec.repositoryKey();
            }
        }
    }

    /**
     * Coordinates dynamic schema drop under one strict lock order: manager lifecycle write lock,
     * per-repository JVM and file lock (when applicable), registry write lock, and registry file lock.
     * Holds the per-repository lock continuously across pending-write checks and registry persistence,
     * and defers physical managed-directory deletion until all local and shared-storage reader leases close.
     */
    public DropResult dropDynamicSchema(String schemaName, boolean cascade)
    {
        requireNonNull(schemaName, "schemaName is null");
        lifecycleLock.writeLock().lock();
        try {
            checkNotClosed();
            RepositoryRegistry.DropOutcome outcome = dropUnderStrictLockOrder(schemaName, cascade);
            RepositorySpec dropped = outcome.droppedSpec();
            invalidateTransportFactories(dropped.registrationId());
            if (!outcome.sharedKey()) {
                String key = dropped.repositoryKey();
                OpenRepository removed = openRepositories.asMap().remove(key);
                runtimeStates.invalidate(key);
                if (removed != null) {
                    if (dropped.managed()) {
                        localRevisions.invalidate(key);
                    }
                    else {
                        bumpLocalRevisionOnEviction(key);
                    }
                    removed.handle().retire();
                }
                else if (dropped.managed()) {
                    localRevisions.invalidate(key);
                }
            }
            outcome.managedDirectoryToDelete().ifPresent(this::scheduleManagedDirectoryDelete);
            return new DropResult(dropped, outcome.sharedKey());
        }
        finally {
            lifecycleLock.writeLock().unlock();
        }
    }

    private RepositoryRegistry.DropOutcome dropUnderStrictLockOrder(String schemaName, boolean cascade)
    {
        Optional<RepositorySpec> candidate = registry.findSpec(schemaName);
        while (true) {
            if (candidate.isEmpty() || candidate.orElseThrow().mode() == RepositoryMode.LOCAL_DIRECT) {
                RepositoryRegistry.DropOutcome outcome = registry.dropSchemaUnderManagerLock(
                        schemaName,
                        cascade,
                        Optional.of(""),
                        _ -> false);
                if (!outcome.relockRequired()) {
                    return outcome;
                }
                candidate = Optional.of(outcome.droppedSpec());
                continue;
            }
            RepositorySpec expectedSpec = candidate.orElseThrow();
            String expectedKey = expectedSpec.repositoryKey();
            Path localPath = cacheDirectory.resolve(expectedKey).toAbsolutePath().normalize();
            Lock repoLock = LOCKS.get(localPath);
            lockInterruptibly(repoLock);
            try {
                if (Files.isDirectory(cacheDirectory, NOFOLLOW_LINKS)) {
                    try (FileChannel channel = openLockFile(localPath.resolveSibling(localPath.getFileName() + ".lock"));
                            FileLock _ = channel.lock()) {
                        RepositoryRegistry.DropOutcome outcome = registry.dropSchemaUnderManagerLock(
                                schemaName,
                                cascade,
                                Optional.of(expectedKey),
                                _ -> hasPendingStagingState(localPath));
                        if (!outcome.relockRequired()) {
                            return outcome;
                        }
                        candidate = Optional.of(outcome.droppedSpec());
                    }
                    catch (IOException e) {
                        throw new TrinoException(
                                GIT_OPEN_ERROR,
                                "Failed to lock repository '%s' during DROP SCHEMA".formatted(schemaName),
                                e);
                    }
                }
                else {
                    RepositoryRegistry.DropOutcome outcome = registry.dropSchemaUnderManagerLock(
                            schemaName,
                            cascade,
                            Optional.of(expectedKey),
                            _ -> false);
                    if (!outcome.relockRequired()) {
                        return outcome;
                    }
                    candidate = Optional.of(outcome.droppedSpec());
                }
            }
            finally {
                repoLock.unlock();
            }
        }
    }

    private ManagedPathLease acquireManagedPathLease(RepositorySpec spec)
    {
        if (!spec.managed() || !"file".equalsIgnoreCase(spec.url().getScheme())) {
            return null;
        }
        Path managedDir = Path.of(spec.url()).toAbsolutePath().normalize();
        Lock pathLock = MANAGED_PATH_LOCKS.get(managedDir);
        pathLock.lock();
        try {
            if (!Files.isDirectory(managedDir, NOFOLLOW_LINKS)) {
                throw new TrinoException(GIT_OPEN_ERROR, "Managed repository directory does not exist for schema '%s'".formatted(spec.schemaName()));
            }
            while (true) {
                ManagedPathLeaseState state = ACTIVE_MANAGED_PATHS.computeIfAbsent(managedDir, ManagedPathLeaseState::new);
                try {
                    if (state.tryAcquire(sharedManagedStorage)) {
                        return new ManagedPathLease(managedDir, state, sharedManagedStorage);
                    }
                    ACTIVE_MANAGED_PATHS.remove(managedDir, state);
                }
                catch (Throwable t) {
                    if (state.retireIfInactive()) {
                        ACTIVE_MANAGED_PATHS.remove(managedDir, state);
                    }
                    throw t;
                }
            }
        }
        finally {
            pathLock.unlock();
        }
    }

    static boolean deleteManagedDirectoryWhenUnused(Path managedDir, boolean sharedManagedStorage)
    {
        Path normalized = managedDir.toAbsolutePath().normalize();
        Lock pathLock = MANAGED_PATH_LOCKS.get(normalized);
        pathLock.lock();
        try {
            ManagedPathLeaseState state = ACTIVE_MANAGED_PATHS.get(normalized);
            if (state != null) {
                if (!state.retireIfInactive()) {
                    return false;
                }
                ACTIVE_MANAGED_PATHS.remove(normalized, state);
            }
            return RepositoryRegistry.deleteManagedDirectoryIfUnlocked(normalized, sharedManagedStorage);
        }
        finally {
            pathLock.unlock();
        }
    }

    private void scheduleManagedDirectoryDelete(Path managedDir)
    {
        Path normalized = managedDir.toAbsolutePath().normalize();
        Runnable deleteAction = () -> registry.tryCompletePendingManagedDelete(normalized);
        boolean runImmediately = false;
        Lock pathLock = MANAGED_PATH_LOCKS.get(normalized);
        pathLock.lock();
        try {
            ManagedPathLeaseState state = ACTIVE_MANAGED_PATHS.get(normalized);
            if (state == null) {
                runImmediately = true;
            }
            else if (!state.deferDeleteIfActive(deleteAction)) {
                ACTIVE_MANAGED_PATHS.remove(normalized, state);
                runImmediately = true;
            }
        }
        finally {
            pathLock.unlock();
        }
        if (runImmediately) {
            deleteAction.run();
        }
    }

    private void releaseManagedPath(Path managedDir, ManagedPathLeaseState state, boolean sharedLockHeld)
    {
        Runnable deferredDelete = state.release(sharedLockHeld);
        if (deferredDelete != null) {
            ACTIVE_MANAGED_PATHS.remove(managedDir, state);
            deferredDelete.run();
        }
        else if (state.retireIfInactive()) {
            ACTIVE_MANAGED_PATHS.remove(managedDir, state);
        }
    }

    private void invalidateTransportFactories(String registrationId)
    {
        credentialsProviders.asMap().keySet().removeIf(key -> key.registrationId().equals(registrationId));
        credentialsProviders.cleanUp();
        httpConnectionFactories.asMap().keySet().removeIf(key -> key.registrationId().equals(registrationId));
        httpConnectionFactories.cleanUp();
        sshSessionFactories.asMap().keySet().removeIf(key -> key.registrationId().equals(registrationId));
        sshSessionFactories.cleanUp();
    }

    static RepositoryCapabilities inspectRepository(Repository repository, RepositorySpec spec)
    {
        Optional<String> effectiveFilter = spec.filter();
        if (effectiveFilter.isEmpty()) {
            Config config = repository.getConfig();
            String partialCloneRemote = config.getString("extensions", null, "partialClone");
            if (partialCloneRemote != null && !partialCloneRemote.isEmpty()) {
                String filter = config.getString("remote", partialCloneRemote, "partialclonefilter");
                effectiveFilter = Optional.of(filter != null && !filter.isEmpty() ? filter : "promisor");
            }
            else {
                for (String remoteName : config.getSubsections("remote")) {
                    String filter = config.getString("remote", remoteName, "partialclonefilter");
                    if (filter != null && !filter.isEmpty()) {
                        effectiveFilter = Optional.of(filter);
                        break;
                    }
                    if (config.getBoolean("remote", remoteName, "promisor", false)) {
                        effectiveFilter = Optional.of("promisor");
                        break;
                    }
                }
            }
        }
        boolean shallow = spec.cloneDepth().isPresent();
        if (!shallow) {
            try {
                shallow = !repository.getObjectDatabase().getShallowCommits().isEmpty();
            }
            catch (IOException _) {
                // ignore unreadable shallow probe; normal git operations will surface any IO errors
            }
        }
        return new RepositoryCapabilities(effectiveFilter, shallow);
    }

    public long getRepositoryRevision(String schemaName)
    {
        lifecycleLock.readLock().lock();
        try {
            if (closed) {
                return 0L;
            }
            RepositorySpec spec = getSpec(schemaName);
            String key = spec.repositoryKey();
            OpenRepository cached = openRepositories.getIfPresent(key);
            if (cached == null) {
                return 0L;
            }
            if (spec.mode() == RepositoryMode.LOCAL_DIRECT) {
                OptionalLong fingerprint;
                try (ManagedPathLease _ = acquireManagedPathLease(spec)) {
                    if (!cached.handle().tryAcquire()) {
                        return 0L;
                    }
                    try {
                        fingerprint = computeLocalRefsFingerprint(cached.repository());
                    }
                    finally {
                        cached.handle().release();
                    }
                }
                LocalRevisionState updated = localRevisions.asMap().compute(key, (_, previous) -> {
                    if (fingerprint.isEmpty()) {
                        long nextRev = previous == null ? 1L : previous.revision() + 1L;
                        return new LocalRevisionState(OptionalLong.empty(), nextRev);
                    }
                    if (previous != null && previous.fingerprint().equals(fingerprint)) {
                        return previous;
                    }
                    long nextRev = previous == null ? 1L : previous.revision() + 1L;
                    return new LocalRevisionState(fingerprint, nextRev);
                });
                return updated.revision();
            }
            return cached.fetchedNanos();
        }
        finally {
            lifecycleLock.readLock().unlock();
        }
    }

    public boolean isFreshForLatest(String schemaName, long refreshGeneration)
    {
        RepositorySpec spec = getSpec(schemaName);
        if (spec.mode() == RepositoryMode.LOCAL_DIRECT) {
            return false;
        }
        OpenRepository cached = openRepositories.getIfPresent(spec.repositoryKey());
        return cached != null && cached.isFresh(fetchIntervalNanos(spec), Snapshot.latest(refreshGeneration), Optional.empty());
    }

    public RepositoryStatus getRepositoryStatus(String schemaName, long refreshGeneration)
    {
        lifecycleLock.readLock().lock();
        try {
            RepositorySpec spec = getSpec(schemaName);
            String key = spec.repositoryKey();
            RepositoryRuntimeState state = Optional.ofNullable(runtimeStates.getIfPresent(key)).orElse(RepositoryRuntimeState.EMPTY);
            OpenRepository openRepository = openRepositories.getIfPresent(key);

            RepositoryStatus.Builder builder = RepositoryStatus.builder(schemaName, sanitizeUrl(spec.url()), spec.mode())
                    .setWritable(spec.writable())
                    .setLastFetchTime(state.lastFetchTime())
                    .setRefreshGeneration(refreshGeneration)
                    .setLastError(state.lastError());

            if (openRepository != null) {
                Optional<String> refError = null;
                boolean acquired = false;
                try (ManagedPathLease _ = acquireManagedPathLease(spec)) {
                    if (openRepository.handle().tryAcquire()) {
                        acquired = true;
                        try {
                            refError = populateLiveRefStats(builder, openRepository.repository());
                        }
                        finally {
                            openRepository.handle().release();
                        }
                    }
                }
                if (acquired) {
                    if (refError.isPresent()) {
                        builder.setLastError(refError);
                        builder.setStatus("error");
                    }
                    else {
                        builder.setStatus(state.lastError().isPresent() ? "error" : "ready");
                    }
                }
                else {
                    builder.setStatus(state.lastError().isPresent() ? "error" : "not_loaded");
                }
            }
            else {
                builder.setStatus(state.lastError().isPresent() ? "error" : "not_loaded");
            }

            if (spec.mode() != RepositoryMode.LOCAL_DIRECT) {
                Path clonePath = cacheDirectory.resolve(key);
                if (Files.isDirectory(clonePath, NOFOLLOW_LINKS)) {
                    builder.setCacheSizeBytes(calculateDirectorySize(clonePath));
                }
            }
            return builder.build();
        }
        finally {
            lifecycleLock.readLock().unlock();
        }
    }

    /**
     * Ensures the repository is up to date for the given refresh generation and captures its refs atomically under
     * the repository lock so a concurrent fetch cannot interleave with snapshot capture.
     */
    public Snapshot pinSnapshot(String schemaName, long refreshGeneration)
    {
        return pinSnapshot(getSpec(schemaName), refreshGeneration);
    }

    public Snapshot pinSnapshot(RepositorySpec spec, long refreshGeneration)
    {
        requireNonNull(spec, "spec is null");
        lifecycleLock.readLock().lock();
        try {
            checkNotClosed();
            if (spec.mode() == RepositoryMode.LOCAL_DIRECT) {
                try (RepositoryLease lease = openLocalDirectLease(spec)) {
                    return captureSnapshot(lease.repository(), refreshGeneration);
                }
            }
            Snapshot target = Snapshot.latest(refreshGeneration);
            Path localPath;
            try {
                localPath = resolveLocalPath(spec);
            }
            catch (TrinoException e) {
                throw sanitizeWriteException(spec.url(), e);
            }
            Lock lock = LOCKS.get(localPath);
            long lockStartNanos = System.nanoTime();
            lockInterruptibly(lock);
            try (FileChannel channel = openLockFile(localPath.resolveSibling(localPath.getFileName() + ".lock"));
                    FileLock _ = channel.lock()) {
                logLockWait(spec.url(), lockStartNanos);
                try (RepositoryLease lease = ensureOpenAndFreshLease(localPath, spec, target, Optional.empty())) {
                    return captureSnapshot(lease.repository(), refreshGeneration);
                }
            }
            catch (IOException e) {
                throw recordError(spec, new TrinoException(GIT_OPEN_ERROR, "Failed to lock the repository", e));
            }
            finally {
                lock.unlock();
            }
        }
        finally {
            lifecycleLock.readLock().unlock();
        }
    }

    <T> T executeWrite(String schemaName, boolean fetchBeforeWrite, WriteAction<T> action)
    {
        return executeWrite(schemaName, Optional.empty(), fetchBeforeWrite, action);
    }

    <T> T executeWrite(String schemaName, Optional<String> expectedRegistrationId, boolean fetchBeforeWrite, WriteAction<T> action)
    {
        lifecycleLock.readLock().lock();
        try {
            checkNotClosed();
            RepositorySpec spec = requireCurrentRegistration(schemaName, expectedRegistrationId);
            String key = spec.repositoryKey();
            if (spec.mode() == RepositoryMode.LOCAL_DIRECT) {
                String physicalLockKey = resolvePhysicalRepositoryId(spec);
                Lock lock = LOCKS.get(physicalLockKey);
                long lockStartNanos = System.nanoTime();
                lockInterruptibly(lock);
                try {
                    logLockWait(spec.url(), lockStartNanos);
                    RepositoryLease lease;
                    try {
                        lease = openLocalDirectLease(spec);
                    }
                    catch (TrinoException e) {
                        throw sanitizeWriteException(spec.url(), e);
                    }
                    try (RepositoryLease activeLease = lease) {
                        return action.execute(new WriteContext(this, activeLease.repository(), activeLease.repository(), spec));
                    }
                }
                catch (IOException e) {
                    log.warn(e, "Write operation failed for local repository %s", sanitizeUrl(spec.url()));
                    throw new TrinoException(GIT_OPEN_ERROR, "Write operation failed for repository '%s' (%s)".formatted(schemaName, e.getClass().getSimpleName()));
                }
                finally {
                    lock.unlock();
                }
            }

            Path localPath;
            try {
                localPath = resolveLocalPath(spec);
            }
            catch (TrinoException e) {
                throw sanitizeWriteException(spec.url(), e);
            }
            Lock lock = LOCKS.get(localPath);
            long lockStartNanos = System.nanoTime();
            lockInterruptibly(lock);
            try (FileChannel channel = openLockFile(localPath.resolveSibling(localPath.getFileName() + ".lock"));
                    FileLock _ = channel.lock()) {
                logLockWait(spec.url(), lockStartNanos);
                RepositoryLease publishedLease;
                try {
                    publishedLease = acquireWriteRepositoryLease(localPath, spec, key, fetchBeforeWrite);
                }
                catch (TrinoException e) {
                    throw sanitizeWriteException(spec.url(), e);
                }
                try (RepositoryLease activeLease = publishedLease;
                        Repository stagingRepository = openOrInitStagingRepository(localPath, spec)) {
                    return action.execute(new WriteContext(this, activeLease.repository(), stagingRepository, spec));
                }
            }
            catch (IOException e) {
                log.warn(e, "Write operation failed for repository %s", sanitizeUrl(spec.url()));
                throw new TrinoException(GIT_OPEN_ERROR, "Failed to execute write operation on repository '%s' (%s)".formatted(schemaName, e.getClass().getSimpleName()));
            }
            finally {
                lock.unlock();
            }
        }
        finally {
            lifecycleLock.readLock().unlock();
        }
    }

    private RepositoryLease acquireWriteRepositoryLease(Path localPath, RepositorySpec spec, String key, boolean fetchBeforeWrite)
            throws IOException
    {
        OpenRepository cached = openRepositories.getIfPresent(key);
        if (cached != null && cached.handle().tryAcquire()) {
            RepositoryLease lease = new RepositoryLease(cached.handle(), null);
            try {
                if (fetchBeforeWrite || cached.fetchedNanos() == 0L) {
                    fetchExisting(lease.git(), spec);
                    long now = System.nanoTime();
                    if (!cached.handle().isRetired()) {
                        openRepositories.asMap().replace(key, cached, cached.withFetch(now, cached.refreshGeneration()));
                    }
                    recordSuccess(spec, true);
                }
                return lease;
            }
            catch (Throwable t) {
                lease.close();
                throw t;
            }
        }
        OpenRepository opened = openOrClone(localPath, spec, Snapshot.latest(0L), Optional.empty());
        if (!opened.handle().tryAcquire()) {
            throw new TrinoException(GIT_OPEN_ERROR, "Failed to acquire lease for repository '%s'".formatted(spec.schemaName()));
        }
        openRepositories.put(key, opened);
        return new RepositoryLease(opened.handle(), null);
    }

    /**
     * Test-only convenience accessor that immediately releases its lease. Production callers MUST use
     * {@link #openRepositoryLease} so repositories stay open across active scans and maintenance.
     */
    Git getRepository(String schemaName, Snapshot snapshot)
    {
        return getRepository(schemaName, snapshot, Optional.empty());
    }

    Git getRepository(String schemaName, Snapshot snapshot, Optional<List<String>> requiredObjectIds)
    {
        RepositoryLease lease = openRepositoryLease(getSpec(schemaName), snapshot, requiredObjectIds);
        Git git = lease.git();
        lease.close();
        return git;
    }

    public RepositoryLease openRepositoryLease(String schemaName, Snapshot snapshot, Optional<List<String>> requiredObjectIds)
    {
        return openRepositoryLease(getSpec(schemaName), snapshot, requiredObjectIds);
    }

    public RepositoryLease openRepositoryLease(RepositorySpec spec, Snapshot snapshot, Optional<List<String>> requiredObjectIds)
    {
        requireNonNull(spec, "spec is null");
        requireNonNull(snapshot, "snapshot is null");
        requireNonNull(requiredObjectIds, "requiredObjectIds is null");
        lifecycleLock.readLock().lock();
        try {
            checkNotClosed();
            if (spec.mode() == RepositoryMode.LOCAL_DIRECT) {
                RepositoryLease lease = openLocalDirectLease(spec);
                try {
                    validateRequiredObjects(spec, lease.repository(), snapshot, requiredObjectIds);
                    recordSuccess(spec, false);
                    return lease;
                }
                catch (Throwable t) {
                    lease.close();
                    throw t;
                }
            }
            String key = spec.repositoryKey();
            OpenRepository cached = openRepositories.getIfPresent(key);
            if (cached != null && cached.handle().tryAcquire()) {
                RepositoryLease lease = new RepositoryLease(cached.handle(), null);
                try {
                    if (cached.isFresh(fetchIntervalNanos(spec), snapshot, requiredObjectIds)) {
                        return lease;
                    }
                }
                catch (Throwable t) {
                    lease.close();
                    throw t;
                }
                lease.close();
            }
            Path localPath = resolveLocalPath(spec);
            // the file lock is held by the whole JVM, so threads must also be synchronized
            Lock lock = LOCKS.get(localPath);
            long lockStartNanos = System.nanoTime();
            lockInterruptibly(lock);
            try (FileChannel channel = openLockFile(localPath.resolveSibling(localPath.getFileName() + ".lock"));
                    FileLock _ = channel.lock()) {
                logLockWait(spec.url(), lockStartNanos);
                return ensureOpenAndFreshLease(localPath, spec, snapshot, requiredObjectIds);
            }
            catch (IOException e) {
                throw recordError(spec, new TrinoException(GIT_OPEN_ERROR, "Failed to lock the repository", e));
            }
            finally {
                lock.unlock();
            }
        }
        finally {
            lifecycleLock.readLock().unlock();
        }
    }

    private RepositoryLease openLocalDirectLease(RepositorySpec spec)
    {
        ManagedPathLease pathLease = acquireManagedPathLease(spec);
        try {
            String key = spec.repositoryKey();
            OpenRepository cached = openRepositories.getIfPresent(key);
            if (cached != null && cached.handle().tryAcquire()) {
                boolean valid = false;
                try {
                    // revalidate path availability so a vanished or replaced local_direct repository does not silently return zero rows
                    Path currentGitDir = resolveLocalDirectGitDir(spec);
                    if (cached.repository().getDirectory() != null
                            && currentGitDir.equals(cached.repository().getDirectory().toPath().toAbsolutePath().normalize())) {
                        valid = true;
                        return new RepositoryLease(cached.handle(), pathLease);
                    }
                }
                catch (TrinoException e) {
                    cached.handle().release();
                    evictLocalDirect(key, cached);
                    throw e;
                }
                if (!valid) {
                    cached.handle().release();
                    evictLocalDirect(key, cached);
                }
            }
            Lock lock = LOCAL_OPEN_LOCKS.get(key);
            long lockStartNanos = System.nanoTime();
            lockInterruptibly(lock);
            try {
                cached = openRepositories.getIfPresent(key);
                if (cached != null && cached.handle().tryAcquire()) {
                    boolean valid = false;
                    try {
                        Path currentGitDir = resolveLocalDirectGitDir(spec);
                        if (cached.repository().getDirectory() != null
                                && currentGitDir.equals(cached.repository().getDirectory().toPath().toAbsolutePath().normalize())) {
                            valid = true;
                            return new RepositoryLease(cached.handle(), pathLease);
                        }
                    }
                    catch (Throwable t) {
                        cached.handle().release();
                        if (openRepositories.asMap().remove(key, cached)) {
                            bumpLocalRevisionOnEviction(key);
                            cached.handle().retire();
                        }
                        throw t;
                    }
                    if (!valid) {
                        cached.handle().release();
                        if (openRepositories.asMap().remove(key, cached)) {
                            bumpLocalRevisionOnEviction(key);
                            cached.handle().retire();
                        }
                    }
                }
                logLockWait(spec.url(), lockStartNanos);
                Path gitDir = resolveLocalDirectGitDir(spec);
                Repository repository;
                try {
                    repository = new FileRepositoryBuilder()
                            .setGitDir(gitDir.toFile())
                            .setMustExist(true)
                            .build();
                }
                catch (IOException e) {
                    throw recordError(spec, new TrinoException(
                            GIT_OPEN_ERROR,
                            "Failed to open local repository %s (%s)".formatted(sanitizeUrl(spec.url()), e.getClass().getSimpleName()),
                            e));
                }
                LeasedRepository handle = new LeasedRepository(repository);
                if (!handle.tryAcquire()) {
                    repository.close();
                    throw new TrinoException(GIT_OPEN_ERROR, "Failed to acquire local repository lease");
                }
                OpenRepository opened = new OpenRepository(handle, System.nanoTime(), 0L);
                openRepositories.put(key, opened);
                recordSuccess(spec, false);
                log.info("Opened local repository %s directly at %s", sanitizeUrl(spec.url()), gitDir);
                return new RepositoryLease(handle, pathLease);
            }
            finally {
                lock.unlock();
            }
        }
        catch (Throwable t) {
            if (pathLease != null) {
                pathLease.close();
            }
            throw t;
        }
    }

    private void evictLocalDirect(String key, OpenRepository stale)
    {
        Lock lock = LOCAL_OPEN_LOCKS.get(key);
        lockInterruptibly(lock);
        try {
            if (openRepositories.asMap().remove(key, stale)) {
                bumpLocalRevisionOnEviction(key);
                stale.handle().retire();
            }
        }
        finally {
            lock.unlock();
        }
    }

    private void bumpLocalRevisionOnEviction(String key)
    {
        // preserve monotonic revisions across eviction so a replacement repo cannot inherit stale statistics
        localRevisions.asMap().computeIfPresent(key, (_, previous) -> new LocalRevisionState(OptionalLong.empty(), previous.revision() + 1L));
    }

    private Path resolveLocalDirectGitDir(RepositorySpec spec)
    {
        Path targetPath;
        try {
            targetPath = Path.of(spec.url()).toAbsolutePath().normalize();
        }
        catch (RuntimeException e) {
            throw recordError(spec, new TrinoException(GIT_OPEN_ERROR, "Invalid local_direct URL %s".formatted(sanitizeUrl(spec.url())), e));
        }
        if (Files.isSymbolicLink(targetPath)) {
            throw recordError(spec, new TrinoException(GIT_OPEN_ERROR, "Local repository path must not be a symbolic link: %s".formatted(sanitizeUrl(spec.url()))));
        }
        if (!Files.exists(targetPath, NOFOLLOW_LINKS)) {
            throw recordError(spec, new TrinoException(GIT_REPOSITORY_NOT_FOUND, "Local repository not found: %s".formatted(sanitizeUrl(spec.url()))));
        }
        if (!Files.isDirectory(targetPath, NOFOLLOW_LINKS)) {
            throw recordError(spec, new TrinoException(GIT_OPEN_ERROR, "Local repository path must be a directory: %s".formatted(sanitizeUrl(spec.url()))));
        }
        if (Files.isRegularFile(targetPath.resolve(HEAD), NOFOLLOW_LINKS)
                && Files.isDirectory(targetPath.resolve("objects"), NOFOLLOW_LINKS)) {
            return targetPath;
        }
        Path dotGit = targetPath.resolve(".git");
        if (Files.isSymbolicLink(dotGit)) {
            throw recordError(spec, new TrinoException(GIT_OPEN_ERROR, "Local repository .git must not be a symbolic link: %s".formatted(sanitizeUrl(spec.url()))));
        }
        if (Files.isRegularFile(dotGit, NOFOLLOW_LINKS)) {
            throw recordError(spec, new TrinoException(
                    GIT_OPEN_ERROR,
                    "Linked git worktrees (.git file) are not supported in local_direct mode: %s".formatted(sanitizeUrl(spec.url()))));
        }
        if (Files.isDirectory(dotGit, NOFOLLOW_LINKS)
                && Files.isRegularFile(dotGit.resolve(HEAD), NOFOLLOW_LINKS)
                && Files.isDirectory(dotGit.resolve("objects"), NOFOLLOW_LINKS)) {
            return dotGit;
        }
        throw recordError(spec, new TrinoException(GIT_OPEN_ERROR, "Path is not a git repository: %s".formatted(sanitizeUrl(spec.url()))));
    }

    private RepositoryLease ensureOpenAndFreshLease(Path localPath, RepositorySpec spec, Snapshot snapshot, Optional<List<String>> requiredObjectIds)
            throws IOException
    {
        String key = spec.repositoryKey();
        OpenRepository cached = openRepositories.getIfPresent(key);
        if (cached != null && cached.handle().tryAcquire()) {
            RepositoryLease lease = new RepositoryLease(cached.handle(), null);
            try {
                // another thread could have fetched it while this one was waiting for the lock
                if (!cached.isFresh(fetchIntervalNanos(spec), snapshot, requiredObjectIds)) {
                    fetchExisting(lease.git(), spec);
                    long fetchedNanos = System.nanoTime();
                    long generation = Math.max(cached.refreshGeneration(), snapshot.refreshGeneration());
                    if (!cached.handle().isRetired()) {
                        openRepositories.asMap().replace(key, cached, cached.withFetch(fetchedNanos, generation));
                    }
                    recordSuccess(spec, true);
                }
                validateRequiredObjects(spec, lease.repository(), snapshot, requiredObjectIds);
                return lease;
            }
            catch (Throwable t) {
                lease.close();
                throw t;
            }
        }
        OpenRepository opened = openOrClone(localPath, spec, snapshot, requiredObjectIds);
        if (!opened.handle().tryAcquire()) {
            throw new TrinoException(GIT_OPEN_ERROR, "Failed to acquire lease for repository '%s'".formatted(spec.schemaName()));
        }
        RepositoryLease lease = new RepositoryLease(opened.handle(), null);
        try {
            openRepositories.put(key, opened);
            validateRequiredObjects(spec, lease.repository(), snapshot, requiredObjectIds);
            return lease;
        }
        catch (Throwable t) {
            lease.close();
            throw t;
        }
    }

    private void validateRequiredObjects(RepositorySpec spec, Repository repository, Snapshot snapshot, Optional<List<String>> requiredObjectIds)
    {
        if (!satisfiesPinnedRequirements(repository, snapshot, requiredObjectIds)) {
            throw recordError(spec, new TrinoException(GIT_FETCH_ERROR, "Pinned commits for %s are not available after fetch".formatted(sanitizeUrl(spec.url()))));
        }
    }

    private static boolean satisfiesPinnedRequirements(Repository repository, Snapshot snapshot, Optional<List<String>> requiredObjectIds)
    {
        if (requiredObjectIds.isPresent() && !hasObjects(repository, requiredObjectIds.orElseThrow())) {
            return false;
        }
        return snapshot.refs().isEmpty() || hasObjects(repository, snapshot.refs().orElseThrow().values());
    }

    private static boolean hasObjects(Repository repository, Iterable<String> objectIds)
    {
        try {
            for (String id : objectIds) {
                if (!repository.getObjectDatabase().has(ObjectId.fromString(id))) {
                    return false;
                }
            }
        }
        catch (IOException | IllegalArgumentException _) {
            return false;
        }
        return true;
    }

    private static Path canonicalOrNormalized(Path path)
    {
        Path normalized = path.toAbsolutePath().normalize();
        try {
            return normalized.toRealPath();
        }
        catch (IOException _) {
            return normalized;
        }
    }

    private static Snapshot captureSnapshot(Repository repository, long refreshGeneration)
    {
        ImmutableMap.Builder<String, String> refs = ImmutableMap.builder();
        Map<String, String> symbolicTargets = new LinkedHashMap<>();
        try {
            for (Ref ref : repository.getRefDatabase().getRefs()) {
                if (!GitWriteGuard.isPublishedRef(ref)) {
                    continue;
                }
                if (ref.isSymbolic()) {
                    symbolicTargets.put(ref.getName(), ref.getTarget().getName());
                }
                // symbolic refs to unborn branches, like HEAD in an empty repository, don't point to any object
                if (ref.getObjectId() != null) {
                    refs.put(ref.getName(), ref.getObjectId().getName());
                }
            }
            // getRefs() omits unresolved symbolic refs (such as unborn HEAD chains); traverse HEAD directly
            Ref current = repository.exactRef(HEAD);
            Set<String> visited = new HashSet<>();
            while (current != null && current.isSymbolic() && visited.add(current.getName())) {
                Ref target = current.getTarget();
                symbolicTargets.putIfAbsent(current.getName(), target.getName());
                current = target;
            }
        }
        catch (IOException e) {
            throw new TrinoException(GIT_READ_ERROR, "Failed to read refs", e);
        }
        return Snapshot.pinned(refreshGeneration, refs.buildOrThrow(), symbolicTargets);
    }

    private RepositorySpec getSpec(String schemaName)
    {
        RepositorySpec spec = registry.findSpec(schemaName).orElse(null);
        checkArgument(spec != null, "Unknown repository: %s", schemaName);
        return spec;
    }

    private static long fetchIntervalNanos(RepositorySpec spec)
    {
        return spec.fetchInterval().roundTo(NANOSECONDS);
    }

    private void checkNotClosed()
    {
        if (closed) {
            throw new TrinoException(GIT_OPEN_ERROR, "Repository manager is closed");
        }
    }

    private Path resolveLocalPath(RepositorySpec spec)
    {
        try {
            createCacheDirectory(cacheDirectory);
            return cacheDirectory.resolve(spec.repositoryKey()).toAbsolutePath().normalize();
        }
        catch (TrinoException e) {
            throw recordError(spec, e);
        }
        catch (IOException e) {
            throw recordError(spec, new TrinoException(
                    GIT_OPEN_ERROR,
                    "Failed to create the directory for the repository (" + e.getClass().getSimpleName() + ")",
                    e));
        }
    }

    private static void lockInterruptibly(Lock lock)
    {
        try {
            lock.lockInterruptibly();
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new TrinoException(GIT_OPEN_ERROR, "Interrupted while waiting for repository lock", e);
        }
    }

    private static void logLockWait(URI url, long startNanos)
    {
        long waitMillis = NANOSECONDS.toMillis(System.nanoTime() - startNanos);
        if (waitMillis >= 100) {
            log.debug("Waited %d ms for repository lock on %s", waitMillis, sanitizeUrl(url));
        }
    }

    private OpenRepository openOrClone(Path localPath, RepositorySpec spec, Snapshot snapshot, Optional<List<String>> requiredObjectIds)
            throws IOException
    {
        URI url = spec.url();
        String safeUrl = sanitizeUrl(url);
        if (Files.exists(localPath)) {
            Optional<Git> existing = openExisting(localPath, spec);
            if (existing.isPresent()) {
                Git repo = existing.orElseThrow();
                LeasedRepository handle = new LeasedRepository(repo.getRepository());
                OpenRepository candidate = new OpenRepository(handle, 0L, 0L);
                boolean needsFetch = !((requiredObjectIds.isPresent() || snapshot.refs().isPresent())
                        && candidate.satisfiesPinnedRequirements(snapshot, requiredObjectIds));
                if (!needsFetch) {
                    log.debug("Reusing cached repository for %s without network fetch", safeUrl);
                    recordSuccess(spec, false);
                    // disk-only reuse satisfies pinned reads without falsely marking the cache fresh for latest-ref queries
                    return candidate;
                }
                try {
                    fetchExisting(repo, spec);
                }
                catch (RuntimeException e) {
                    repo.getRepository().close();
                    throw e;
                }
                recordSuccess(spec, true);
                return new OpenRepository(handle, System.nanoTime(), snapshot.refreshGeneration());
            }
            if (hasPendingStagingState(localPath)) {
                throw recordError(spec, new TrinoException(
                        GIT_OPEN_ERROR,
                        "Cached repository for '%s' has pending unpushed writes and cannot be automatically replaced".formatted(spec.schemaName())));
            }
            // a clone that was interrupted, or made from another URL; delete staging first so alternates never dangle
            log.warn("Replacing invalid or mismatched cached repository at %s for %s", localPath, safeUrl);
            Path stagingPath = stagingPath(localPath);
            if (pathExistsFailClosed(stagingPath)) {
                deleteDirectory(stagingPath);
            }
            deleteDirectory(localPath);
        }
        long startNanos = System.nanoTime();
        log.info("Cloning repository %s into %s", safeUrl, localPath);
        Path temporaryPath = localPath.resolveSibling(localPath.getFileName() + ".tmp-" + randomUUID());
        try (GitTracing.TraceScope span = tracing.startSpan("git.clone", spec.schemaName(), Map.of("git.mode", spec.mode().configValue()))) {
            // fetch only configured refspecs (branches and tags by default)
            try {
                try (Git repo = Git.init().setBare(true).setDirectory(temporaryPath.toFile()).call()) {
                    StoredConfig config = repo.getRepository().getConfig();
                    RemoteConfig remote = new RemoteConfig(config, REMOTE);
                    remote.addURI(new URIish(url.toString()));
                    toRefSpecs(spec).forEach(remote::addFetchRefSpec);
                    remote.setTagOpt(TagOpt.NO_TAGS);
                    remote.update(config);
                    // JGit runs gc in the background after a fetch, which would race with moving the clone and with other fetches
                    config.setBoolean(CONFIG_FETCH_SECTION, null, CONFIG_KEY_AUTOGC, false);
                    config.setString("http", null, "followRedirects", "false");
                    if (spec.filter().isPresent()) {
                        config.setBoolean("remote", REMOTE, "promisor", true);
                        config.setString("remote", REMOTE, "partialclonefilter", RepositorySpec.normalizeFilterSpec(spec.filter().orElseThrow()));
                    }
                    config.save();
                    fetch(repo, spec);
                }
                Files.move(temporaryPath, localPath, ATOMIC_MOVE);
            }
            catch (TrinoException e) {
                span.recordFailure(e);
                throw recordError(spec, e);
            }
            catch (GitAPIException | URISyntaxException e) {
                TrinoException error = repositoryError(url, GIT_CLONE_ERROR, "clone", e);
                span.recordFailure(error);
                throw recordError(spec, error);
            }
            catch (IOException | RuntimeException e) {
                span.recordFailure(e);
                throw e;
            }
        }
        finally {
            if (Files.exists(temporaryPath, NOFOLLOW_LINKS)) {
                deleteDirectory(temporaryPath);
            }
        }
        log.info("Cloned repository %s in %d ms", safeUrl, NANOSECONDS.toMillis(System.nanoTime() - startNanos));
        Git cloned = openExisting(localPath, spec)
                .orElseThrow(() -> recordError(spec, new TrinoException(GIT_OPEN_ERROR, "Failed to open the cloned repository")));
        recordSuccess(spec, true);
        return new OpenRepository(new LeasedRepository(cloned.getRepository()), System.nanoTime(), snapshot.refreshGeneration());
    }

    private static TrinoException repositoryError(URI url, GitErrorCode errorCode, String action, Exception e)
    {
        String safeUrl = sanitizeUrl(url);
        // JGit exceptions are often wrapped multiple times, and only the innermost one says what is wrong
        List<Throwable> causes = getCausalChain(e);
        for (Throwable cause : causes) {
            if (cause instanceof TrinoException trinoException) {
                return trinoException;
            }
        }
        if (causes.stream().anyMatch(NoRemoteRepositoryException.class::isInstance)) {
            return new TrinoException(GIT_REPOSITORY_NOT_FOUND, "Failed to %s %s: repository not found".formatted(action, safeUrl), e);
        }
        if (causes.stream().anyMatch(GitRepositoryManager::isAuthenticationError)) {
            String hint = "ssh".equalsIgnoreCase(url.getScheme())
                    ? "check SSH key, passphrase, and known_hosts configuration"
                    : "check git.username and git.password";
            return new TrinoException(
                    GIT_AUTHENTICATION_ERROR,
                    "Failed to %s %s: authentication failed, %s".formatted(action, safeUrl, hint),
                    e);
        }
        String reason = classifyTransportFailure(causes);
        return new TrinoException(errorCode, "Failed to %s %s: %s".formatted(action, safeUrl, reason), e);
    }

    private static String classifyTransportFailure(List<Throwable> causes)
    {
        for (Throwable cause : causes) {
            if (cause instanceof UnknownHostException) {
                return "unknown host";
            }
            if (cause instanceof SSLException) {
                return "TLS handshake failed";
            }
            if (cause instanceof SocketTimeoutException) {
                return "connection timed out";
            }
            if (cause instanceof ConnectException) {
                return "connection refused";
            }
            String message = cause.getMessage();
            if (message == null) {
                continue;
            }
            if (message.contains("Proxy CONNECT tunnel rejected") || message.contains("407 ")) {
                return "HTTP proxy connection or authentication failed";
            }
            if (message.contains("UnknownHostKey") || message.contains("Host key") || message.contains("known_hosts") || message.contains("ServerKey")) {
                return "SSH host key verification failed";
            }
            if (message.toLowerCase(ENGLISH).contains("redirect") || HTTP_REDIRECT_PATTERN.matcher(message).find()) {
                return "HTTP redirect not allowed";
            }
            Matcher statusMatcher = HTTP_STATUS_PATTERN.matcher(message);
            if (statusMatcher.find()) {
                return "remote returned HTTP " + statusMatcher.group(1);
            }
        }
        Throwable rootCause = causes.getLast();
        return "transport error (" + rootCause.getClass().getSimpleName() + ")";
    }

    private static boolean isAuthenticationError(Throwable throwable)
    {
        String message = throwable.getMessage();
        return throwable instanceof TransportException
                && message != null
                && AUTHENTICATION_ERRORS.stream().anyMatch(message::contains);
    }

    private void fetchExisting(Git repo, RepositorySpec spec)
    {
        long startNanos = System.nanoTime();
        try {
            fetch(repo, spec);
            log.debug("Fetched repository %s in %d ms", sanitizeUrl(spec.url()), NANOSECONDS.toMillis(System.nanoTime() - startNanos));
        }
        catch (TrinoException e) {
            throw recordError(spec, e);
        }
        catch (GitAPIException e) {
            throw recordError(spec, repositoryError(spec.url(), GIT_FETCH_ERROR, "fetch", e));
        }
    }

    private Optional<Git> openExisting(Path localPath, RepositorySpec spec)
    {
        URI url = spec.url();
        Repository repository;
        try {
            repository = new FileRepositoryBuilder()
                    .setGitDir(localPath.toFile())
                    .setMustExist(true)
                    .build();
        }
        catch (IOException _) {
            return Optional.empty();
        }
        try {
            StoredConfig config = repository.getConfig();
            boolean configChanged = false;
            // clear url.* rewrite sections before reading RemoteConfig so url.*.insteadOf cannot alter effective URIs
            for (String subsection : List.copyOf(config.getSubsections("url"))) {
                config.unsetSection("url", subsection);
                configChanged = true;
            }
            RemoteConfig remoteConfig;
            try {
                remoteConfig = new RemoteConfig(config, REMOTE);
            }
            catch (URISyntaxException _) {
                repository.close();
                return Optional.empty();
            }
            List<URIish> uris = remoteConfig.getURIs();
            if (uris.size() != 1 || !matchesRemoteUrl(url, uris.getFirst().toPrivateString())) {
                repository.close();
                return Optional.empty();
            }
            Optional<String> expectedFilter = spec.filter().map(RepositorySpec::normalizeFilterSpec);
            Optional<String> configuredFilter = Optional.ofNullable(config.getString("remote", REMOTE, "partialclonefilter"));
            if (!expectedFilter.equals(configuredFilter)) {
                repository.close();
                return Optional.empty();
            }
            if (!remoteConfig.getPushURIs().isEmpty()) {
                config.unset("remote", REMOTE, "pushurl");
                configChanged = true;
            }
            List<RefSpec> expectedRefSpecs = toRefSpecs(spec);
            if (!remoteConfig.getFetchRefSpecs().equals(expectedRefSpecs)) {
                remoteConfig.setFetchRefSpecs(expectedRefSpecs);
                remoteConfig.update(config);
                configChanged = true;
            }
            if (config.getBoolean(CONFIG_FETCH_SECTION, null, CONFIG_KEY_AUTOGC, true)) {
                config.setBoolean(CONFIG_FETCH_SECTION, null, CONFIG_KEY_AUTOGC, false);
                configChanged = true;
            }
            if (!"false".equals(config.getString("http", null, "followRedirects"))) {
                config.setString("http", null, "followRedirects", "false");
                configChanged = true;
            }
            // clear any stale http or credential overrides so on-disk repository config cannot alter TLS, proxy, or authentication settings
            for (String subsection : List.copyOf(config.getSubsections("http"))) {
                config.unsetSection("http", subsection);
                configChanged = true;
            }
            for (String key : List.copyOf(config.getNames("http"))) {
                if (!"followRedirects".equalsIgnoreCase(key)) {
                    config.unset("http", null, key);
                    configChanged = true;
                }
            }
            if (!config.getNames("credential").isEmpty()) {
                config.unsetSection("credential", null);
                configChanged = true;
            }
            for (String subsection : List.copyOf(config.getSubsections("credential"))) {
                config.unsetSection("credential", subsection);
                configChanged = true;
            }
            if (configChanged) {
                try {
                    config.save();
                }
                catch (IOException e) {
                    throw new TrinoException(GIT_OPEN_ERROR, "Failed to update cached repository config for %s".formatted(sanitizeUrl(url)), e);
                }
            }
            return Optional.of(new Git(repository));
        }
        catch (Throwable t) {
            repository.close();
            throw t;
        }
    }

    private void fetch(Git repo, RepositorySpec spec)
            throws GitAPIException
    {
        try (GitTracing.TraceScope span = tracing.startSpan("git.fetch", spec.schemaName(), Map.of("git.mode", spec.mode().configValue()))) {
            try {
                List<RefSpec> baseRefSpecs = toRefSpecs(spec);
                List<RefSpec> withHead = new ArrayList<>(baseRefSpecs);
                if (withHead.stream().noneMatch(refSpec -> HEAD.equals(refSpec.getSource()))) {
                    withHead.add(new RefSpec(HEAD));
                }
                FetchResult result;
                try {
                    result = runFetch(repo, spec, withHead);
                }
                catch (GitAPIException e) {
                    if (!isMissingRemoteHeadError(e)) {
                        throw e;
                    }
                    result = runFetch(repo, spec, baseRefSpecs);
                }
                span.setAttribute("git.tracking_ref_updates", result.getTrackingRefUpdates().size());
                for (TrackingRefUpdate update : result.getTrackingRefUpdates()) {
                    if (!SUCCESSFUL_REF_UPDATES.contains(update.getResult())) {
                        throw new TrinoException(GIT_FETCH_ERROR, "Failed to update %s: %s".formatted(update.getLocalName(), update.getResult()));
                    }
                }
                updateHead(repo, result);
            }
            catch (Throwable t) {
                span.recordFailure(t);
                throw t;
            }
        }
    }

    private FetchResult runFetch(Git repo, RepositorySpec spec, List<RefSpec> refSpecs)
            throws GitAPIException
    {
        FetchCommand fetch = repo.fetch()
                .setTimeout(timeoutSeconds)
                .setRemote(REMOTE)
                .setRefSpecs(refSpecs)
                .setTagOpt(TagOpt.NO_TAGS)
                .setRemoveDeletedRefs(true)
                // shallow and filtered partial clones intentionally omit objects, which fails complete-graph fsck
                .setCheckFetchedObjects(spec.cloneDepth().isEmpty() && spec.filter().isEmpty());
        spec.cloneDepth().ifPresent(fetch::setDepth);
        UsernamePasswordCredentialsProvider credentialsProvider = getCredentialsProvider(spec);
        if (credentialsProvider != null) {
            fetch.setCredentialsProvider(new HostScopedCredentialsProvider(spec.url(), credentialsProvider));
        }
        fetch.setTransportConfigCallback(createTransportConfigCallback(spec));
        return fetch.call();
    }

    private TransportConfigCallback createTransportConfigCallback(RepositorySpec spec)
    {
        return createTransportConfigCallback(spec, true);
    }

    private TransportConfigCallback createTransportConfigCallback(RepositorySpec spec, boolean includeFilter)
    {
        GitHttpConnectionFactory httpFactory = getHttpConnectionFactory(spec);
        Optional<FilterSpec> filterSpec = includeFilter
                ? spec.filter().map(GitRepositoryManager::parseFilterSpec)
                : Optional.empty();
        return transport -> {
            filterSpec.ifPresent(transport::setFilterSpec);
            if (transport instanceof TransportHttp http && httpFactory != null) {
                http.setHttpConnectionFactory(httpFactory);
            }
            if (transport instanceof SshTransport ssh) {
                ssh.setSshSessionFactory(getSshSessionFactory(spec));
            }
        };
    }

    private Transport openPushTransport(Repository publishedRepository, Repository stagingRepository, RepositorySpec spec)
            throws IOException
    {
        validatePushConfiguration(publishedRepository, spec);
        if (stagingRepository != publishedRepository) {
            validatePushConfiguration(stagingRepository, spec);
        }
        URIish targetUri;
        try {
            targetUri = new URIish(spec.url().toString());
        }
        catch (URISyntaxException _) {
            throw new TrinoException(GIT_PUSH_ERROR, "Invalid remote push URI for %s".formatted(sanitizeUrl(spec.url())));
        }
        Transport transport = Transport.open(stagingRepository, targetUri);
        try {
            if (!(transport instanceof PackTransport)) {
                throw new TrinoException(
                        NOT_SUPPORTED,
                        "Write push requires a Git pack-protocol transport for %s".formatted(sanitizeUrl(spec.url())));
            }
            verifyPushTransportDestination(transport, spec);
            transport.setTimeout(timeoutSeconds);
            transport.setPushAtomic(true);
            UsernamePasswordCredentialsProvider credentialsProvider = getCredentialsProvider(spec);
            if (credentialsProvider != null) {
                transport.setCredentialsProvider(new HostScopedCredentialsProvider(spec.url(), credentialsProvider));
            }
            createTransportConfigCallback(spec, false).configure(transport);
            return transport;
        }
        catch (Throwable t) {
            transport.close();
            throw t;
        }
    }

    private static void verifyPushTransportDestination(Transport transport, RepositorySpec spec)
    {
        if (!matchesRemoteUrl(spec.url(), transport.getURI().toPrivateString())) {
            throw new TrinoException(
                    GIT_PUSH_ERROR,
                    "Resolved push destination does not match configured repository %s".formatted(sanitizeUrl(spec.url())));
        }
    }

    private static void validatePushConfiguration(Repository repository, RepositorySpec spec)
            throws IOException
    {
        Config config = repository.getConfig();
        if (config instanceof FileBasedConfig fileConfig && fileConfig.isOutdated()) {
            try {
                fileConfig.load();
            }
            catch (ConfigInvalidException _) {
                throw new TrinoException(GIT_PUSH_ERROR, "Invalid cached repository configuration for %s".formatted(sanitizeUrl(spec.url())));
            }
        }
        if (!config.getSubsections("url").isEmpty()) {
            throw new TrinoException(
                    GIT_PUSH_ERROR,
                    "Unexpected URL rewrite configuration present in cached repository %s".formatted(sanitizeUrl(spec.url())));
        }
        if (!"false".equals(config.getString("http", null, "followRedirects"))) {
            throw new TrinoException(
                    GIT_PUSH_ERROR,
                    "Unexpected HTTP redirect setting present in cached repository %s".formatted(sanitizeUrl(spec.url())));
        }
        if (!config.getSubsections("http").isEmpty()) {
            throw new TrinoException(
                    GIT_PUSH_ERROR,
                    "Unexpected HTTP section override present in cached repository %s".formatted(sanitizeUrl(spec.url())));
        }
        for (String key : config.getNames("http")) {
            if (!"followRedirects".equalsIgnoreCase(key)) {
                throw new TrinoException(
                        GIT_PUSH_ERROR,
                        "Unexpected HTTP configuration override '%s' present in cached repository %s".formatted(key, sanitizeUrl(spec.url())));
            }
        }
        if (!config.getNames("credential").isEmpty() || !config.getSubsections("credential").isEmpty()) {
            throw new TrinoException(
                    GIT_PUSH_ERROR,
                    "Unexpected credential configuration override present in cached repository %s".formatted(sanitizeUrl(spec.url())));
        }
        RemoteConfig remoteConfig;
        try {
            remoteConfig = new RemoteConfig(config, REMOTE);
        }
        catch (URISyntaxException _) {
            throw new TrinoException(GIT_PUSH_ERROR, "Invalid remote configuration for %s".formatted(sanitizeUrl(spec.url())));
        }
        List<URIish> uris = remoteConfig.getURIs();
        if (uris.size() != 1 || !matchesRemoteUrl(spec.url(), uris.getFirst().toPrivateString())) {
            throw new TrinoException(GIT_PUSH_ERROR, "Remote URL mismatch for %s".formatted(sanitizeUrl(spec.url())));
        }
        if (!remoteConfig.getPushURIs().isEmpty()) {
            throw new TrinoException(GIT_PUSH_ERROR, "Unexpected pushurl override configured for %s".formatted(sanitizeUrl(spec.url())));
        }
    }

    private Repository openOrInitStagingRepository(Path publishedPath, RepositorySpec spec)
            throws IOException
    {
        Path stagingDir = stagingPath(publishedPath);
        if (Files.isSymbolicLink(stagingDir)) {
            throw new TrinoException(GIT_OPEN_ERROR, "Staging repository directory must not be a symbolic link");
        }
        if (!Files.exists(stagingDir, NOFOLLOW_LINKS)) {
            Path temporaryPath = stagingDir.resolveSibling(stagingDir.getFileName() + ".tmp-" + randomUUID());
            try {
                try (Git repo = Git.init().setBare(true).setDirectory(temporaryPath.toFile()).call()) {
                    configureStagingRepo(repo.getRepository(), publishedPath, spec);
                }
                Files.move(temporaryPath, stagingDir, ATOMIC_MOVE);
            }
            catch (GitAPIException | URISyntaxException e) {
                log.warn(e, "Failed to initialize staging repository for %s", sanitizeUrl(spec.url()));
                throw new TrinoException(GIT_OPEN_ERROR, "Failed to initialize staging repository for '%s'".formatted(spec.schemaName()));
            }
            finally {
                if (Files.exists(temporaryPath, NOFOLLOW_LINKS)) {
                    deleteDirectory(temporaryPath);
                }
            }
        }
        Repository staging = new FileRepositoryBuilder()
                .setGitDir(stagingDir.toFile())
                .setMustExist(true)
                .build();
        try {
            ensureStagingAlternates(staging, publishedPath);
            return staging;
        }
        catch (Throwable t) {
            staging.close();
            throw t;
        }
    }

    private static void configureStagingRepo(Repository staging, Path publishedPath, RepositorySpec spec)
            throws IOException, URISyntaxException
    {
        StoredConfig config = staging.getConfig();
        RemoteConfig remote = new RemoteConfig(config, REMOTE);
        remote.addURI(new URIish(spec.url().toString()));
        remote.setTagOpt(TagOpt.NO_TAGS);
        remote.update(config);
        config.setBoolean(CONFIG_FETCH_SECTION, null, CONFIG_KEY_AUTOGC, false);
        config.setInt("gc", null, "auto", 0);
        config.setString("http", null, "followRedirects", "false");
        config.save();
        ensureStagingAlternates(staging, publishedPath);
    }

    private static void ensureStagingAlternates(Repository staging, Path publishedPath)
            throws IOException
    {
        Path alternates = staging.getDirectory().toPath().resolve("objects/info/alternates");
        String expected = publishedPath.resolve("objects").toAbsolutePath().normalize() + "\n";
        if (Files.isSymbolicLink(alternates)) {
            throw new TrinoException(GIT_OPEN_ERROR, "Staging alternates file must not be a symbolic link");
        }
        if (Files.isRegularFile(alternates, NOFOLLOW_LINKS) && expected.equals(Files.readString(alternates, UTF_8))) {
            return;
        }
        Files.createDirectories(alternates.getParent());
        Files.writeString(alternates, expected, UTF_8);
    }

    private static Path stagingPath(Path publishedPath)
    {
        return publishedPath.resolveSibling(publishedPath.getFileName() + STAGING_SUFFIX);
    }

    private static boolean hasPendingStagingState(Path publishedPath)
    {
        Path stagingDir = stagingPath(publishedPath);
        if (pathExistsFailClosed(stagingDir.resolve(PENDING_STATE_FILE))
                || pathExistsFailClosed(publishedPath.resolve(PENDING_STATE_FILE))
                || pathExistsFailClosed(publishedPath.resolve("refs/trino-pending"))) {
            return true;
        }
        Path stagingPendingRefs = stagingDir.resolve("refs/trino-pending");
        if (!pathExistsFailClosed(stagingPendingRefs)) {
            return false;
        }
        try (Stream<Path> walk = Files.walk(stagingPendingRefs)) {
            return walk.anyMatch(path -> {
                try {
                    BasicFileAttributes attrs = Files.readAttributes(path, BasicFileAttributes.class, NOFOLLOW_LINKS);
                    return attrs.isRegularFile() || attrs.isSymbolicLink();
                }
                catch (IOException _) {
                    return true;
                }
            });
        }
        catch (IOException | UncheckedIOException _) {
            return true;
        }
    }

    private static boolean pathExistsFailClosed(Path path)
    {
        try {
            Files.readAttributes(path, BasicFileAttributes.class, NOFOLLOW_LINKS);
            return true;
        }
        catch (NoSuchFileException _) {
            return false;
        }
        catch (IOException _) {
            return true;
        }
    }

    private void syncPublishedRefsFromOrigin(
            Repository publishedRepository,
            RepositorySpec spec,
            List<String> nonDeletedRefs,
            List<String> deletedRefs,
            PersonIdent committer)
    {
        try {
            if (!nonDeletedRefs.isEmpty()) {
                List<RefSpec> refSpecs = nonDeletedRefs.stream()
                        .map(ref -> new RefSpec("+" + ref + ":" + ref))
                        .collect(toImmutableList());
                FetchCommand fetch = Git.wrap(publishedRepository).fetch()
                        .setTimeout(timeoutSeconds)
                        .setRemote(REMOTE)
                        .setRefSpecs(refSpecs)
                        .setTagOpt(TagOpt.NO_TAGS)
                        .setRemoveDeletedRefs(false)
                        .setCheckFetchedObjects(true);
                UsernamePasswordCredentialsProvider credentialsProvider = getCredentialsProvider(spec);
                if (credentialsProvider != null) {
                    fetch.setCredentialsProvider(new HostScopedCredentialsProvider(spec.url(), credentialsProvider));
                }
                fetch.setTransportConfigCallback(createTransportConfigCallback(spec, false));
                FetchResult result = fetch.call();
                for (TrackingRefUpdate update : result.getTrackingRefUpdates()) {
                    if (!SUCCESSFUL_REF_UPDATES.contains(update.getResult())) {
                        throw new TrinoException(
                                GIT_OPEN_ERROR,
                                "Failed to reconcile published ref '%s' after push: %s".formatted(update.getLocalName(), update.getResult()));
                    }
                }
            }
            for (String deletedRef : deletedRefs) {
                Ref existing = publishedRepository.exactRef(deletedRef);
                if (existing == null) {
                    continue;
                }
                RefUpdate delete = publishedRepository.updateRef(deletedRef, true);
                delete.setForceUpdate(true);
                delete.setRefLogIdent(committer);
                delete.setRefLogMessage("trino-git sync deleted ref", false);
                RefUpdate.Result result = delete.delete();
                if (result != RefUpdate.Result.FORCED
                        && result != RefUpdate.Result.FAST_FORWARD
                        && result != RefUpdate.Result.NO_CHANGE) {
                    throw new TrinoException(
                            GIT_OPEN_ERROR,
                            "Failed to reconcile deleted ref '%s' after push: %s".formatted(deletedRef, result));
                }
            }
        }
        catch (TrinoException e) {
            invalidateOpenRepositoryFreshness(spec.repositoryKey());
            throw sanitizeWriteException(spec.url(), e);
        }
        catch (GitAPIException | IOException e) {
            invalidateOpenRepositoryFreshness(spec.repositoryKey());
            log.warn(e, "Failed to reconcile published refs after push for %s", sanitizeUrl(spec.url()));
            throw new TrinoException(
                    GIT_OPEN_ERROR,
                    "Failed to reconcile published refs after push for '%s' (%s)".formatted(spec.schemaName(), e.getClass().getSimpleName()));
        }
    }

    private void invalidateOpenRepositoryFreshness(String repositoryKey)
    {
        openRepositories.asMap().computeIfPresent(repositoryKey, (_, current) -> current.handle().isRetired() ? null : current.withFetch(0L, 0L));
    }

    private void fetchPublishedFromOrigin(Repository publishedRepository, RepositorySpec spec)
    {
        if (spec.mode() == RepositoryMode.LOCAL_DIRECT) {
            return;
        }
        try {
            fetchExisting(Git.wrap(publishedRepository), spec);
            long now = System.nanoTime();
            openRepositories.asMap().computeIfPresent(
                    spec.repositoryKey(),
                    (_, current) -> current.handle().isRetired() ? null : current.withFetch(now, current.refreshGeneration()));
            recordSuccess(spec, true);
        }
        catch (TrinoException e) {
            throw sanitizeWriteException(spec.url(), e);
        }
    }

    private static TrinoException sanitizeWriteException(URI url, TrinoException e)
    {
        if (e.getCause() == null && e.getSuppressed().length == 0) {
            return e;
        }
        log.warn(e, "Git write preparation failed for %s", sanitizeUrl(url));
        return new TrinoException(e::getErrorCode, sanitizeErrorMessage(e.getMessage()));
    }

    private static TrinoException sanitizePushFailure(URI url, Exception e)
    {
        log.warn(e, "Git push failed for %s", sanitizeUrl(url));
        TrinoException classified = repositoryError(url, GIT_PUSH_ERROR, "push", e);
        // drop the raw cause chain so Trino failure serialization cannot leak credentials, tokens, or local paths
        return new TrinoException(classified::getErrorCode, sanitizeErrorMessage(classified.getMessage()));
    }

    private static Map<String, PendingRefState> readPendingRefsFromDisk(Repository stagingRepository)
            throws IOException
    {
        Path stateFile = pendingStateFile(stagingRepository);
        if (Files.isSymbolicLink(stateFile)) {
            throw new TrinoException(GIT_OPEN_ERROR, "Pending write state file must not be a symbolic link");
        }
        if (!Files.exists(stateFile, NOFOLLOW_LINKS)) {
            return new LinkedHashMap<>();
        }
        String json = Files.readString(stateFile, UTF_8);
        PendingStateDocument document = PENDING_JSON_MAPPER.readValue(json, PendingStateDocument.class);
        Map<String, PendingRefState> result = new LinkedHashMap<>();
        if (document != null && document.refs() != null) {
            for (Map.Entry<String, PendingRefEntry> entry : document.refs().entrySet()) {
                result.put(
                        entry.getKey(),
                        new PendingRefState(
                                ObjectId.fromString(entry.getValue().expectedRemoteOid()),
                                ObjectId.fromString(entry.getValue().pendingLocalOid()),
                                entry.getValue().remoteAccepted(),
                                entry.getValue().requireMergedIntoHead()));
            }
        }
        return result;
    }

    private static void writePendingRefsToDisk(Repository stagingRepository, Map<String, PendingRefState> pending)
            throws IOException
    {
        Path stateFile = pendingStateFile(stagingRepository);
        if (Files.isSymbolicLink(stateFile)) {
            throw new TrinoException(GIT_OPEN_ERROR, "Pending write state file must not be a symbolic link");
        }
        if (pending.isEmpty()) {
            Files.deleteIfExists(stateFile);
            return;
        }
        Map<String, PendingRefEntry> entries = new LinkedHashMap<>();
        for (Map.Entry<String, PendingRefState> entry : pending.entrySet()) {
            entries.put(
                    entry.getKey(),
                    new PendingRefEntry(
                            entry.getValue().expectedRemoteOid().getName(),
                            entry.getValue().pendingLocalOid().getName(),
                            entry.getValue().remoteAccepted(),
                            entry.getValue().requireMergedIntoHead()));
        }
        String json = PENDING_JSON_MAPPER.writeValueAsString(new PendingStateDocument(entries));
        Path tempFile = stateFile.resolveSibling(PENDING_STATE_FILE + ".tmp-" + randomUUID());
        try {
            Files.writeString(tempFile, json, UTF_8);
            if (tempFile.getFileSystem().supportedFileAttributeViews().contains("posix")) {
                Files.setPosixFilePermissions(tempFile, LOCK_FILE_PERMISSIONS);
            }
            Files.move(tempFile, stateFile, ATOMIC_MOVE, REPLACE_EXISTING);
        }
        finally {
            Files.deleteIfExists(tempFile);
        }
    }

    private static Path pendingStateFile(Repository stagingRepository)
    {
        return stagingRepository.getDirectory().toPath().resolve(PENDING_STATE_FILE);
    }

    private UsernamePasswordCredentialsProvider getCredentialsProvider(RepositorySpec spec)
    {
        RepositoryCredentials credentials = spec.credentials();
        if (credentials.username().isEmpty()) {
            return null;
        }
        TransportFactoryKey key = new TransportFactoryKey(spec.registrationId(), credentials.identityFingerprint());
        return credentialsProviders.asMap().computeIfAbsent(key, _ ->
                new UsernamePasswordCredentialsProvider(credentials.username().orElseThrow(), credentials.password().orElse("")));
    }

    private GitHttpConnectionFactory getHttpConnectionFactory(RepositorySpec spec)
    {
        RepositoryCredentials credentials = spec.credentials();
        if (!credentials.hasHttpTransportCustomization()) {
            return null;
        }
        TransportFactoryKey key = new TransportFactoryKey(spec.registrationId(), credentials.identityFingerprint());
        return httpConnectionFactories.asMap().computeIfAbsent(key, _ -> new GitHttpConnectionFactory(credentials));
    }

    private SshdSessionFactory getSshSessionFactory(RepositorySpec spec)
    {
        TransportFactoryKey key = new TransportFactoryKey(spec.registrationId(), spec.credentials().identityFingerprint());
        return sshSessionFactories.asMap().computeIfAbsent(key, _ -> {
            Path isolatedHome = cacheDirectory.resolve(".ssh-isolated");
            return GitSshSessionFactory.create(isolatedHome, spec.credentials());
        });
    }

    private static FilterSpec parseFilterSpec(String filter)
    {
        try {
            return FilterSpec.fromFilterLine(RepositorySpec.normalizeFilterSpec(filter));
        }
        catch (PackProtocolException | IllegalArgumentException e) {
            throw new TrinoException(GIT_OPEN_ERROR, "Invalid partial clone filter", e);
        }
    }

    private static List<RefSpec> toRefSpecs(RepositorySpec spec)
    {
        return spec.fetchRefspecs().stream()
                .map(RefSpec::new)
                .collect(toImmutableList());
    }

    private static boolean isMissingRemoteHeadError(Throwable throwable)
    {
        return getCausalChain(throwable).stream()
                .anyMatch(cause -> cause.getMessage() != null && cause.getMessage().contains(MISSING_REMOTE_HEAD_ERROR));
    }

    private static void updateHead(Git repo, FetchResult result)
    {
        Ref remoteHead = result.getAdvertisedRef(HEAD);
        try {
            Repository repository = repo.getRepository();
            Ref localHead = repository.exactRef(HEAD);
            if (remoteHead == null) {
                // remote has no HEAD (for example an unborn branch); clear any stale detached or live HEAD
                if (localHead != null && localHead.getObjectId() != null) {
                    String unbornTarget = "refs/heads/main";
                    if (repository.exactRef(unbornTarget) != null) {
                        unbornTarget = "refs/heads/unborn-" + randomUUID();
                    }
                    RefUpdate.Result update = repository.updateRef(HEAD).link(unbornTarget);
                    if (!SUCCESSFUL_REF_UPDATES.contains(update)) {
                        throw new TrinoException(GIT_FETCH_ERROR, "Failed to update HEAD: " + update);
                    }
                }
                return;
            }
            if (remoteHead.isSymbolic()) {
                String target = remoteHead.getTarget().getName();
                boolean mirroredTarget = (target.startsWith("refs/heads/") || target.startsWith("refs/tags/"))
                        && (remoteHead.getObjectId() == null || repository.exactRef(target) != null);
                if (mirroredTarget) {
                    if (localHead != null && localHead.isSymbolic() && localHead.getTarget().getName().equals(target)) {
                        return;
                    }
                    RefUpdate.Result update = repository.updateRef(HEAD).link(target);
                    if (!SUCCESSFUL_REF_UPDATES.contains(update)) {
                        throw new TrinoException(GIT_FETCH_ERROR, "Failed to update HEAD: " + update);
                    }
                    return;
                }
                // remote HEAD points to a ref outside mirrored namespaces; fall through and pin its advertised object id
            }
            ObjectId remoteHeadId = remoteHead.getObjectId();
            if (remoteHeadId == null) {
                return;
            }
            if (localHead != null && !localHead.isSymbolic() && remoteHeadId.equals(localHead.getObjectId())) {
                return;
            }
            RefUpdate refUpdate = repository.updateRef(HEAD, true);
            refUpdate.setNewObjectId(remoteHeadId);
            RefUpdate.Result update = refUpdate.forceUpdate();
            if (!SUCCESSFUL_REF_UPDATES.contains(update)) {
                throw new TrinoException(GIT_FETCH_ERROR, "Failed to update HEAD: " + update);
            }
        }
        catch (IOException e) {
            throw new TrinoException(GIT_FETCH_ERROR, "Failed to update HEAD", e);
        }
    }

    private void recordSuccess(RepositorySpec spec, boolean fetched)
    {
        runtimeStates.asMap().compute(spec.repositoryKey(), (_, previous) -> new RepositoryRuntimeState(
                fetched ? Optional.of(Instant.now()) : (previous == null ? Optional.empty() : previous.lastFetchTime()),
                Optional.empty()));
    }

    private TrinoException recordError(RepositorySpec spec, TrinoException error)
    {
        runtimeStates.asMap().compute(spec.repositoryKey(), (_, previous) -> new RepositoryRuntimeState(
                previous == null ? Optional.empty() : previous.lastFetchTime(),
                Optional.ofNullable(sanitizeErrorMessage(error.getMessage()))));
        return error;
    }

    private static String sanitizeErrorMessage(String message)
    {
        if (message == null) {
            return null;
        }
        Matcher matcher = URL_PATTERN.matcher(message);
        StringBuilder sanitized = new StringBuilder();
        while (matcher.find()) {
            matcher.appendReplacement(sanitized, Matcher.quoteReplacement(GitConfig.redactEntry(matcher.group())));
        }
        matcher.appendTail(sanitized);
        if (sanitized.length() > MAX_ERROR_MESSAGE_LENGTH) {
            return sanitized.substring(0, MAX_ERROR_MESSAGE_LENGTH);
        }
        return sanitized.toString();
    }

    private static Optional<String> populateLiveRefStats(RepositoryStatus.Builder builder, Repository repository)
    {
        try {
            List<Ref> refs = repository.getRefDatabase().getRefs();
            long branchCount = 0;
            long tagCount = 0;
            long visibleRefCount = 0;
            Optional<String> headRef = Optional.empty();
            Optional<String> headCommitId = Optional.empty();
            for (Ref ref : refs) {
                String name = ref.getName();
                if (!GitWriteGuard.isPublishedRefName(name)) {
                    continue;
                }
                visibleRefCount++;
                if (HEAD.equals(name)) {
                    if (ref.isSymbolic()) {
                        headRef = Optional.of(ref.getTarget().getName());
                    }
                    if (ref.getObjectId() != null) {
                        headCommitId = Optional.of(ref.getObjectId().getName());
                    }
                }
                else if (name.startsWith("refs/heads/")) {
                    branchCount++;
                }
                else if (name.startsWith("refs/tags/")) {
                    tagCount++;
                }
            }
            builder.setHeadRef(headRef)
                    .setHeadCommitId(headCommitId)
                    .setBranchCount(OptionalLong.of(branchCount))
                    .setTagCount(OptionalLong.of(tagCount))
                    .setRefCount(OptionalLong.of(visibleRefCount));
            return Optional.empty();
        }
        catch (IOException e) {
            return Optional.of("Failed to read refs (" + e.getClass().getSimpleName() + ")");
        }
    }

    private static OptionalLong computeLocalRefsFingerprint(Repository repository)
    {
        try {
            long hash = 17L;
            for (Ref ref : repository.getRefDatabase().getRefs()) {
                if (!GitWriteGuard.isPublishedRef(ref)) {
                    continue;
                }
                hash = 31L * hash + ref.getName().hashCode();
                if (ref.getObjectId() != null) {
                    hash = 31L * hash + ref.getObjectId().hashCode();
                }
            }
            return OptionalLong.of(hash);
        }
        catch (IOException _) {
            return OptionalLong.empty();
        }
    }

    private static OptionalLong calculateDirectorySize(Path directory)
    {
        try (Stream<Path> walk = Files.walk(directory)) {
            long total = walk
                    .filter(path -> Files.isRegularFile(path, NOFOLLOW_LINKS))
                    .mapToLong(path -> {
                        try {
                            return Files.size(path);
                        }
                        catch (IOException _) {
                            return 0L;
                        }
                    })
                    .sum();
            return OptionalLong.of(total);
        }
        catch (IOException | UncheckedIOException _) {
            return OptionalLong.empty();
        }
    }

    public static Path getLocalPath(Path cacheDirectory, URI url)
            throws IOException
    {
        createCacheDirectory(cacheDirectory);
        return cacheDirectory.resolve(Hashing.sha256().hashString(url.toString(), UTF_8).toString());
    }

    static void ensureCacheDirectory(Path cacheDirectory)
            throws IOException
    {
        createCacheDirectory(cacheDirectory);
    }

    private static void createCacheDirectory(Path cacheDirectory)
            throws IOException
    {
        boolean isPosix = cacheDirectory.getFileSystem().supportedFileAttributeViews().contains("posix");
        if (!Files.exists(cacheDirectory, NOFOLLOW_LINKS)) {
            if (isPosix) {
                Files.createDirectories(cacheDirectory, PosixFilePermissions.asFileAttribute(OWNER_ONLY));
            }
            else {
                Files.createDirectories(cacheDirectory);
            }
        }
        if (Files.isSymbolicLink(cacheDirectory) || !Files.isDirectory(cacheDirectory, NOFOLLOW_LINKS)) {
            throw new TrinoException(GIT_OPEN_ERROR, "Cache directory must be a real directory, not a symbolic link");
        }
        UserPrincipal currentUser = cacheDirectory.getFileSystem().getUserPrincipalLookupService().lookupPrincipalByName(System.getProperty("user.name"));
        if (!Files.getOwner(cacheDirectory, NOFOLLOW_LINKS).equals(currentUser)) {
            throw new TrinoException(GIT_OPEN_ERROR, "Cache directory is not owned by the current user");
        }
        if (isPosix && !OWNER_ONLY.containsAll(Files.getPosixFilePermissions(cacheDirectory, NOFOLLOW_LINKS))) {
            throw new TrinoException(GIT_OPEN_ERROR, "Cache directory must be accessible only by its owner");
        }
    }

    private static FileChannel openLockFile(Path lockFile)
            throws IOException
    {
        if (Files.isSymbolicLink(lockFile)) {
            throw new TrinoException(GIT_OPEN_ERROR, "Lock file must not be a symbolic link");
        }
        boolean isPosix = lockFile.getFileSystem().supportedFileAttributeViews().contains("posix");
        if (isPosix) {
            return FileChannel.open(lockFile, Set.of(CREATE, WRITE), PosixFilePermissions.asFileAttribute(LOCK_FILE_PERMISSIONS));
        }
        return FileChannel.open(lockFile, CREATE, WRITE);
    }

    private static void deleteDirectory(Path path)
            throws IOException
    {
        try {
            deleteRecursively(path);
        }
        catch (InsecureRecursiveDeleteException _) {
            deleteRecursively(path, ALLOW_INSECURE);
        }
    }

    private static boolean matchesRemoteUrl(URI url, String configuredUrl)
    {
        if (configuredUrl == null) {
            return false;
        }
        if (url.toString().equals(configuredUrl)) {
            return true;
        }
        try {
            return new URIish(url.toString()).toPrivateString().equals(configuredUrl);
        }
        catch (URISyntaxException _) {
            return false;
        }
    }

    static void isolateFromHostGitConfig()
    {
        synchronized (GitRepositoryManager.class) {
            SystemReader current = SystemReader.getInstance();
            if (!(current instanceof IsolatedSystemReader)) {
                SystemReader.setInstance(new IsolatedSystemReader(current));
            }
        }
    }

    private static final class IsolatedSystemReader
            extends SystemReader.Delegate
    {
        private IsolatedSystemReader(SystemReader delegate)
        {
            super(delegate);
        }

        @Override
        public FileBasedConfig openUserConfig(Config parent, FS fs)
        {
            return emptyConfig(parent, fs);
        }

        @Override
        public FileBasedConfig openSystemConfig(Config parent, FS fs)
        {
            return emptyConfig(parent, fs);
        }

        @Override
        public FileBasedConfig openJGitConfig(Config parent, FS fs)
        {
            return emptyConfig(parent, fs);
        }

        private static FileBasedConfig emptyConfig(Config parent, FS fs)
        {
            return new FileBasedConfig(parent, null, fs)
            {
                @Override
                public void load() {}

                @Override
                public void save() {}

                @Override
                public boolean isOutdated()
                {
                    return false;
                }
            };
        }
    }

    static final class HostScopedCredentialsProvider
            extends CredentialsProvider
    {
        private final String expectedScheme;
        private final String expectedHost;
        private final int expectedPort;
        private final CredentialsProvider delegate;

        HostScopedCredentialsProvider(URI targetUrl, CredentialsProvider delegate)
        {
            this.expectedScheme = targetUrl.getScheme();
            this.expectedHost = targetUrl.getHost();
            this.expectedPort = normalizePort(targetUrl.getScheme(), targetUrl.getPort());
            this.delegate = delegate;
        }

        @Override
        public boolean isInteractive()
        {
            return false;
        }

        @Override
        public boolean supports(CredentialItem... items)
        {
            return delegate.supports(items);
        }

        @Override
        public boolean get(URIish uri, CredentialItem... items)
        {
            if (!matchesTarget(uri)) {
                return false;
            }
            return delegate.get(uri, items);
        }

        private boolean matchesTarget(URIish uri)
        {
            if (expectedScheme == null || expectedHost == null || uri == null) {
                return false;
            }
            if (!expectedScheme.equalsIgnoreCase(uri.getScheme())) {
                return false;
            }
            if (!expectedHost.equalsIgnoreCase(uri.getHost())) {
                return false;
            }
            return expectedPort == normalizePort(uri.getScheme(), uri.getPort());
        }

        private static int normalizePort(String scheme, int port)
        {
            if (port > 0) {
                return port;
            }
            if ("https".equalsIgnoreCase(scheme)) {
                return 443;
            }
            if ("http".equalsIgnoreCase(scheme)) {
                return 80;
            }
            if ("ssh".equalsIgnoreCase(scheme)) {
                return 22;
            }
            return -1;
        }
    }

    private static void configureWindowCache(GitConfig config)
    {
        WindowCacheSettings settings = new WindowCacheSettings(
                config.getPackCacheSize().toBytes(),
                toIntExact(config.getDeltaBaseCacheSize().toBytes()),
                toIntExact(config.getPackWindowSize().toBytes()));
        if (settings.equals(installedWindowCache)) {
            return;
        }
        synchronized (WINDOW_CACHE_LOCK) {
            if (settings.equals(installedWindowCache)) {
                return;
            }
            WindowCacheConfig windowCacheConfig = new WindowCacheConfig();
            windowCacheConfig.setPackedGitLimit(settings.packCacheBytes());
            windowCacheConfig.setDeltaBaseCacheLimit(settings.deltaBaseCacheBytes());
            windowCacheConfig.setPackedGitWindowSize(settings.packWindowBytes());
            windowCacheConfig.install();
            installedWindowCache = settings;
        }
    }

    @FunctionalInterface
    interface WriteAction<T>
    {
        T execute(WriteContext context)
                throws IOException;
    }

    record PendingRefState(ObjectId expectedRemoteOid, ObjectId pendingLocalOid, boolean remoteAccepted, boolean requireMergedIntoHead)
    {
        PendingRefState(ObjectId expectedRemoteOid, ObjectId pendingLocalOid, boolean remoteAccepted)
        {
            this(expectedRemoteOid, pendingLocalOid, remoteAccepted, false);
        }
    }

    static final class PendingStateDocument
    {
        private final Map<String, PendingRefEntry> refs;

        @JsonCreator
        PendingStateDocument(@JsonProperty("refs") Map<String, PendingRefEntry> refs)
        {
            this.refs = refs == null ? Map.of() : refs;
        }

        @JsonProperty("refs")
        public Map<String, PendingRefEntry> refs()
        {
            return refs;
        }
    }

    static final class PendingRefEntry
    {
        private final String expectedRemoteOid;
        private final String pendingLocalOid;
        private final boolean remoteAccepted;
        private final boolean requireMergedIntoHead;

        @JsonCreator
        PendingRefEntry(
                @JsonProperty("expectedRemoteOid") String expectedRemoteOid,
                @JsonProperty("pendingLocalOid") String pendingLocalOid,
                @JsonProperty("remoteAccepted") Boolean remoteAccepted,
                @JsonProperty("requireMergedIntoHead") Boolean requireMergedIntoHead)
        {
            this.expectedRemoteOid = expectedRemoteOid;
            this.pendingLocalOid = pendingLocalOid;
            this.remoteAccepted = Boolean.TRUE.equals(remoteAccepted);
            this.requireMergedIntoHead = Boolean.TRUE.equals(requireMergedIntoHead);
        }

        @JsonProperty("expectedRemoteOid")
        public String expectedRemoteOid()
        {
            return expectedRemoteOid;
        }

        @JsonProperty("pendingLocalOid")
        public String pendingLocalOid()
        {
            return pendingLocalOid;
        }

        @JsonProperty("remoteAccepted")
        public boolean remoteAccepted()
        {
            return remoteAccepted;
        }

        @JsonProperty("requireMergedIntoHead")
        public boolean requireMergedIntoHead()
        {
            return requireMergedIntoHead;
        }
    }

    public record DropResult(RepositorySpec droppedSpec, boolean sharedKey) {}

    public static final class RepositoryLease
            implements AutoCloseable
    {
        private final LeasedRepository handle;
        private final ManagedPathLease managedPathLease;
        private final Git git;
        private final AtomicBoolean released = new AtomicBoolean(false);

        private RepositoryLease(LeasedRepository handle, ManagedPathLease managedPathLease)
        {
            this.handle = requireNonNull(handle, "handle is null");
            this.managedPathLease = managedPathLease;
            this.git = Git.wrap(handle.repository());
        }

        public Git git()
        {
            return git;
        }

        public Repository repository()
        {
            return handle.repository();
        }

        @Override
        public void close()
        {
            if (released.compareAndSet(false, true)) {
                try {
                    handle.release();
                }
                finally {
                    if (managedPathLease != null) {
                        managedPathLease.close();
                    }
                }
            }
        }
    }

    private final class ManagedPathLease
            implements AutoCloseable
    {
        private final Path managedDir;
        private final ManagedPathLeaseState state;
        private final boolean sharedLockHeld;
        private final AtomicBoolean released = new AtomicBoolean(false);

        private ManagedPathLease(Path managedDir, ManagedPathLeaseState state, boolean sharedLockHeld)
        {
            this.managedDir = managedDir;
            this.state = state;
            this.sharedLockHeld = sharedLockHeld;
        }

        @Override
        public void close()
        {
            if (released.compareAndSet(false, true)) {
                releaseManagedPath(managedDir, state, sharedLockHeld);
            }
        }
    }

    private static final class ManagedPathLeaseState
    {
        private final Path managedDir;
        private int activeCount;
        private int sharedLockCount;
        private boolean retired;
        private Runnable deferredDelete;
        private FileChannel sharedLockChannel;
        private FileLock sharedFileLock;

        private ManagedPathLeaseState(Path managedDir)
        {
            this.managedDir = managedDir;
        }

        synchronized boolean tryAcquire(boolean acquireSharedLock)
        {
            if (retired) {
                return false;
            }
            if (acquireSharedLock && sharedLockCount == 0) {
                acquireSharedOsLock();
            }
            activeCount++;
            if (acquireSharedLock) {
                sharedLockCount++;
            }
            return true;
        }

        synchronized boolean deferDeleteIfActive(Runnable deleteAction)
        {
            if (activeCount == 0) {
                retired = true;
                return false;
            }
            this.deferredDelete = deleteAction;
            return true;
        }

        synchronized Runnable release(boolean releaseSharedLock)
        {
            activeCount--;
            if (releaseSharedLock && sharedLockCount > 0) {
                sharedLockCount--;
                if (sharedLockCount == 0) {
                    releaseSharedOsLock();
                }
            }
            if (activeCount > 0) {
                return null;
            }
            releaseSharedOsLock();
            if (deferredDelete != null) {
                retired = true;
                Runnable action = deferredDelete;
                deferredDelete = null;
                return action;
            }
            return null;
        }

        synchronized boolean retireIfInactive()
        {
            if (activeCount == 0 && deferredDelete == null) {
                retired = true;
                return true;
            }
            return false;
        }

        private void acquireSharedOsLock()
        {
            Path readLockFile = RepositoryRegistry.managedReadLockFile(managedDir);
            try {
                if (Files.isSymbolicLink(readLockFile)) {
                    throw new TrinoException(GIT_OPEN_ERROR, "Managed repository read lock must not be a symbolic link");
                }
                Path parent = readLockFile.getParent();
                if (parent == null || !Files.isDirectory(parent, NOFOLLOW_LINKS)) {
                    return;
                }
                boolean isPosix = readLockFile.getFileSystem().supportedFileAttributeViews().contains("posix");
                FileChannel channel = isPosix
                        ? FileChannel.open(readLockFile, Set.of(CREATE, READ, WRITE), PosixFilePermissions.asFileAttribute(LOCK_FILE_PERMISSIONS))
                        : FileChannel.open(readLockFile, CREATE, READ, WRITE);
                try {
                    FileLock lock = channel.lock(0L, Long.MAX_VALUE, true);
                    this.sharedLockChannel = channel;
                    this.sharedFileLock = lock;
                }
                catch (Throwable t) {
                    channel.close();
                    throw t;
                }
            }
            catch (IOException e) {
                throw new TrinoException(GIT_OPEN_ERROR, "Failed to acquire shared reader lock for managed repository", e);
            }
        }

        private void releaseSharedOsLock()
        {
            try {
                if (sharedFileLock != null && sharedFileLock.isValid()) {
                    sharedFileLock.release();
                }
            }
            catch (IOException e) {
                log.debug(e, "Failed to release shared reader lock for %s", managedDir);
            }
            finally {
                sharedFileLock = null;
                if (sharedLockChannel != null) {
                    try {
                        sharedLockChannel.close();
                    }
                    catch (IOException e) {
                        log.debug(e, "Failed to close shared reader lock channel for %s", managedDir);
                    }
                    finally {
                        sharedLockChannel = null;
                    }
                }
            }
        }
    }

    private static final class LeasedRepository
    {
        private final Repository repository;
        private final AtomicInteger activeLeases = new AtomicInteger(0);
        private final AtomicBoolean retired = new AtomicBoolean(false);
        private final AtomicBoolean closed = new AtomicBoolean(false);

        private LeasedRepository(Repository repository)
        {
            this.repository = requireNonNull(repository, "repository is null");
        }

        Repository repository()
        {
            return repository;
        }

        boolean isRetired()
        {
            return retired.get();
        }

        boolean tryAcquire()
        {
            while (true) {
                if (retired.get()) {
                    return false;
                }
                int current = activeLeases.get();
                if (activeLeases.compareAndSet(current, current + 1)) {
                    if (retired.get()) {
                        release();
                        return false;
                    }
                    return true;
                }
            }
        }

        void release()
        {
            if (activeLeases.decrementAndGet() == 0 && retired.get()) {
                closeNow();
            }
        }

        void retire()
        {
            if (retired.compareAndSet(false, true) && activeLeases.get() == 0) {
                closeNow();
            }
        }

        private void closeNow()
        {
            if (closed.compareAndSet(false, true)) {
                repository.close();
            }
        }
    }

    static final class WriteContext
    {
        private final GitRepositoryManager manager;
        private final Repository publishedRepository;
        private final Repository stagingRepository;
        private final RepositorySpec spec;

        private WriteContext(
                GitRepositoryManager manager,
                Repository publishedRepository,
                Repository stagingRepository,
                RepositorySpec spec)
        {
            this.manager = manager;
            this.publishedRepository = publishedRepository;
            this.stagingRepository = stagingRepository;
            this.spec = spec;
        }

        Repository repository()
        {
            return publishedRepository;
        }

        Repository stagingRepository()
        {
            return stagingRepository;
        }

        RepositorySpec spec()
        {
            return spec;
        }

        Transport openPushTransport()
                throws IOException
        {
            return manager.openPushTransport(publishedRepository, stagingRepository, spec);
        }

        void syncPublishedRefsFromOrigin(List<String> nonDeletedRefs, List<String> deletedRefs, PersonIdent committer)
        {
            manager.syncPublishedRefsFromOrigin(publishedRepository, spec, nonDeletedRefs, deletedRefs, committer);
        }

        void invalidateFreshness()
        {
            manager.invalidateOpenRepositoryFreshness(spec.repositoryKey());
        }

        void fetchFromOrigin()
        {
            manager.fetchPublishedFromOrigin(publishedRepository, spec);
        }

        TrinoException translatePushError(Exception e)
        {
            return sanitizePushFailure(spec.url(), e);
        }

        Map<String, PendingRefState> readPendingRefs()
                throws IOException
        {
            return readPendingRefsFromDisk(stagingRepository);
        }

        void writePendingRefs(Map<String, PendingRefState> pending)
                throws IOException
        {
            writePendingRefsToDisk(stagingRepository, pending);
        }

        boolean hasStagingRefs()
                throws IOException
        {
            if (stagingRepository == publishedRepository) {
                return false;
            }
            return !stagingRepository.getRefDatabase().getRefsByPrefix(GitWriteGuard.PENDING_REF_PREFIX).isEmpty();
        }
    }

    record RepositoryCapabilities(Optional<String> effectiveFilter, boolean shallow) {}

    private record TransportFactoryKey(String registrationId, String credentialsFingerprint) {}

    private record WindowCacheSettings(long packCacheBytes, int deltaBaseCacheBytes, int packWindowBytes) {}

    private record LocalRevisionState(OptionalLong fingerprint, long revision) {}

    private record RepositoryRuntimeState(Optional<Instant> lastFetchTime, Optional<String> lastError)
    {
        private static final RepositoryRuntimeState EMPTY = new RepositoryRuntimeState(Optional.empty(), Optional.empty());
    }

    private record OpenRepository(LeasedRepository handle, long fetchedNanos, long refreshGeneration)
    {
        Repository repository()
        {
            return handle.repository();
        }

        OpenRepository withFetch(long newFetchedNanos, long newRefreshGeneration)
        {
            return new OpenRepository(handle, newFetchedNanos, newRefreshGeneration);
        }

        boolean satisfiesPinnedRequirements(Snapshot snapshot, Optional<List<String>> requiredObjectIds)
        {
            if (requiredObjectIds.isPresent() && !hasObjects(requiredObjectIds.orElseThrow())) {
                return false;
            }
            return snapshot.refs().isEmpty() || hasPinnedCommits(snapshot);
        }

        boolean isFresh(long fetchIntervalNanos, Snapshot snapshot, Optional<List<String>> requiredObjectIds)
        {
            if (requiredObjectIds.isPresent() || snapshot.refs().isPresent()) {
                return satisfiesPinnedRequirements(snapshot, requiredObjectIds);
            }
            return fetchedNanos != 0L
                    && fetchIntervalNanos > 0
                    && System.nanoTime() - fetchedNanos < fetchIntervalNanos
                    && refreshGeneration >= snapshot.refreshGeneration();
        }

        private boolean hasPinnedCommits(Snapshot snapshot)
        {
            if (snapshot.refs().isEmpty()) {
                return true;
            }
            return hasObjects(snapshot.refs().orElseThrow().values());
        }

        private boolean hasObjects(Iterable<String> objectIds)
        {
            try {
                for (String id : objectIds) {
                    if (!handle.repository().getObjectDatabase().has(ObjectId.fromString(id))) {
                        return false;
                    }
                }
            }
            catch (IOException | IllegalArgumentException _) {
                // fetch again, and fail when reading the repository if it's broken
                return false;
            }
            return true;
        }
    }
}
