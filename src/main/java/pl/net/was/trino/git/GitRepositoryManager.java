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
import com.google.common.hash.Hashing;
import com.google.common.io.InsecureRecursiveDeleteException;
import com.google.common.util.concurrent.Striped;
import com.google.inject.Inject;
import io.airlift.log.Logger;
import io.trino.spi.TrinoException;
import jakarta.annotation.PreDestroy;
import org.eclipse.jgit.api.FetchCommand;
import org.eclipse.jgit.api.Git;
import org.eclipse.jgit.api.TransportConfigCallback;
import org.eclipse.jgit.api.errors.GitAPIException;
import org.eclipse.jgit.errors.NoRemoteRepositoryException;
import org.eclipse.jgit.errors.PackProtocolException;
import org.eclipse.jgit.errors.TransportException;
import org.eclipse.jgit.lib.Config;
import org.eclipse.jgit.lib.ObjectId;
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
import org.eclipse.jgit.transport.RefSpec;
import org.eclipse.jgit.transport.RemoteConfig;
import org.eclipse.jgit.transport.SshTransport;
import org.eclipse.jgit.transport.TagOpt;
import org.eclipse.jgit.transport.TrackingRefUpdate;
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
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermission;
import java.nio.file.attribute.PosixFilePermissions;
import java.nio.file.attribute.UserPrincipal;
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
import static java.lang.Math.toIntExact;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.nio.file.LinkOption.NOFOLLOW_LINKS;
import static java.nio.file.StandardCopyOption.ATOMIC_MOVE;
import static java.nio.file.StandardOpenOption.CREATE;
import static java.nio.file.StandardOpenOption.WRITE;
import static java.util.Locale.ENGLISH;
import static java.util.UUID.randomUUID;
import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.eclipse.jgit.lib.ConfigConstants.CONFIG_FETCH_SECTION;
import static org.eclipse.jgit.lib.ConfigConstants.CONFIG_KEY_AUTOGC;
import static org.eclipse.jgit.lib.Constants.HEAD;
import static pl.net.was.trino.git.GitConfig.sanitizeUrl;
import static pl.net.was.trino.git.GitErrorCode.GIT_AUTHENTICATION_ERROR;
import static pl.net.was.trino.git.GitErrorCode.GIT_CLONE_ERROR;
import static pl.net.was.trino.git.GitErrorCode.GIT_FETCH_ERROR;
import static pl.net.was.trino.git.GitErrorCode.GIT_OPEN_ERROR;
import static pl.net.was.trino.git.GitErrorCode.GIT_READ_ERROR;
import static pl.net.was.trino.git.GitErrorCode.GIT_REPOSITORY_NOT_FOUND;

public class GitRepositoryManager
{
    private static final Logger log = Logger.get(GitRepositoryManager.class);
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
    private static final Striped<Lock> LOCKS = Striped.lock(64);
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

    private final Map<String, RepositorySpec> repositorySpecs;
    private final Map<String, UsernamePasswordCredentialsProvider> credentialsProviders;
    private final Map<String, GitHttpConnectionFactory> httpConnectionFactories;
    private final ConcurrentMap<String, SshdSessionFactory> sshSessionFactories = new ConcurrentHashMap<>();
    private final Path cacheDirectory;
    private final int timeoutSeconds;
    private final ConcurrentMap<String, OpenRepository> openRepositories = new ConcurrentHashMap<>();
    private final ConcurrentMap<String, RepositoryRuntimeState> runtimeStates = new ConcurrentHashMap<>();
    private final ConcurrentMap<String, LocalRevisionState> localRevisions = new ConcurrentHashMap<>();
    private final ReadWriteLock lifecycleLock = new ReentrantReadWriteLock();
    private volatile boolean closed;

    @Inject
    public GitRepositoryManager(GitConfig config)
    {
        isolateFromHostGitConfig();
        configureWindowCache(config);
        this.repositorySpecs = ImmutableMap.copyOf(config.getRepositorySpecs());
        this.cacheDirectory = config.getCacheDirectory().toPath().toAbsolutePath().normalize();
        this.timeoutSeconds = toIntExact(config.getTimeout().roundTo(SECONDS));

        // key transport factories by schema name so distinct schemas cannot overwrite each other's settings
        ImmutableMap.Builder<String, UsernamePasswordCredentialsProvider> providers = ImmutableMap.builder();
        ImmutableMap.Builder<String, GitHttpConnectionFactory> httpFactories = ImmutableMap.builder();
        for (Map.Entry<String, RepositorySpec> entry : repositorySpecs.entrySet()) {
            String schemaName = entry.getKey();
            RepositoryCredentials credentials = entry.getValue().credentials();
            credentials.username().ifPresent(username ->
                    providers.put(schemaName, new UsernamePasswordCredentialsProvider(username, credentials.password().orElse(""))));
            if (credentials.hasHttpTransportCustomization()) {
                httpFactories.put(schemaName, new GitHttpConnectionFactory(credentials));
            }
        }
        this.credentialsProviders = providers.buildOrThrow();
        this.httpConnectionFactories = httpFactories.buildOrThrow();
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
            openRepositories.values().forEach(openRepository -> openRepository.repository().close());
            openRepositories.clear();
            localRevisions.clear();
            credentialsProviders.values().forEach(UsernamePasswordCredentialsProvider::clear);
            sshSessionFactories.values().forEach(SshdSessionFactory::close);
            sshSessionFactories.clear();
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
        return repositorySpecs.keySet();
    }

    public String getRepositoryKey(String schemaName)
    {
        return getSpec(schemaName).repositoryKey();
    }

    public RepositorySpec getRepositorySpec(String schemaName)
    {
        return getSpec(schemaName);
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
            OpenRepository cached = openRepositories.get(key);
            if (cached == null) {
                return 0L;
            }
            if (spec.mode() == RepositoryMode.LOCAL_DIRECT) {
                OptionalLong fingerprint = computeLocalRefsFingerprint(cached.repository());
                LocalRevisionState updated = localRevisions.compute(key, (_, previous) -> {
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
        OpenRepository cached = openRepositories.get(spec.repositoryKey());
        return cached != null && cached.isFresh(fetchIntervalNanos(spec), Snapshot.latest(refreshGeneration), Optional.empty());
    }

    public RepositoryStatus getRepositoryStatus(String schemaName, long refreshGeneration)
    {
        lifecycleLock.readLock().lock();
        try {
            RepositorySpec spec = getSpec(schemaName);
            String key = spec.repositoryKey();
            RepositoryRuntimeState state = runtimeStates.getOrDefault(key, RepositoryRuntimeState.EMPTY);
            OpenRepository openRepository = openRepositories.get(key);

            RepositoryStatus.Builder builder = RepositoryStatus.builder(schemaName, sanitizeUrl(spec.url()), spec.mode())
                    .setWritable(spec.writable())
                    .setLastFetchTime(state.lastFetchTime())
                    .setRefreshGeneration(refreshGeneration)
                    .setLastError(state.lastError());

            if (openRepository != null) {
                Optional<String> refError = populateLiveRefStats(builder, openRepository.repository());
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
        lifecycleLock.readLock().lock();
        try {
            checkNotClosed();
            RepositorySpec spec = getSpec(schemaName);
            if (spec.mode() == RepositoryMode.LOCAL_DIRECT) {
                OpenRepository openRepository = openLocalDirect(spec);
                return captureSnapshot(openRepository.repository(), refreshGeneration);
            }
            Snapshot target = Snapshot.latest(refreshGeneration);
            Path localPath = resolveLocalPath(spec);
            Lock lock = LOCKS.get(localPath);
            long lockStartNanos = System.nanoTime();
            lockInterruptibly(lock);
            try (FileChannel channel = openLockFile(localPath.resolveSibling(localPath.getFileName() + ".lock"));
                    FileLock _ = channel.lock()) {
                logLockWait(spec.url(), lockStartNanos);
                OpenRepository openRepository = ensureOpenAndFresh(localPath, spec, target, Optional.empty());
                return captureSnapshot(openRepository.repository(), refreshGeneration);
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

    /**
     * Returns the repository, cloning it first if necessary, and fetching new commits if the last fetch was more
     * than git.fetch-interval ago, or a refresh was requested since. The repository is shared, so closing the
     * returned object doesn't close it.
     */
    public Git getRepository(String schemaName, Snapshot snapshot)
    {
        return getRepository(schemaName, snapshot, Optional.empty());
    }

    public Git getRepository(String schemaName, Snapshot snapshot, Optional<List<String>> requiredObjectIds)
    {
        lifecycleLock.readLock().lock();
        try {
            checkNotClosed();
            RepositorySpec spec = getSpec(schemaName);
            if (spec.mode() == RepositoryMode.LOCAL_DIRECT) {
                OpenRepository openRepository = openLocalDirect(spec);
                validateRequiredObjects(spec, openRepository, snapshot, requiredObjectIds);
                recordSuccess(spec, false);
                return Git.wrap(openRepository.repository());
            }
            String key = spec.repositoryKey();
            OpenRepository cached = openRepositories.get(key);
            if (cached != null && cached.isFresh(fetchIntervalNanos(spec), snapshot, requiredObjectIds)) {
                return Git.wrap(cached.repository());
            }
            Path localPath = resolveLocalPath(spec);
            // the file lock is held by the whole JVM, so threads must also be synchronized
            Lock lock = LOCKS.get(localPath);
            long lockStartNanos = System.nanoTime();
            lockInterruptibly(lock);
            try (FileChannel channel = openLockFile(localPath.resolveSibling(localPath.getFileName() + ".lock"));
                    FileLock _ = channel.lock()) {
                logLockWait(spec.url(), lockStartNanos);
                OpenRepository openRepository = ensureOpenAndFresh(localPath, spec, snapshot, requiredObjectIds);
                return Git.wrap(openRepository.repository());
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

    private OpenRepository openLocalDirect(RepositorySpec spec)
    {
        String key = spec.repositoryKey();
        OpenRepository cached = openRepositories.get(key);
        if (cached != null) {
            try {
                // revalidate path availability so a vanished or replaced local_direct repository does not silently return zero rows
                Path currentGitDir = resolveLocalDirectGitDir(spec);
                if (cached.repository().getDirectory() != null
                        && currentGitDir.equals(cached.repository().getDirectory().toPath().toAbsolutePath().normalize())) {
                    return cached;
                }
            }
            catch (TrinoException e) {
                evictLocalDirect(key, cached);
                throw e;
            }
            evictLocalDirect(key, cached);
        }
        Lock lock = LOCKS.get(key);
        long lockStartNanos = System.nanoTime();
        lockInterruptibly(lock);
        try {
            cached = openRepositories.get(key);
            if (cached != null) {
                Path currentGitDir = resolveLocalDirectGitDir(spec);
                if (cached.repository().getDirectory() != null
                        && currentGitDir.equals(cached.repository().getDirectory().toPath().toAbsolutePath().normalize())) {
                    return cached;
                }
                openRepositories.remove(key, cached);
                bumpLocalRevisionOnEviction(key);
                cached.repository().close();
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
            OpenRepository opened = new OpenRepository(repository, System.nanoTime(), 0L);
            openRepositories.put(key, opened);
            recordSuccess(spec, false);
            log.info("Opened local repository %s directly at %s", sanitizeUrl(spec.url()), gitDir);
            return opened;
        }
        finally {
            lock.unlock();
        }
    }

    private void evictLocalDirect(String key, OpenRepository stale)
    {
        Lock lock = LOCKS.get(key);
        lockInterruptibly(lock);
        try {
            if (openRepositories.remove(key, stale)) {
                bumpLocalRevisionOnEviction(key);
                stale.repository().close();
            }
        }
        finally {
            lock.unlock();
        }
    }

    private void bumpLocalRevisionOnEviction(String key)
    {
        // preserve monotonic revisions across eviction so a replacement repo cannot inherit stale statistics
        localRevisions.computeIfPresent(key, (_, previous) -> new LocalRevisionState(OptionalLong.empty(), previous.revision() + 1L));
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

    private OpenRepository ensureOpenAndFresh(Path localPath, RepositorySpec spec, Snapshot snapshot, Optional<List<String>> requiredObjectIds)
            throws IOException
    {
        String key = spec.repositoryKey();
        OpenRepository openRepository = openRepositories.get(key);
        if (openRepository != null) {
            // another thread could have fetched it while this one was waiting for the lock
            if (!openRepository.isFresh(fetchIntervalNanos(spec), snapshot, requiredObjectIds)) {
                fetchExisting(Git.wrap(openRepository.repository()), spec);
                long fetchedNanos = System.nanoTime();
                long generation = Math.max(openRepository.refreshGeneration(), snapshot.refreshGeneration());
                openRepository = new OpenRepository(openRepository.repository(), fetchedNanos, generation);
                recordSuccess(spec, true);
            }
        }
        else {
            openRepository = openOrClone(localPath, spec, snapshot, requiredObjectIds);
        }
        openRepositories.put(key, openRepository);
        validateRequiredObjects(spec, openRepository, snapshot, requiredObjectIds);
        return openRepository;
    }

    private void validateRequiredObjects(RepositorySpec spec, OpenRepository openRepository, Snapshot snapshot, Optional<List<String>> requiredObjectIds)
    {
        if (snapshot.refs().isPresent() && !openRepository.hasPinnedCommits(snapshot)) {
            throw recordError(spec, new TrinoException(GIT_FETCH_ERROR, "Pinned commits for %s are not available after fetch".formatted(sanitizeUrl(spec.url()))));
        }
        if (requiredObjectIds.isPresent() && !openRepository.hasObjects(requiredObjectIds.orElseThrow())) {
            throw recordError(spec, new TrinoException(GIT_FETCH_ERROR, "Pinned commits for %s are not available after fetch".formatted(sanitizeUrl(spec.url()))));
        }
    }

    private static Snapshot captureSnapshot(Repository repository, long refreshGeneration)
    {
        ImmutableMap.Builder<String, String> refs = ImmutableMap.builder();
        Map<String, String> symbolicTargets = new LinkedHashMap<>();
        try {
            for (Ref ref : repository.getRefDatabase().getRefs()) {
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
        RepositorySpec spec = repositorySpecs.get(schemaName);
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
                OpenRepository candidate = new OpenRepository(repo.getRepository(), 0L, 0L);
                boolean needsFetch = !(requiredObjectIds.isPresent() && candidate.hasObjects(requiredObjectIds.orElseThrow()))
                        && !(requiredObjectIds.isEmpty() && snapshot.refs().isPresent() && candidate.hasPinnedCommits(snapshot));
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
                return new OpenRepository(repo.getRepository(), System.nanoTime(), snapshot.refreshGeneration());
            }
            // a clone that was interrupted, or made from another URL
            log.warn("Replacing invalid or mismatched cached repository at %s for %s", localPath, safeUrl);
            deleteDirectory(localPath);
        }
        long startNanos = System.nanoTime();
        log.info("Cloning repository %s into %s", safeUrl, localPath);
        Path temporaryPath = localPath.resolveSibling(localPath.getFileName() + ".tmp-" + randomUUID());
        try {
            // fetch only configured refspecs (branches and tags by default)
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
            throw recordError(spec, e);
        }
        catch (GitAPIException | URISyntaxException e) {
            throw recordError(spec, repositoryError(url, GIT_CLONE_ERROR, "clone", e));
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
        return new OpenRepository(cloned.getRepository(), System.nanoTime(), snapshot.refreshGeneration());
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
            boolean configChanged = false;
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
            for (String key : List.of("sslVerify", "proxy", "extraHeader", "cookieFile", "saveCookies")) {
                if (config.getString("http", null, key) != null) {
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
        for (TrackingRefUpdate update : result.getTrackingRefUpdates()) {
            if (!SUCCESSFUL_REF_UPDATES.contains(update.getResult())) {
                throw new TrinoException(GIT_FETCH_ERROR, "Failed to update %s: %s".formatted(update.getLocalName(), update.getResult()));
            }
        }
        updateHead(repo, result);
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
        UsernamePasswordCredentialsProvider credentialsProvider = credentialsProviders.get(spec.schemaName());
        if (credentialsProvider != null) {
            fetch.setCredentialsProvider(new HostScopedCredentialsProvider(spec.url(), credentialsProvider));
        }
        fetch.setTransportConfigCallback(createTransportConfigCallback(spec));
        return fetch.call();
    }

    private TransportConfigCallback createTransportConfigCallback(RepositorySpec spec)
    {
        GitHttpConnectionFactory httpFactory = httpConnectionFactories.get(spec.schemaName());
        Optional<FilterSpec> filterSpec = spec.filter().map(GitRepositoryManager::parseFilterSpec);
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

    private SshdSessionFactory getSshSessionFactory(RepositorySpec spec)
    {
        return sshSessionFactories.computeIfAbsent(spec.schemaName(), _ -> {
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
        runtimeStates.compute(spec.repositoryKey(), (_, previous) -> new RepositoryRuntimeState(
                fetched ? Optional.of(Instant.now()) : (previous == null ? Optional.empty() : previous.lastFetchTime()),
                Optional.empty()));
    }

    private TrinoException recordError(RepositorySpec spec, TrinoException error)
    {
        runtimeStates.compute(spec.repositoryKey(), (_, previous) -> new RepositoryRuntimeState(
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
            Optional<String> headRef = Optional.empty();
            Optional<String> headCommitId = Optional.empty();
            for (Ref ref : refs) {
                String name = ref.getName();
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
                    .setRefCount(OptionalLong.of(refs.size()));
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

    record RepositoryCapabilities(Optional<String> effectiveFilter, boolean shallow) {}

    private record WindowCacheSettings(long packCacheBytes, int deltaBaseCacheBytes, int packWindowBytes) {}

    private record LocalRevisionState(OptionalLong fingerprint, long revision) {}

    private record RepositoryRuntimeState(Optional<Instant> lastFetchTime, Optional<String> lastError)
    {
        private static final RepositoryRuntimeState EMPTY = new RepositoryRuntimeState(Optional.empty(), Optional.empty());
    }

    private record OpenRepository(Repository repository, long fetchedNanos, long refreshGeneration)
    {
        boolean isFresh(long fetchIntervalNanos, Snapshot snapshot, Optional<List<String>> requiredObjectIds)
        {
            if (requiredObjectIds.isPresent()) {
                // commit-chunked splits only need their own commit ids to exist locally, avoiding O(refs) checks
                return hasObjects(requiredObjectIds.orElseThrow());
            }
            if (snapshot.refs().isPresent()) {
                // a pinned snapshot already specifies exact object ids; avoid redundant network fetches when they are local
                return hasPinnedCommits(snapshot);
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
                    if (!repository.getObjectDatabase().has(ObjectId.fromString(id))) {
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
