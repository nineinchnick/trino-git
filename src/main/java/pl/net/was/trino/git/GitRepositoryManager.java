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
import org.eclipse.jgit.api.errors.GitAPIException;
import org.eclipse.jgit.errors.NoRemoteRepositoryException;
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
import org.eclipse.jgit.transport.RefSpec;
import org.eclipse.jgit.transport.RemoteConfig;
import org.eclipse.jgit.transport.TagOpt;
import org.eclipse.jgit.transport.TrackingRefUpdate;
import org.eclipse.jgit.transport.URIish;
import org.eclipse.jgit.transport.UsernamePasswordCredentialsProvider;
import org.eclipse.jgit.util.FS;
import org.eclipse.jgit.util.SystemReader;

import java.io.IOException;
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
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Throwables.getCausalChain;
import static com.google.common.base.Throwables.getRootCause;
import static com.google.common.io.MoreFiles.deleteRecursively;
import static com.google.common.io.RecursiveDeleteOption.ALLOW_INSECURE;
import static java.lang.Math.toIntExact;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.nio.file.LinkOption.NOFOLLOW_LINKS;
import static java.nio.file.StandardCopyOption.ATOMIC_MOVE;
import static java.nio.file.StandardOpenOption.CREATE;
import static java.nio.file.StandardOpenOption.WRITE;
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
    private static final Set<RefUpdate.Result> FAILED_REF_UPDATES = EnumSet.of(
            RefUpdate.Result.LOCK_FAILURE,
            RefUpdate.Result.IO_FAILURE,
            RefUpdate.Result.REJECTED_MISSING_OBJECT,
            RefUpdate.Result.REJECTED_OTHER_REASON);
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
            "401 Unauthorized",
            "403 Forbidden");
    private static final List<RefSpec> REF_SPECS = List.of(
            new RefSpec("+refs/heads/*:refs/heads/*"),
            new RefSpec("+refs/tags/*:refs/tags/*"));
    // explicitly requesting HEAD ensures protocol v2 advertises HEAD updates and fetches detached HEAD commits
    private static final List<RefSpec> REF_SPECS_WITH_HEAD = List.of(
            new RefSpec("+refs/heads/*:refs/heads/*"),
            new RefSpec("+refs/tags/*:refs/tags/*"),
            new RefSpec("HEAD"));

    private final Map<String, URI> repositories;
    private final Optional<UsernamePasswordCredentialsProvider> credentialsProvider;
    private final Path cacheDirectory;
    private final long fetchIntervalNanos;
    private final int timeoutSeconds;
    private final ConcurrentMap<Path, OpenRepository> openRepositories = new ConcurrentHashMap<>();
    private final ReadWriteLock lifecycleLock = new ReentrantReadWriteLock();
    private volatile boolean closed;

    @Inject
    public GitRepositoryManager(GitConfig config)
    {
        isolateFromHostGitConfig();
        configureWindowCache(config);
        this.repositories = ImmutableMap.copyOf(config.getAllRepositories());
        this.cacheDirectory = config.getCacheDirectory().toPath().toAbsolutePath().normalize();
        this.credentialsProvider = config.getUsername()
                .map(username -> new UsernamePasswordCredentialsProvider(username, config.getPassword().orElse("")));
        this.fetchIntervalNanos = config.getFetchInterval().roundTo(NANOSECONDS);
        this.timeoutSeconds = toIntExact(config.getTimeout().roundTo(SECONDS));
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
            credentialsProvider.ifPresent(UsernamePasswordCredentialsProvider::clear);
        }
        finally {
            lifecycleLock.writeLock().unlock();
        }
    }

    public static String repositoryKey(URI url)
    {
        return Hashing.sha256().hashString(url.toString(), UTF_8).toString();
    }

    public String getRepositoryKey(String schemaName)
    {
        URI url = repositories.get(schemaName);
        checkArgument(url != null, "Unknown repository: %s", schemaName);
        return repositoryKey(url);
    }

    public long getRepositoryRevision(String schemaName)
    {
        URI url = repositories.get(schemaName);
        checkArgument(url != null, "Unknown repository: %s", schemaName);
        Path localPath = cacheDirectory.resolve(repositoryKey(url));
        OpenRepository cached = openRepositories.get(localPath);
        return cached != null ? cached.fetchedNanos() : 0L;
    }

    public boolean isFreshForLatest(String schemaName, long refreshGeneration)
    {
        URI url = repositories.get(schemaName);
        checkArgument(url != null, "Unknown repository: %s", schemaName);
        Path localPath = cacheDirectory.resolve(repositoryKey(url));
        OpenRepository cached = openRepositories.get(localPath);
        return cached != null && cached.isFresh(fetchIntervalNanos, Snapshot.latest(refreshGeneration), Optional.empty());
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
            URI url = repositories.get(schemaName);
            checkArgument(url != null, "Unknown repository: %s", schemaName);
            Snapshot target = Snapshot.latest(refreshGeneration);
            Path localPath = resolveLocalPath(url);
            Lock lock = LOCKS.get(localPath);
            long lockStartNanos = System.nanoTime();
            lockInterruptibly(lock);
            try (FileChannel channel = openLockFile(localPath.resolveSibling(localPath.getFileName() + ".lock"));
                    FileLock _ = channel.lock()) {
                logLockWait(url, lockStartNanos);
                OpenRepository openRepository = ensureOpenAndFresh(localPath, url, target, Optional.empty());
                return captureSnapshot(openRepository.repository(), refreshGeneration);
            }
            catch (IOException e) {
                throw new TrinoException(GIT_OPEN_ERROR, "Failed to lock the repository", e);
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
            URI url = repositories.get(schemaName);
            checkArgument(url != null, "Unknown repository: %s", schemaName);
            Path localPath = cacheDirectory.resolve(Hashing.sha256().hashString(url.toString(), UTF_8).toString());
            OpenRepository cached = openRepositories.get(localPath);
            if (cached != null && cached.isFresh(fetchIntervalNanos, snapshot, requiredObjectIds)) {
                return Git.wrap(cached.repository());
            }
            localPath = resolveLocalPath(url);
            // the file lock is held by the whole JVM, so threads must also be synchronized
            Lock lock = LOCKS.get(localPath);
            long lockStartNanos = System.nanoTime();
            lockInterruptibly(lock);
            try (FileChannel channel = openLockFile(localPath.resolveSibling(localPath.getFileName() + ".lock"));
                    FileLock _ = channel.lock()) {
                logLockWait(url, lockStartNanos);
                OpenRepository openRepository = ensureOpenAndFresh(localPath, url, snapshot, requiredObjectIds);
                return Git.wrap(openRepository.repository());
            }
            catch (IOException e) {
                throw new TrinoException(GIT_OPEN_ERROR, "Failed to lock the repository", e);
            }
            finally {
                lock.unlock();
            }
        }
        finally {
            lifecycleLock.readLock().unlock();
        }
    }

    private OpenRepository ensureOpenAndFresh(Path localPath, URI url, Snapshot snapshot, Optional<List<String>> requiredObjectIds)
            throws IOException
    {
        OpenRepository openRepository = openRepositories.get(localPath);
        if (openRepository != null) {
            // another thread could have fetched it while this one was waiting for the lock
            if (!openRepository.isFresh(fetchIntervalNanos, snapshot, requiredObjectIds)) {
                fetchExisting(Git.wrap(openRepository.repository()), url);
                long fetchedNanos = System.nanoTime();
                long generation = Math.max(openRepository.refreshGeneration(), snapshot.refreshGeneration());
                openRepository = new OpenRepository(openRepository.repository(), fetchedNanos, generation);
            }
        }
        else {
            openRepository = openOrClone(localPath, url, snapshot, requiredObjectIds);
        }
        openRepositories.put(localPath, openRepository);
        if (snapshot.refs().isPresent() && !openRepository.hasPinnedCommits(snapshot)) {
            throw new TrinoException(GIT_FETCH_ERROR, "Pinned commits for %s are not available after fetch".formatted(sanitizeUrl(url)));
        }
        if (requiredObjectIds.isPresent() && !openRepository.hasObjects(requiredObjectIds.orElseThrow())) {
            throw new TrinoException(GIT_FETCH_ERROR, "Pinned commits for %s are not available after fetch".formatted(sanitizeUrl(url)));
        }
        return openRepository;
    }

    private static Snapshot captureSnapshot(Repository repository, long refreshGeneration)
    {
        ImmutableMap.Builder<String, String> refs = ImmutableMap.builder();
        Optional<String> headTarget = Optional.empty();
        try {
            for (Ref ref : repository.getRefDatabase().getRefs()) {
                if (ref.getName().equals(HEAD) && ref.isSymbolic()) {
                    headTarget = Optional.of(ref.getTarget().getName());
                }
                // symbolic refs to unborn branches, like HEAD in an empty repository, don't point to any object
                if (ref.getObjectId() != null) {
                    refs.put(ref.getName(), ref.getObjectId().getName());
                }
            }
        }
        catch (IOException e) {
            throw new TrinoException(GIT_READ_ERROR, "Failed to read refs", e);
        }
        return new Snapshot(refreshGeneration, Optional.of(refs.buildOrThrow()), headTarget);
    }

    private void checkNotClosed()
    {
        if (closed) {
            throw new TrinoException(GIT_OPEN_ERROR, "Repository manager is closed");
        }
    }

    private Path resolveLocalPath(URI url)
    {
        try {
            return getLocalPath(cacheDirectory, url).toAbsolutePath().normalize();
        }
        catch (IOException e) {
            throw new TrinoException(GIT_OPEN_ERROR, "Failed to create the directory for the repository: " + e.getMessage(), e);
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

    private OpenRepository openOrClone(Path localPath, URI url, Snapshot snapshot, Optional<List<String>> requiredObjectIds)
            throws IOException
    {
        String safeUrl = sanitizeUrl(url);
        if (Files.exists(localPath)) {
            Optional<Git> existing = openExisting(localPath, url);
            if (existing.isPresent()) {
                Git repo = existing.orElseThrow();
                OpenRepository candidate = new OpenRepository(repo.getRepository(), 0L, 0L);
                boolean needsFetch = !(requiredObjectIds.isPresent() && candidate.hasObjects(requiredObjectIds.orElseThrow()))
                        && !(requiredObjectIds.isEmpty() && snapshot.refs().isPresent() && candidate.hasPinnedCommits(snapshot));
                if (!needsFetch) {
                    log.debug("Reusing cached repository for %s without network fetch", safeUrl);
                    // disk-only reuse satisfies pinned reads without falsely marking the cache fresh for latest-ref queries
                    return candidate;
                }
                try {
                    fetchExisting(repo, url);
                }
                catch (RuntimeException e) {
                    repo.getRepository().close();
                    throw e;
                }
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
            // fetch only branches and tags, a mirror would also include refs like GitHub's refs/pull/*
            try (Git repo = Git.init().setBare(true).setDirectory(temporaryPath.toFile()).call()) {
                StoredConfig config = repo.getRepository().getConfig();
                RemoteConfig remote = new RemoteConfig(config, REMOTE);
                remote.addURI(new URIish(url.toString()));
                REF_SPECS.forEach(remote::addFetchRefSpec);
                remote.setTagOpt(TagOpt.NO_TAGS);
                remote.update(config);
                // JGit runs gc in the background after a fetch, which would race with moving the clone and with other fetches
                config.setBoolean(CONFIG_FETCH_SECTION, null, CONFIG_KEY_AUTOGC, false);
                config.setString("http", null, "followRedirects", "false");
                config.save();
                fetch(repo, url);
            }
            Files.move(temporaryPath, localPath, ATOMIC_MOVE);
        }
        catch (GitAPIException | URISyntaxException e) {
            throw repositoryError(url, GIT_CLONE_ERROR, "clone", e);
        }
        finally {
            if (Files.exists(temporaryPath, NOFOLLOW_LINKS)) {
                deleteDirectory(temporaryPath);
            }
        }
        log.info("Cloned repository %s in %d ms", safeUrl, NANOSECONDS.toMillis(System.nanoTime() - startNanos));
        Git cloned = openExisting(localPath, url)
                .orElseThrow(() -> new TrinoException(GIT_OPEN_ERROR, "Failed to open the cloned repository"));
        return new OpenRepository(cloned.getRepository(), System.nanoTime(), snapshot.refreshGeneration());
    }

    private static TrinoException repositoryError(URI url, GitErrorCode errorCode, String action, Exception e)
    {
        String safeUrl = sanitizeUrl(url);
        // JGit exceptions are often wrapped multiple times, and only the innermost one says what is wrong
        List<Throwable> causes = getCausalChain(e);
        if (causes.stream().anyMatch(NoRemoteRepositoryException.class::isInstance)) {
            return new TrinoException(GIT_REPOSITORY_NOT_FOUND, "Failed to %s %s: repository not found".formatted(action, safeUrl), e);
        }
        if (causes.stream().anyMatch(GitRepositoryManager::isAuthenticationError)) {
            return new TrinoException(
                    GIT_AUTHENTICATION_ERROR,
                    "Failed to %s %s: authentication failed, check git.username and git.password".formatted(action, safeUrl),
                    e);
        }
        Throwable rootCause = getRootCause(e);
        String reason = rootCause instanceof UnknownHostException ? "unknown host " + rootCause.getMessage() : rootCause.getMessage();
        return new TrinoException(errorCode, "Failed to %s %s: %s".formatted(action, safeUrl, reason), e);
    }

    private static boolean isAuthenticationError(Throwable throwable)
    {
        String message = throwable.getMessage();
        return throwable instanceof TransportException
                && message != null
                && AUTHENTICATION_ERRORS.stream().anyMatch(message::contains);
    }

    private void fetchExisting(Git repo, URI url)
    {
        long startNanos = System.nanoTime();
        try {
            fetch(repo, url);
            log.debug("Fetched repository %s in %d ms", sanitizeUrl(url), NANOSECONDS.toMillis(System.nanoTime() - startNanos));
        }
        catch (GitAPIException e) {
            throw repositoryError(url, GIT_FETCH_ERROR, "fetch", e);
        }
    }

    private Optional<Git> openExisting(Path localPath, URI url)
    {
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
            String configuredUrl = repository.getConfig().getString("remote", REMOTE, "url");
            if (!matchesRemoteUrl(url, configuredUrl)) {
                repository.close();
                return Optional.empty();
            }
            StoredConfig config = repository.getConfig();
            boolean configChanged = false;
            if (config.getBoolean(CONFIG_FETCH_SECTION, null, CONFIG_KEY_AUTOGC, true)) {
                config.setBoolean(CONFIG_FETCH_SECTION, null, CONFIG_KEY_AUTOGC, false);
                configChanged = true;
            }
            if (!"false".equals(config.getString("http", null, "followRedirects"))) {
                config.setString("http", null, "followRedirects", "false");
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

    private void fetch(Git repo, URI url)
            throws GitAPIException
    {
        FetchResult result;
        try {
            result = runFetch(repo, url, REF_SPECS_WITH_HEAD);
        }
        catch (GitAPIException e) {
            if (!isMissingRemoteHeadError(e)) {
                throw e;
            }
            result = runFetch(repo, url, REF_SPECS);
        }
        for (TrackingRefUpdate update : result.getTrackingRefUpdates()) {
            if (FAILED_REF_UPDATES.contains(update.getResult())) {
                throw new TrinoException(GIT_FETCH_ERROR, "Failed to update %s: %s".formatted(update.getLocalName(), update.getResult()));
            }
        }
        updateHead(repo, result);
    }

    private FetchResult runFetch(Git repo, URI url, List<RefSpec> refSpecs)
            throws GitAPIException
    {
        FetchCommand fetch = repo.fetch()
                .setTimeout(timeoutSeconds)
                .setRemote(REMOTE)
                .setRefSpecs(refSpecs)
                .setTagOpt(TagOpt.NO_TAGS)
                .setRemoveDeletedRefs(true)
                .setCheckFetchedObjects(true);
        credentialsProvider.map(provider -> new HostScopedCredentialsProvider(url, provider))
                .ifPresent(fetch::setCredentialsProvider);
        return fetch.call();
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
                    if (FAILED_REF_UPDATES.contains(update)) {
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
                    if (FAILED_REF_UPDATES.contains(update)) {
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
            if (FAILED_REF_UPDATES.contains(update)) {
                throw new TrinoException(GIT_FETCH_ERROR, "Failed to update HEAD: " + update);
            }
        }
        catch (IOException e) {
            throw new TrinoException(GIT_FETCH_ERROR, "Failed to update HEAD", e);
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
            throw new IOException("Cache directory %s must be a real directory, not a symbolic link".formatted(cacheDirectory));
        }
        UserPrincipal currentUser = cacheDirectory.getFileSystem().getUserPrincipalLookupService().lookupPrincipalByName(System.getProperty("user.name"));
        if (!Files.getOwner(cacheDirectory, NOFOLLOW_LINKS).equals(currentUser)) {
            throw new IOException("Cache directory %s is not owned by the current user".formatted(cacheDirectory));
        }
        if (isPosix && !OWNER_ONLY.containsAll(Files.getPosixFilePermissions(cacheDirectory, NOFOLLOW_LINKS))) {
            throw new IOException("Cache directory %s must be accessible only by its owner".formatted(cacheDirectory));
        }
    }

    private static FileChannel openLockFile(Path lockFile)
            throws IOException
    {
        if (Files.isSymbolicLink(lockFile)) {
            throw new IOException("Lock file %s must not be a symbolic link".formatted(lockFile));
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

    private record WindowCacheSettings(long packCacheBytes, int deltaBaseCacheBytes, int packWindowBytes) {}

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
