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
import com.fasterxml.jackson.core.StreamReadFeature;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.hash.Hashing;
import com.google.common.io.InsecureRecursiveDeleteException;
import com.google.common.util.concurrent.Striped;
import com.google.inject.Inject;
import io.airlift.json.JsonMapperProvider;
import io.airlift.log.Logger;
import io.airlift.units.Duration;
import io.trino.spi.TrinoException;
import io.trino.spi.catalog.CatalogName;
import io.trino.spi.connector.SchemaNotFoundException;
import org.eclipse.jgit.api.Git;
import org.eclipse.jgit.api.errors.GitAPIException;

import java.io.IOException;
import java.net.URI;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermission;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.Predicate;

import static com.google.common.io.MoreFiles.deleteRecursively;
import static com.google.common.io.RecursiveDeleteOption.ALLOW_INSECURE;
import static io.trino.spi.StandardErrorCode.ALREADY_EXISTS;
import static io.trino.spi.StandardErrorCode.INVALID_ARGUMENTS;
import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static io.trino.spi.StandardErrorCode.SCHEMA_NOT_EMPTY;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.nio.file.LinkOption.NOFOLLOW_LINKS;
import static java.nio.file.StandardCopyOption.ATOMIC_MOVE;
import static java.nio.file.StandardCopyOption.REPLACE_EXISTING;
import static java.nio.file.StandardOpenOption.CREATE;
import static java.nio.file.StandardOpenOption.WRITE;
import static java.util.Objects.requireNonNull;
import static java.util.UUID.randomUUID;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static org.eclipse.jgit.lib.Constants.HEAD;
import static org.eclipse.jgit.lib.Constants.R_HEADS;
import static pl.net.was.trino.git.GitErrorCode.GIT_CONFLICT;
import static pl.net.was.trino.git.GitErrorCode.GIT_OPEN_ERROR;
import static pl.net.was.trino.git.GitErrorCode.GIT_REPOSITORY_NOT_FOUND;
import static pl.net.was.trino.git.GitErrorCode.GIT_WRITE_DISABLED;

/**
 * Manages static repository schemas from catalog configuration alongside dynamically created schemas
 * persisted atomically per catalog.
 *
 * <p>Lock ordering invariant: whenever both {@link GitRepositoryManager} lifecycle lock and this
 * registry's lock are held, the manager lifecycle lock MUST be acquired first.
 */
public class RepositoryRegistry
{
    private static final Logger log = Logger.get(RepositoryRegistry.class);
    private static final JsonMapper STRICT_MAPPER = new JsonMapperProvider().get().rebuild()
            .enable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
            .enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
            .build();
    private static final String DEFAULT_REGISTRY_FILE = ".trino-repositories.json";
    private static final String CATALOGS_DIRECTORY_NAME = "catalogs";
    private static final String MANAGED_DIRECTORY_NAME = "managed";
    private static final String ANONYMOUS_PROFILE = "none";
    private static final String DEFAULT_INITIAL_BRANCH = "main";
    private static final int MAX_WORKER_DYNAMIC_SPECS = 512;
    private static final Set<PosixFilePermission> OWNER_ONLY = PosixFilePermissions.fromString("rwx------");
    private static final Set<PosixFilePermission> FILE_OWNER_ONLY = PosixFilePermissions.fromString("rw-------");
    // serialize same-JVM accesses to the same registry lock file so FileChannel.lock() never throws OverlappingFileLockException
    private static final Striped<Lock> REGISTRY_FILE_LOCKS = Striped.lock(32);

    private final GitConfig config;
    private final Map<String, RepositorySpec> staticSpecs;
    private final Map<String, RepositoryCredentials> credentialProfiles;
    private final Path cacheDirectory;
    private final Path catalogRootDirectory;
    private final Path managedDirectory;
    private final Path registryFile;
    private final ReadWriteLock lock = new ReentrantReadWriteLock();
    private final Map<String, RepositorySpec> dynamicSpecs = new LinkedHashMap<>();
    // bounded, registrationId-keyed worker cache so recreated schemas never collide with active scans
    private final Cache<String, RepositorySpec> workerDynamicSpecsByRegistration = CacheBuilder.newBuilder()
            .maximumSize(MAX_WORKER_DYNAMIC_SPECS)
            .expireAfterAccess(java.time.Duration.ofMinutes(30))
            .build();

    @Inject
    public RepositoryRegistry(CatalogName catalogName, GitConfig config)
    {
        requireNonNull(catalogName, "catalogName is null");
        this.config = requireNonNull(config, "config is null");
        this.staticSpecs = ImmutableMap.copyOf(config.getRepositorySpecs());
        this.credentialProfiles = ImmutableMap.copyOf(config.getCredentialProfiles());
        this.cacheDirectory = config.getCacheDirectory().toPath().toAbsolutePath().normalize();
        String safeCatalogKey = catalogDirectoryName(catalogName.toString());
        this.catalogRootDirectory = cacheDirectory.resolve(CATALOGS_DIRECTORY_NAME).resolve(safeCatalogKey);
        this.managedDirectory = catalogRootDirectory.resolve(MANAGED_DIRECTORY_NAME);
        this.registryFile = config.getRegistryFile() != null
                ? config.getRegistryFile().toPath().toAbsolutePath().normalize()
                : catalogRootDirectory.resolve(DEFAULT_REGISTRY_FILE);
        loadPersistedSchemasAndSweepPendingDeletes();
    }

    RepositoryRegistry(GitConfig config)
    {
        this(new CatalogName("git"), config);
    }

    public Set<String> getSchemaNames()
    {
        lock.readLock().lock();
        try {
            ImmutableSet.Builder<String> builder = ImmutableSet.builder();
            builder.addAll(staticSpecs.keySet());
            builder.addAll(dynamicSpecs.keySet());
            return builder.build();
        }
        finally {
            lock.readLock().unlock();
        }
    }

    public boolean hasSchema(String schemaName)
    {
        requireNonNull(schemaName, "schemaName is null");
        if (staticSpecs.containsKey(schemaName)) {
            return true;
        }
        lock.readLock().lock();
        try {
            return dynamicSpecs.containsKey(schemaName);
        }
        finally {
            lock.readLock().unlock();
        }
    }

    public boolean isStaticSchema(String schemaName)
    {
        return staticSpecs.containsKey(requireNonNull(schemaName, "schemaName is null"));
    }

    public boolean isDynamicSchema(String schemaName)
    {
        requireNonNull(schemaName, "schemaName is null");
        if (staticSpecs.containsKey(schemaName)) {
            return false;
        }
        lock.readLock().lock();
        try {
            return dynamicSpecs.containsKey(schemaName);
        }
        finally {
            lock.readLock().unlock();
        }
    }

    public Optional<RepositorySpec> findSpec(String schemaName)
    {
        requireNonNull(schemaName, "schemaName is null");
        RepositorySpec staticSpec = staticSpecs.get(schemaName);
        if (staticSpec != null) {
            return Optional.of(staticSpec);
        }
        lock.readLock().lock();
        try {
            return Optional.ofNullable(dynamicSpecs.get(schemaName));
        }
        finally {
            lock.readLock().unlock();
        }
    }

    public Optional<RepositorySpec> findSpecByRegistration(String registrationId)
    {
        requireNonNull(registrationId, "registrationId is null");
        for (RepositorySpec staticSpec : staticSpecs.values()) {
            if (staticSpec.registrationId().equals(registrationId)) {
                return Optional.of(staticSpec);
            }
        }
        lock.readLock().lock();
        try {
            for (RepositorySpec dynamicSpec : dynamicSpecs.values()) {
                if (dynamicSpec.registrationId().equals(registrationId)) {
                    return Optional.of(dynamicSpec);
                }
            }
        }
        finally {
            lock.readLock().unlock();
        }
        return Optional.ofNullable(workerDynamicSpecsByRegistration.getIfPresent(registrationId));
    }

    public RepositorySpec getSpec(String schemaName)
    {
        return findSpec(schemaName)
                .orElseThrow(() -> new IllegalArgumentException("Unknown schema: " + schemaName));
    }

    public Map<String, Object> getSchemaProperties(String schemaName)
    {
        RepositorySpec spec = findSpec(schemaName)
                .orElseThrow(() -> new SchemaNotFoundException(schemaName));
        Map<String, Object> properties = new LinkedHashMap<>();
        if (spec.managed()) {
            properties.put(GitSchemaProperties.DEFAULT_BRANCH, spec.defaultBranch().orElse(DEFAULT_INITIAL_BRANCH));
        }
        else {
            if (spec.mode() == RepositoryMode.LOCAL_DIRECT && "file".equalsIgnoreCase(spec.url().getScheme())) {
                properties.put(GitSchemaProperties.LOCAL_PATH, Path.of(spec.url()).toAbsolutePath().normalize().toString());
            }
            else {
                properties.put(GitSchemaProperties.URL, GitConfig.sanitizeUrl(spec.url()));
            }
        }
        properties.put(GitSchemaProperties.WRITABLE, spec.writable());
        properties.put(GitSchemaProperties.CLONE_MODE, spec.mode().configValue());
        spec.credentialProfileName().ifPresent(profile -> properties.put(GitSchemaProperties.CREDENTIAL_PROFILE, profile));
        properties.put(GitSchemaProperties.PROTECTED_BRANCHES, spec.protectedBranches());
        properties.put(GitSchemaProperties.FETCH_REFSPECS, spec.fetchRefspecs());
        properties.put(GitSchemaProperties.FETCH_INTERVAL, spec.fetchInterval().toString());
        spec.cloneDepth().ifPresent(depth -> properties.put(GitSchemaProperties.CLONE_DEPTH, depth));
        spec.filter().ifPresent(filter -> properties.put(GitSchemaProperties.FILTER, filter));
        return ImmutableMap.copyOf(properties);
    }

    public boolean hasRepositoryKey(String repositoryKey)
    {
        requireNonNull(repositoryKey, "repositoryKey is null");
        for (RepositorySpec spec : staticSpecs.values()) {
            if (spec.repositoryKey().equals(repositoryKey)) {
                return true;
            }
        }
        lock.readLock().lock();
        try {
            for (RepositorySpec spec : dynamicSpecs.values()) {
                if (spec.repositoryKey().equals(repositoryKey)) {
                    return true;
                }
            }
            return false;
        }
        finally {
            lock.readLock().unlock();
        }
    }

    /**
     * Resolves an immutable worker-side {@link RepositorySpec} directly from the split's
     * {@link DynamicRepositorySpec} keyed by {@code registrationId}, never silently substituting a
     * different repository definition that happens to share the same schema name.
     */
    public RepositorySpec resolveWorkerSpec(DynamicRepositorySpec splitSpec)
    {
        requireNonNull(splitSpec, "splitSpec is null");
        String schemaName = splitSpec.schemaName();
        String registrationId = splitSpec.registrationId();

        RepositorySpec cached = workerDynamicSpecsByRegistration.getIfPresent(registrationId);
        if (cached != null) {
            verifyMatchingSplitSpec(cached, splitSpec);
            return cached;
        }

        RepositorySpec staticSpec = staticSpecs.get(schemaName);
        if (staticSpec != null) {
            if (!staticSpec.registrationId().equals(registrationId)) {
                throw new TrinoException(
                        GIT_CONFLICT,
                        "Split registration '%s' for schema '%s' conflicts with statically configured schema".formatted(registrationId, schemaName));
            }
            verifyMatchingSplitSpec(staticSpec, splitSpec);
            return staticSpec;
        }

        lock.readLock().lock();
        try {
            RepositorySpec currentDynamic = dynamicSpecs.get(schemaName);
            if (currentDynamic != null && currentDynamic.registrationId().equals(registrationId)) {
                verifyMatchingSplitSpec(currentDynamic, splitSpec);
                return currentDynamic;
            }
        }
        finally {
            lock.readLock().unlock();
        }

        RepositorySpec candidate = buildAndValidateWorkerSpec(splitSpec);
        return workerDynamicSpecsByRegistration.asMap().compute(registrationId, (_, existing) -> {
            if (existing != null) {
                verifyMatchingSplitSpec(existing, splitSpec);
                return existing;
            }
            return candidate;
        });
    }

    private RepositorySpec buildAndValidateWorkerSpec(DynamicRepositorySpec splitSpec)
    {
        String schemaName = splitSpec.schemaName();
        String registrationId = splitSpec.registrationId();
        URI url;
        try {
            url = URI.create(splitSpec.url());
        }
        catch (IllegalArgumentException e) {
            throw new TrinoException(INVALID_ARGUMENTS, "Invalid repository URL in split for schema '%s'".formatted(schemaName), e);
        }

        boolean managed = splitSpec.managed();
        if (managed && !config.getAllowedSchemes().contains("file")) {
            if (!"file".equalsIgnoreCase(url.getScheme())) {
                throw new TrinoException(INVALID_ARGUMENTS, "Managed repository must use a file:// URL");
            }
            Path repoPath = Path.of(url).toAbsolutePath().normalize();
            if (!repoPath.equals(managedRepoPath(schemaName, registrationId))) {
                throw new TrinoException(
                        INVALID_ARGUMENTS,
                        "Managed repository path for schema '%s' is outside the local managed directory and 'file' scheme is not allowed"
                                .formatted(schemaName));
            }
        }

        Optional<String> effectiveProfile = managed
                ? Optional.of(ANONYMOUS_PROFILE)
                : splitSpec.credentialProfileName().or(() -> Optional.of(ANONYMOUS_PROFILE));
        RepositoryCredentials credentials = managed
                ? RepositoryCredentials.EMPTY
                : resolveDynamicCredentials(effectiveProfile, schemaName);
        RepositorySpec resolved = RepositorySpec.builder(schemaName, url)
                .setRegistrationId(registrationId)
                .setMode(splitSpec.mode())
                .setFetchInterval(new Duration(splitSpec.fetchIntervalMillis(), MILLISECONDS))
                .setFetchRefspecs(splitSpec.fetchRefspecs())
                .setCloneDepth(splitSpec.cloneDepth())
                .setFilter(splitSpec.filter())
                .setWritable(false)
                .setProtectedBranches(config.getProtectedBranches())
                .setCredentials(credentials)
                .setCredentialProfileName(effectiveProfile)
                .setManaged(managed)
                .build();
        try {
            config.validateDynamicSpec(resolved);
        }
        catch (IllegalArgumentException e) {
            throw new TrinoException(INVALID_ARGUMENTS, e.getMessage(), e);
        }
        return resolved;
    }

    public RepositorySpec createSchema(String schemaName, Map<String, Object> properties)
    {
        requireNonNull(schemaName, "schemaName is null");
        requireNonNull(properties, "properties is null");
        if (!config.isAllowWrites()) {
            throw new TrinoException(
                    GIT_WRITE_DISABLED,
                    "Dynamic schema creation requires git.allow-writes=true");
        }
        try {
            GitConfig.validateSchemaName(schemaName);
        }
        catch (IllegalArgumentException e) {
            throw new TrinoException(INVALID_ARGUMENTS, e.getMessage(), e);
        }

        Optional<String> urlProperty = GitSchemaProperties.getOptionalString(properties, GitSchemaProperties.URL)
                .map(String::strip)
                .filter(value -> !value.isEmpty());
        Optional<String> localPathProperty = GitSchemaProperties.getOptionalString(properties, GitSchemaProperties.LOCAL_PATH)
                .map(String::strip)
                .filter(value -> !value.isEmpty());
        Optional<Boolean> writableProperty = GitSchemaProperties.getOptionalBoolean(properties, GitSchemaProperties.WRITABLE);
        Optional<String> cloneModeProperty = GitSchemaProperties.getOptionalString(properties, GitSchemaProperties.CLONE_MODE)
                .map(String::strip)
                .filter(value -> !value.isEmpty());
        Optional<String> defaultBranchProperty = GitSchemaProperties.getOptionalString(properties, GitSchemaProperties.DEFAULT_BRANCH)
                .map(String::strip)
                .filter(value -> !value.isEmpty());
        Optional<String> credentialProfileProperty = GitSchemaProperties.getOptionalString(properties, GitSchemaProperties.CREDENTIAL_PROFILE)
                .map(String::strip)
                .filter(value -> !value.isEmpty());
        Optional<List<String>> protectedBranchesProperty = GitSchemaProperties.getOptionalStringList(properties, GitSchemaProperties.PROTECTED_BRANCHES);
        Optional<List<String>> fetchRefspecsProperty = GitSchemaProperties.getOptionalStringList(properties, GitSchemaProperties.FETCH_REFSPECS);
        Optional<String> fetchIntervalProperty = GitSchemaProperties.getOptionalString(properties, GitSchemaProperties.FETCH_INTERVAL)
                .map(String::strip)
                .filter(value -> !value.isEmpty());
        OptionalInt cloneDepthProperty = GitSchemaProperties.getOptionalInt(properties, GitSchemaProperties.CLONE_DEPTH);
        Optional<String> filterProperty = GitSchemaProperties.getOptionalString(properties, GitSchemaProperties.FILTER)
                .map(String::strip)
                .filter(value -> !value.isEmpty());

        if (urlProperty.isPresent() && localPathProperty.isPresent()) {
            throw new TrinoException(INVALID_ARGUMENTS, "Schema properties 'url' and 'local_path' cannot both be specified");
        }

        boolean managed = urlProperty.isEmpty() && localPathProperty.isEmpty();
        if (!managed && defaultBranchProperty.isPresent()) {
            throw new TrinoException(INVALID_ARGUMENTS, "Schema property 'default_branch' can only be set when initializing a new managed repository");
        }

        String defaultBranch = defaultBranchProperty.orElse(DEFAULT_INITIAL_BRANCH);
        if (managed) {
            if (defaultBranch.startsWith("refs/")) {
                throw new TrinoException(INVALID_ARGUMENTS, "default_branch must be a short branch name, not a full ref: " + defaultBranch);
            }
            GitWriteGuard.validateFullRefName(R_HEADS + defaultBranch);
            if (credentialProfileProperty.isPresent() && !ANONYMOUS_PROFILE.equalsIgnoreCase(credentialProfileProperty.orElseThrow())) {
                throw new TrinoException(INVALID_ARGUMENTS, "Managed repositories cannot specify a remote credential_profile");
            }
        }

        RepositoryMode mode;
        if (cloneModeProperty.isPresent()) {
            try {
                mode = RepositoryMode.fromConfigValue(cloneModeProperty.orElseThrow());
            }
            catch (IllegalArgumentException e) {
                throw new TrinoException(INVALID_ARGUMENTS, e.getMessage(), e);
            }
            if (managed && mode != RepositoryMode.LOCAL_DIRECT) {
                throw new TrinoException(INVALID_ARGUMENTS, "Managed repositories only support clone_mode='local_direct'");
            }
        }
        else if (managed || localPathProperty.isPresent()) {
            mode = RepositoryMode.LOCAL_DIRECT;
        }
        else {
            mode = config.getCloneMode();
        }

        Duration fetchInterval;
        if (fetchIntervalProperty.isPresent()) {
            try {
                fetchInterval = Duration.valueOf(fetchIntervalProperty.orElseThrow());
            }
            catch (IllegalArgumentException e) {
                throw new TrinoException(INVALID_ARGUMENTS, "Invalid fetch_interval: " + fetchIntervalProperty.orElseThrow(), e);
            }
        }
        else {
            fetchInterval = config.getFetchInterval();
        }

        List<String> fetchRefspecs = validateStringList(fetchRefspecsProperty, GitSchemaProperties.FETCH_REFSPECS, config.getFetchRefspecs());
        List<String> protectedBranches = validateStringList(protectedBranchesProperty, GitSchemaProperties.PROTECTED_BRANCHES, config.getProtectedBranches());
        if (cloneDepthProperty.isPresent() && cloneDepthProperty.orElseThrow() < 1) {
            throw new TrinoException(INVALID_ARGUMENTS, "clone_depth must be at least 1");
        }

        // default dynamic registrations to anonymous access; named profiles must explicitly authorize destinations
        Optional<String> effectiveCredentialProfile = managed
                ? Optional.of(ANONYMOUS_PROFILE)
                : Optional.of(credentialProfileProperty
                              .map(name -> ANONYMOUS_PROFILE.equalsIgnoreCase(name) ? ANONYMOUS_PROFILE : name)
                              .orElse(ANONYMOUS_PROFILE));
        RepositoryCredentials credentials = managed
                ? RepositoryCredentials.EMPTY
                : resolveDynamicCredentials(effectiveCredentialProfile, schemaName);

        boolean writable = writableProperty.orElse(managed || config.isWritable());

        String registrationId = "dyn:" + randomUUID();
        URI repositoryUri;
        if (managed) {
            repositoryUri = managedRepoPath(schemaName, registrationId).toUri();
        }
        else if (localPathProperty.isPresent()) {
            repositoryUri = validateAndResolveLocalPath(localPathProperty.orElseThrow());
        }
        else {
            try {
                repositoryUri = URI.create(urlProperty.orElseThrow());
            }
            catch (IllegalArgumentException e) {
                throw new TrinoException(INVALID_ARGUMENTS, "Invalid repository URL", e);
            }
        }

        if (!managed && "file".equalsIgnoreCase(repositoryUri.getScheme())) {
            rejectManagedDirectoryOverlap(Path.of(repositoryUri), schemaName);
        }

        RepositorySpec spec = RepositorySpec.builder(schemaName, repositoryUri)
                .setRegistrationId(registrationId)
                .setMode(mode)
                .setFetchInterval(fetchInterval)
                .setFetchRefspecs(fetchRefspecs)
                .setCloneDepth(cloneDepthProperty)
                .setFilter(filterProperty)
                .setWritable(writable)
                .setProtectedBranches(protectedBranches)
                .setCredentials(credentials)
                .setCredentialProfileName(effectiveCredentialProfile)
                .setManaged(managed)
                .setDefaultBranch(managed ? Optional.of(defaultBranch) : Optional.empty())
                .build();

        try {
            config.validateDynamicSpec(spec);
        }
        catch (IllegalArgumentException e) {
            throw new TrinoException(INVALID_ARGUMENTS, e.getMessage(), e);
        }

        if (!managed && mode == RepositoryMode.LOCAL_DIRECT) {
            validateExistingLocalGitRepo(Path.of(repositoryUri), schemaName);
        }

        lock.writeLock().lock();
        Lock fileJvmLock = REGISTRY_FILE_LOCKS.get(registryFile);
        fileJvmLock.lock();
        try {
            if (staticSpecs.containsKey(schemaName) || dynamicSpecs.containsKey(schemaName)) {
                throw new TrinoException(ALREADY_EXISTS, "Schema '%s' already exists".formatted(schemaName));
            }
            Path createdManagedDir = null;
            try (FileChannel channel = openRegistryLockFile();
                    FileLock _ = channel.lock()) {
                LoadedRegistry persisted = readRegistryFromDiskLocked();
                if (staticSpecs.containsKey(schemaName) || persisted.specs().containsKey(schemaName)) {
                    syncMemoryLocked(persisted.specs());
                    throw new TrinoException(ALREADY_EXISTS, "Schema '%s' already exists".formatted(schemaName));
                }
                if (managed) {
                    createdManagedDir = initializeManagedBareRepository(schemaName, registrationId, defaultBranch);
                }
                persisted.specs().put(schemaName, spec);
                writeRegistryToDiskLocked(persisted.specs(), persisted.pendingManagedDeletes());
                syncMemoryLocked(persisted.specs());
                return spec;
            }
            catch (Throwable t) {
                if (createdManagedDir != null && Files.exists(createdManagedDir, NOFOLLOW_LINKS)) {
                    try {
                        deleteDirectory(createdManagedDir);
                    }
                    catch (IOException cleanupError) {
                        t.addSuppressed(cleanupError);
                    }
                }
                if (t instanceof TrinoException trinoException) {
                    throw trinoException;
                }
                if (t instanceof RuntimeException runtimeException) {
                    throw runtimeException;
                }
                if (t instanceof Error error) {
                    throw error;
                }
                throw new TrinoException(GIT_OPEN_ERROR, "Failed to persist dynamic schema '%s'".formatted(schemaName), t);
            }
        }
        finally {
            fileJvmLock.unlock();
            lock.writeLock().unlock();
        }
    }

    /**
     * Drops a dynamic schema. Callers that also hold {@link GitRepositoryManager} state MUST invoke
     * this from inside {@link GitRepositoryManager#dropDynamicSchema} so the manager lifecycle write lock
     * and per-repository lock are already held before acquiring this registry's lock.
     */
    DropOutcome dropSchemaUnderManagerLock(
            String schemaName,
            boolean cascade,
            Predicate<RepositorySpec> hasPendingWrites)
    {
        return dropSchemaUnderManagerLock(schemaName, cascade, Optional.empty(), hasPendingWrites);
    }

    DropOutcome dropSchemaUnderManagerLock(
            String schemaName,
            boolean cascade,
            Optional<String> lockedRepositoryKey,
            Predicate<RepositorySpec> hasPendingWrites)
    {
        requireNonNull(schemaName, "schemaName is null");
        requireNonNull(lockedRepositoryKey, "lockedRepositoryKey is null");
        requireNonNull(hasPendingWrites, "hasPendingWrites is null");
        if (!config.isAllowWrites()) {
            throw new TrinoException(
                    GIT_WRITE_DISABLED,
                    "Dynamic schema removal requires git.allow-writes=true");
        }
        if (staticSpecs.containsKey(schemaName)) {
            throw new TrinoException(
                    NOT_SUPPORTED,
                    "Cannot drop statically configured schema '%s'".formatted(schemaName));
        }

        lock.writeLock().lock();
        Lock fileJvmLock = REGISTRY_FILE_LOCKS.get(registryFile);
        fileJvmLock.lock();
        try {
            try (FileChannel channel = openRegistryLockFile();
                    FileLock _ = channel.lock()) {
                LoadedRegistry persisted = readRegistryFromDiskLocked();
                syncMemoryLocked(persisted.specs());
                RepositorySpec existing = persisted.specs().get(schemaName);
                if (existing == null) {
                    throw new SchemaNotFoundException(schemaName);
                }
                if (lockedRepositoryKey.isPresent()
                        && existing.mode() != RepositoryMode.LOCAL_DIRECT
                        && !lockedRepositoryKey.orElseThrow().equals(existing.repositoryKey())) {
                    // caller must acquire the actual repository key's lock before re-entering this registry lock
                    return DropOutcome.relockRequired(existing);
                }
                if (!cascade) {
                    throw new TrinoException(
                            SCHEMA_NOT_EMPTY,
                            "Cannot drop non-empty schema '%s' (use DROP SCHEMA ... CASCADE)".formatted(schemaName));
                }
                if (hasPendingWrites.test(existing)) {
                    throw new TrinoException(
                            GIT_CONFLICT,
                            "Cannot drop schema '%s' because it has unpushed pending writes; push pending changes first".formatted(schemaName));
                }

                persisted.specs().remove(schemaName);
                boolean sharedKey = isRepositoryKeyShared(existing.repositoryKey(), persisted.specs());
                boolean sharedPhysicalPath = existing.managed() && isPhysicalPathShared(Path.of(existing.url()), persisted.specs());

                Path managedDirToDelete = null;
                if (existing.managed() && !sharedPhysicalPath) {
                    Path actualManagedDir = Path.of(existing.url()).toAbsolutePath().normalize();
                    if (!actualManagedDir.equals(managedRepoPath(schemaName, existing.registrationId()))) {
                        throw new TrinoException(
                                GIT_OPEN_ERROR,
                                "Managed repository path for schema '%s' does not match catalog managed directory".formatted(schemaName));
                    }
                    if (Files.exists(actualManagedDir, NOFOLLOW_LINKS)) {
                        managedDirToDelete = actualManagedDir;
                        persisted.pendingManagedDeletes().add(actualManagedDir.getFileName().toString());
                    }
                }

                // retry any previously deferred managed deletes while holding the registry file lock
                sweepPendingManagedDeletesLocked(persisted.specs(), persisted.pendingManagedDeletes(), managedDirToDelete);
                writeRegistryToDiskLocked(persisted.specs(), persisted.pendingManagedDeletes());
                syncMemoryLocked(persisted.specs());
                workerDynamicSpecsByRegistration.invalidate(existing.registrationId());
                return DropOutcome.dropped(existing, sharedKey, Optional.ofNullable(managedDirToDelete));
            }
            catch (IOException e) {
                throw new TrinoException(GIT_OPEN_ERROR, "Failed to drop dynamic schema '%s'".formatted(schemaName), e);
            }
        }
        finally {
            fileJvmLock.unlock();
            lock.writeLock().unlock();
        }
    }

    /**
     * Attempts to delete a previously dropped managed repository directory once no local leases remain.
     * In shared-managed-storage mode, requires a non-blocking exclusive OS file lock on the repository's
     * readlock file so deletion never removes storage underneath an active remote worker reader.
     * On success, clears the directory from persisted {@code pendingManagedDeletes}.
     */
    boolean tryCompletePendingManagedDelete(Path managedDir)
    {
        if (managedDir == null) {
            return true;
        }
        Path normalized = managedDir.toAbsolutePath().normalize();
        if (!normalized.startsWith(managedDirectory) || !normalized.getParent().equals(managedDirectory)) {
            return false;
        }
        if (!GitRepositoryManager.deleteManagedDirectoryWhenUnused(normalized, config.isSharedManagedStorage())) {
            return false;
        }
        String dirName = normalized.getFileName().toString();
        lock.writeLock().lock();
        Lock fileJvmLock = REGISTRY_FILE_LOCKS.get(registryFile);
        fileJvmLock.lock();
        try {
            if (!Files.exists(registryFile, NOFOLLOW_LINKS)) {
                return true;
            }
            try (FileChannel channel = openRegistryLockFile();
                    FileLock _ = channel.lock()) {
                LoadedRegistry persisted = readRegistryFromDiskLocked();
                if (persisted.pendingManagedDeletes().remove(dirName)) {
                    writeRegistryToDiskLocked(persisted.specs(), persisted.pendingManagedDeletes());
                }
            }
        }
        catch (IOException e) {
            log.debug(e, "Failed to clear completed pending managed delete '%s' from registry", dirName);
        }
        finally {
            fileJvmLock.unlock();
            lock.writeLock().unlock();
        }
        return true;
    }

    static Path managedReadLockFile(Path managedDir)
    {
        return managedDir.resolveSibling(managedDir.getFileName() + ".readlock");
    }

    static boolean deleteManagedDirectoryIfUnlocked(Path managedDir, boolean sharedManagedStorage)
    {
        if (managedDir == null) {
            return true;
        }
        if (Files.isSymbolicLink(managedDir)) {
            return false;
        }
        Path readLockFile = managedReadLockFile(managedDir);
        if (Files.isSymbolicLink(readLockFile)) {
            return false;
        }
        if (sharedManagedStorage && Files.exists(managedDir, NOFOLLOW_LINKS)) {
            try (FileChannel lockChannel = FileChannel.open(readLockFile, CREATE, WRITE)) {
                FileLock exclusive = lockChannel.tryLock(0L, Long.MAX_VALUE, false);
                if (exclusive == null) {
                    // another node currently holds a shared reader lock on this managed repository
                    return false;
                }
                try {
                    if (Files.exists(managedDir, NOFOLLOW_LINKS)) {
                        deleteDirectory(managedDir);
                    }
                }
                finally {
                    exclusive.release();
                }
                Files.deleteIfExists(readLockFile);
                return true;
            }
            catch (IOException | RuntimeException e) {
                log.debug(e, "Deferring deletion of shared managed repository %s because exclusive lock or delete failed", managedDir);
                return false;
            }
        }
        try {
            if (Files.exists(managedDir, NOFOLLOW_LINKS)) {
                deleteDirectory(managedDir);
            }
            Files.deleteIfExists(readLockFile);
            return true;
        }
        catch (IOException e) {
            log.warn(e, "Failed to remove dropped managed repository directory %s; it remains recorded for retry", managedDir);
            return false;
        }
    }

    private void loadPersistedSchemasAndSweepPendingDeletes()
    {
        lock.writeLock().lock();
        Lock fileJvmLock = REGISTRY_FILE_LOCKS.get(registryFile);
        fileJvmLock.lock();
        try {
            if (Files.isSymbolicLink(registryFile)) {
                throw new IllegalArgumentException("Registry file must not be a symbolic link: " + registryFile);
            }
            if (!Files.exists(registryFile, NOFOLLOW_LINKS)) {
                return;
            }
            try (FileChannel channel = openRegistryLockFile();
                    FileLock _ = channel.lock()) {
                LoadedRegistry loaded = readRegistryFromDiskLocked();
                syncMemoryLocked(loaded.specs());
                if (!loaded.pendingManagedDeletes().isEmpty()) {
                    boolean changed = sweepPendingManagedDeletesLocked(loaded.specs(), loaded.pendingManagedDeletes(), null);
                    if (changed) {
                        writeRegistryToDiskLocked(loaded.specs(), loaded.pendingManagedDeletes());
                    }
                }
            }
        }
        catch (IOException e) {
            throw new IllegalArgumentException("Failed to load dynamic schema registry from " + registryFile, e);
        }
        finally {
            fileJvmLock.unlock();
            lock.writeLock().unlock();
        }
    }

    private boolean sweepPendingManagedDeletesLocked(
            Map<String, RepositorySpec> liveDynamicSpecs,
            Set<String> pendingManagedDeletes,
            Path skipCurrentDrop)
    {
        if (pendingManagedDeletes.isEmpty()) {
            return false;
        }
        Set<Path> activePaths = new LinkedHashSet<>();
        for (RepositorySpec spec : liveDynamicSpecs.values()) {
            if ("file".equalsIgnoreCase(spec.url().getScheme())) {
                activePaths.add(Path.of(spec.url()).toAbsolutePath().normalize());
            }
        }
        for (RepositorySpec spec : staticSpecs.values()) {
            if ("file".equalsIgnoreCase(spec.url().getScheme())) {
                activePaths.add(Path.of(spec.url()).toAbsolutePath().normalize());
            }
        }
        boolean modified = false;
        for (String dirName : List.copyOf(pendingManagedDeletes)) {
            if (dirName == null || dirName.isBlank() || dirName.contains("/") || dirName.contains("\\") || dirName.equals(".") || dirName.equals("..")) {
                pendingManagedDeletes.remove(dirName);
                modified = true;
                continue;
            }
            Path candidate = managedDirectory.resolve(dirName).toAbsolutePath().normalize();
            if (!candidate.getParent().equals(managedDirectory) || activePaths.contains(candidate)) {
                pendingManagedDeletes.remove(dirName);
                modified = true;
                continue;
            }
            if (skipCurrentDrop != null && candidate.equals(skipCurrentDrop)) {
                continue;
            }
            if (GitRepositoryManager.deleteManagedDirectoryWhenUnused(candidate, config.isSharedManagedStorage())) {
                pendingManagedDeletes.remove(dirName);
                modified = true;
            }
        }
        return modified;
    }

    private void syncMemoryLocked(Map<String, RepositorySpec> persisted)
    {
        dynamicSpecs.clear();
        dynamicSpecs.putAll(persisted);
    }

    private boolean isRepositoryKeyShared(String repositoryKey, Map<String, RepositorySpec> remainingDynamic)
    {
        for (RepositorySpec spec : staticSpecs.values()) {
            if (spec.repositoryKey().equals(repositoryKey)) {
                return true;
            }
        }
        for (RepositorySpec spec : remainingDynamic.values()) {
            if (spec.repositoryKey().equals(repositoryKey)) {
                return true;
            }
        }
        return false;
    }

    private boolean isPhysicalPathShared(Path targetPath, Map<String, RepositorySpec> remainingDynamic)
    {
        Path canonicalTarget = canonicalOrNormalized(targetPath);
        for (RepositorySpec spec : staticSpecs.values()) {
            if ("file".equalsIgnoreCase(spec.url().getScheme())
                    && canonicalTarget.equals(canonicalOrNormalized(Path.of(spec.url())))) {
                return true;
            }
        }
        for (RepositorySpec spec : remainingDynamic.values()) {
            if ("file".equalsIgnoreCase(spec.url().getScheme())
                    && canonicalTarget.equals(canonicalOrNormalized(Path.of(spec.url())))) {
                return true;
            }
        }
        return false;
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

    private LoadedRegistry readRegistryFromDiskLocked()
            throws IOException
    {
        if (Files.isSymbolicLink(registryFile)) {
            throw new TrinoException(GIT_OPEN_ERROR, "Registry file must not be a symbolic link");
        }
        if (!Files.exists(registryFile, NOFOLLOW_LINKS)) {
            return new LoadedRegistry(new LinkedHashMap<>(), new LinkedHashSet<>());
        }
        String json = Files.readString(registryFile, UTF_8);
        RegistryDocument document = STRICT_MAPPER.readValue(json, RegistryDocument.class);
        Map<String, RepositorySpec> loaded = new LinkedHashMap<>();
        Set<String> pendingDeletes = new LinkedHashSet<>();
        if (document != null && document.pendingManagedDeletes() != null) {
            for (String entry : document.pendingManagedDeletes()) {
                if (entry != null && !entry.isBlank()) {
                    pendingDeletes.add(entry);
                }
            }
        }
        if (document == null || document.repositories() == null) {
            return new LoadedRegistry(loaded, pendingDeletes);
        }
        for (Map.Entry<String, RegistryEntry> entry : document.repositories().entrySet()) {
            String schemaName = entry.getKey();
            if (staticSpecs.containsKey(schemaName)) {
                throw new IllegalArgumentException("Dynamic schema '%s' conflicts with a statically configured schema".formatted(schemaName));
            }
            RegistryEntry value = requireNonNull(entry.getValue(), "registry entry is null");
            RepositorySpec spec = toRepositorySpec(schemaName, value);
            config.validateDynamicSpec(spec);
            if (spec.managed()) {
                Path expectedManaged = managedRepoPath(schemaName, spec.registrationId());
                Path actualPath = Path.of(spec.url()).toAbsolutePath().normalize();
                if (!actualPath.equals(expectedManaged)) {
                    throw new IllegalArgumentException(
                            "Managed dynamic schema '%s' URL does not match this catalog's managed directory".formatted(schemaName));
                }
            }
            else if ("file".equalsIgnoreCase(spec.url().getScheme())) {
                rejectManagedDirectoryOverlap(Path.of(spec.url()), schemaName);
            }
            loaded.put(schemaName, spec);
        }
        return new LoadedRegistry(loaded, pendingDeletes);
    }

    private void writeRegistryToDiskLocked(Map<String, RepositorySpec> specs, Set<String> pendingManagedDeletes)
            throws IOException
    {
        if (Files.isSymbolicLink(registryFile)) {
            throw new TrinoException(GIT_OPEN_ERROR, "Registry file must not be a symbolic link");
        }
        ensureParentDirectory(registryFile);
        Map<String, RegistryEntry> entries = new LinkedHashMap<>();
        for (Map.Entry<String, RepositorySpec> entry : specs.entrySet()) {
            RepositorySpec spec = entry.getValue();
            entries.put(entry.getKey(), new RegistryEntry(
                    spec.registrationId(),
                    spec.url().toString(),
                    spec.mode().configValue(),
                    spec.credentialProfileName().orElse(ANONYMOUS_PROFILE),
                    spec.fetchInterval().toMillis(),
                    null,
                    spec.fetchRefspecs(),
                    spec.cloneDepth().isPresent() ? spec.cloneDepth().orElseThrow() : null,
                    spec.filter().orElse(null),
                    spec.writable(),
                    spec.protectedBranches(),
                    spec.managed(),
                    spec.defaultBranch().orElse(null)));
        }
        List<String> pendingList = pendingManagedDeletes.isEmpty() ? null : List.copyOf(pendingManagedDeletes);
        String json = STRICT_MAPPER.writerWithDefaultPrettyPrinter().writeValueAsString(new RegistryDocument(entries, pendingList));
        Path tempFile = registryFile.resolveSibling(registryFile.getFileName() + ".tmp-" + randomUUID());
        try {
            Files.writeString(tempFile, json, UTF_8);
            if (tempFile.getFileSystem().supportedFileAttributeViews().contains("posix")) {
                Files.setPosixFilePermissions(tempFile, FILE_OWNER_ONLY);
            }
            Files.move(tempFile, registryFile, ATOMIC_MOVE, REPLACE_EXISTING);
        }
        finally {
            Files.deleteIfExists(tempFile);
        }
    }

    private RepositorySpec toRepositorySpec(String schemaName, RegistryEntry entry)
    {
        GitConfig.validateSchemaName(schemaName);
        URI url = URI.create(requireNonNull(entry.url(), "url is null"));
        RepositoryMode mode = RepositoryMode.fromConfigValue(requireNonNull(entry.mode(), "mode is null"));
        Duration fetchInterval;
        if (entry.fetchIntervalMillis() != null) {
            fetchInterval = new Duration(entry.fetchIntervalMillis(), MILLISECONDS);
        }
        else if (entry.fetchInterval() != null) {
            fetchInterval = Duration.valueOf(entry.fetchInterval());
        }
        else {
            fetchInterval = config.getFetchInterval();
        }
        List<String> fetchRefspecs = entry.fetchRefspecs() == null || entry.fetchRefspecs().isEmpty()
                ? config.getFetchRefspecs()
                : entry.fetchRefspecs();
        OptionalInt cloneDepth = entry.cloneDepth() == null ? OptionalInt.empty() : OptionalInt.of(entry.cloneDepth());
        Optional<String> filter = Optional.ofNullable(entry.filter()).map(String::strip).filter(s -> !s.isEmpty());
        List<String> protectedBranches = entry.protectedBranches() == null
                ? config.getProtectedBranches()
                : entry.protectedBranches();
        boolean managed = Boolean.TRUE.equals(entry.managed());
        Optional<String> credentialProfile = managed
                ? Optional.of(ANONYMOUS_PROFILE)
                : Optional.of(entry.credentialProfile() == null ? ANONYMOUS_PROFILE : entry.credentialProfile());
        RepositoryCredentials credentials = managed
                ? RepositoryCredentials.EMPTY
                : resolveDynamicCredentials(credentialProfile, schemaName);
        String registrationId = entry.registrationId() != null && !entry.registrationId().isBlank()
                ? entry.registrationId()
                : "dyn:" + Hashing.sha256().hashString(schemaName + "\0" + url, UTF_8);
        Optional<String> defaultBranch = managed
                ? Optional.of(entry.defaultBranch() != null && !entry.defaultBranch().isBlank()
                                      ? entry.defaultBranch()
                                      : readHeadBranchOrDefault(Path.of(url)))
                : Optional.empty();

        return RepositorySpec.builder(schemaName, url)
                .setRegistrationId(registrationId)
                .setMode(mode)
                .setFetchInterval(fetchInterval)
                .setFetchRefspecs(fetchRefspecs)
                .setCloneDepth(cloneDepth)
                .setFilter(filter)
                .setWritable(Boolean.TRUE.equals(entry.writable()))
                .setProtectedBranches(protectedBranches)
                .setCredentials(credentials)
                .setCredentialProfileName(credentialProfile)
                .setManaged(managed)
                .setDefaultBranch(defaultBranch)
                .build();
    }

    private static String readHeadBranchOrDefault(Path repoDir)
    {
        try {
            Path head = repoDir.resolve(HEAD);
            if (Files.isRegularFile(head, NOFOLLOW_LINKS)) {
                String content = Files.readString(head, UTF_8).strip();
                String prefix = "ref: " + R_HEADS;
                if (content.startsWith(prefix) && content.length() > prefix.length()) {
                    return content.substring(prefix.length());
                }
            }
        }
        catch (IOException _) {
            // fall back to default
        }
        return DEFAULT_INITIAL_BRANCH;
    }

    private RepositoryCredentials resolveDynamicCredentials(Optional<String> credentialProfileName, String schemaName)
    {
        if (credentialProfileName.isEmpty()) {
            return RepositoryCredentials.EMPTY;
        }
        String name = credentialProfileName.orElseThrow();
        if (ANONYMOUS_PROFILE.equalsIgnoreCase(name)) {
            return RepositoryCredentials.EMPTY;
        }
        RepositoryCredentials profile = credentialProfiles.get(name);
        if (profile == null) {
            throw new TrinoException(
                    INVALID_ARGUMENTS,
                    "Unknown credential_profile '%s' for schema '%s'".formatted(name, schemaName));
        }
        return profile;
    }

    private void rejectManagedDirectoryOverlap(Path externalPath, String schemaName)
    {
        Path normalizedExternal = canonicalOrNormalized(externalPath);
        Path normalizedManaged = canonicalOrNormalized(managedDirectory);
        if (normalizedExternal.startsWith(normalizedManaged)) {
            throw new TrinoException(
                    INVALID_ARGUMENTS,
                    "External repository path for schema '%s' must not reference the catalog managed repository directory".formatted(schemaName));
        }
    }

    private static void verifyMatchingSplitSpec(RepositorySpec cached, DynamicRepositorySpec splitSpec)
    {
        Optional<String> cachedProfile = cached.credentialProfileName().or(() -> Optional.of(ANONYMOUS_PROFILE));
        Optional<String> splitProfile = splitSpec.credentialProfileName().or(() -> Optional.of(ANONYMOUS_PROFILE));
        Optional<String> normalizedSplitFilter = splitSpec.filter().map(RepositorySpec::normalizeFilterSpec);
        if (!cached.schemaName().equals(splitSpec.schemaName())
                || !cached.registrationId().equals(splitSpec.registrationId())
                || !cached.url().toString().equals(splitSpec.url())
                || cached.mode() != splitSpec.mode()
                || cached.managed() != splitSpec.managed()
                || !cachedProfile.equals(splitProfile)
                || !cached.fetchRefspecs().equals(splitSpec.fetchRefspecs())
                || cached.fetchInterval().toMillis() != splitSpec.fetchIntervalMillis()
                || !cached.cloneDepth().equals(splitSpec.cloneDepth())
                || !cached.filter().equals(normalizedSplitFilter)) {
            throw new TrinoException(
                    GIT_CONFLICT,
                    "Conflicting dynamic repository definition for registration '%s' on schema '%s'"
                            .formatted(splitSpec.registrationId(), splitSpec.schemaName()));
        }
    }

    private Path initializeManagedBareRepository(String schemaName, String registrationId, String defaultBranch)
            throws IOException
    {
        GitRepositoryManager.ensureCacheDirectory(cacheDirectory);
        ensureOwnerOnlyDirectory(catalogRootDirectory);
        ensureOwnerOnlyDirectory(managedDirectory);
        Path target = managedRepoPath(schemaName, registrationId);
        if (Files.isSymbolicLink(target) || Files.exists(target, NOFOLLOW_LINKS)) {
            throw new TrinoException(
                    GIT_OPEN_ERROR,
                    "Managed repository directory already exists on disk for schema '%s'".formatted(schemaName));
        }
        Path tempDir = managedDirectory.resolve(schemaName + ".git.tmp-" + randomUUID());
        try {
            try (Git ignored = Git.init()
                    .setBare(true)
                    .setInitialBranch(defaultBranch)
                    .setDirectory(tempDir.toFile())
                    .call()) {
                log.info("Initialized managed bare repository for schema '%s' (default branch '%s')", schemaName, defaultBranch);
            }
            Files.move(tempDir, target, ATOMIC_MOVE);
            return target;
        }
        catch (GitAPIException e) {
            throw new TrinoException(GIT_OPEN_ERROR, "Failed to initialize managed bare repository for schema '%s'".formatted(schemaName), e);
        }
        finally {
            if (Files.exists(tempDir, NOFOLLOW_LINKS)) {
                deleteDirectory(tempDir);
            }
        }
    }

    private Path managedRepoPath(String schemaName, String registrationId)
    {
        String safeId = registrationId.replaceAll("[^a-zA-Z0-9._-]", "_");
        return managedDirectory.resolve(schemaName + "-" + safeId + ".git").toAbsolutePath().normalize();
    }

    private static String catalogDirectoryName(String catalogName)
    {
        String safe = catalogName.replaceAll("[^a-zA-Z0-9._-]", "_");
        String hash = Hashing.sha256().hashString(catalogName, UTF_8).toString().substring(0, 12);
        return safe + "-" + hash;
    }

    private URI validateAndResolveLocalPath(String rawPath)
    {
        if (rawPath.indexOf('\0') >= 0) {
            throw new TrinoException(INVALID_ARGUMENTS, "local_path must not contain NUL characters");
        }
        if (!config.getAllowedSchemes().contains("file")) {
            throw new TrinoException(
                    INVALID_ARGUMENTS,
                    "local_path requires 'file' to be included in git.allowed-schemes");
        }
        Path path;
        try {
            path = Path.of(rawPath);
        }
        catch (RuntimeException e) {
            throw new TrinoException(INVALID_ARGUMENTS, "Invalid local_path: " + rawPath, e);
        }
        if (!path.isAbsolute()) {
            throw new TrinoException(INVALID_ARGUMENTS, "local_path must be an absolute path: " + rawPath);
        }
        return path.normalize().toUri();
    }

    private static void validateExistingLocalGitRepo(Path targetPath, String schemaName)
    {
        if (Files.isSymbolicLink(targetPath)) {
            throw new TrinoException(INVALID_ARGUMENTS, "Local repository path for '%s' must not be a symbolic link".formatted(schemaName));
        }
        if (!Files.exists(targetPath, NOFOLLOW_LINKS)) {
            throw new TrinoException(GIT_REPOSITORY_NOT_FOUND, "Local repository path does not exist for schema '%s'".formatted(schemaName));
        }
        if (!Files.isDirectory(targetPath, NOFOLLOW_LINKS)) {
            throw new TrinoException(INVALID_ARGUMENTS, "Local repository path for '%s' must be a directory".formatted(schemaName));
        }
        boolean isBare = Files.isRegularFile(targetPath.resolve(HEAD), NOFOLLOW_LINKS)
                && Files.isDirectory(targetPath.resolve("objects"), NOFOLLOW_LINKS);
        Path dotGit = targetPath.resolve(".git");
        boolean isWorktree = Files.isDirectory(dotGit, NOFOLLOW_LINKS)
                && !Files.isSymbolicLink(dotGit)
                && Files.isRegularFile(dotGit.resolve(HEAD), NOFOLLOW_LINKS)
                && Files.isDirectory(dotGit.resolve("objects"), NOFOLLOW_LINKS);
        if (!isBare && !isWorktree) {
            throw new TrinoException(
                    INVALID_ARGUMENTS,
                    "Local path for schema '%s' is not a valid bare repository or worktree".formatted(schemaName));
        }
    }

    private static List<String> validateStringList(Optional<List<String>> provided, String name, List<String> fallback)
    {
        if (provided.isEmpty()) {
            return fallback;
        }
        List<String> values = provided.orElseThrow();
        if (values.isEmpty() && name.equals(GitSchemaProperties.FETCH_REFSPECS)) {
            throw new TrinoException(INVALID_ARGUMENTS, "Schema property '%s' must not be empty".formatted(name));
        }
        for (String item : values) {
            if (item == null || item.isBlank()) {
                throw new TrinoException(INVALID_ARGUMENTS, "Schema property '%s' must not contain null or blank entries".formatted(name));
            }
        }
        return values.stream().map(String::strip).toList();
    }

    private FileChannel openRegistryLockFile()
            throws IOException
    {
        ensureParentDirectory(registryFile);
        Path lockFile = registryFile.resolveSibling(registryFile.getFileName() + ".lock");
        if (Files.isSymbolicLink(lockFile)) {
            throw new TrinoException(GIT_OPEN_ERROR, "Registry lock file must not be a symbolic link");
        }
        if (lockFile.getFileSystem().supportedFileAttributeViews().contains("posix")) {
            return FileChannel.open(lockFile, Set.of(CREATE, WRITE), PosixFilePermissions.asFileAttribute(FILE_OWNER_ONLY));
        }
        return FileChannel.open(lockFile, CREATE, WRITE);
    }

    private void ensureParentDirectory(Path file)
            throws IOException
    {
        Path parent = file.getParent();
        if (parent == null) {
            return;
        }
        if (parent.equals(cacheDirectory)) {
            GitRepositoryManager.ensureCacheDirectory(cacheDirectory);
            return;
        }
        if (parent.startsWith(cacheDirectory)) {
            GitRepositoryManager.ensureCacheDirectory(cacheDirectory);
            ensureOwnerOnlyDirectory(parent);
            return;
        }
        if (Files.isSymbolicLink(parent)) {
            throw new TrinoException(GIT_OPEN_ERROR, "Registry parent directory must not be a symbolic link");
        }
        if (!Files.exists(parent, NOFOLLOW_LINKS)) {
            Files.createDirectories(parent);
        }
    }

    private static void ensureOwnerOnlyDirectory(Path dir)
            throws IOException
    {
        boolean isPosix = dir.getFileSystem().supportedFileAttributeViews().contains("posix");
        if (!Files.exists(dir, NOFOLLOW_LINKS)) {
            if (isPosix) {
                Files.createDirectories(dir, PosixFilePermissions.asFileAttribute(OWNER_ONLY));
            }
            else {
                Files.createDirectories(dir);
            }
        }
        if (Files.isSymbolicLink(dir) || !Files.isDirectory(dir, NOFOLLOW_LINKS)) {
            throw new TrinoException(GIT_OPEN_ERROR, "Directory must be a real directory, not a symbolic link");
        }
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

    private record LoadedRegistry(Map<String, RepositorySpec> specs, Set<String> pendingManagedDeletes) {}

    record DropOutcome(
            boolean relockRequired,
            RepositorySpec droppedSpec,
            boolean sharedKey,
            Optional<Path> managedDirectoryToDelete)
    {
        static DropOutcome relockRequired(RepositorySpec spec)
        {
            return new DropOutcome(true, spec, false, Optional.empty());
        }

        static DropOutcome dropped(RepositorySpec droppedSpec, boolean sharedKey, Optional<Path> managedDirectoryToDelete)
        {
            return new DropOutcome(false, droppedSpec, sharedKey, managedDirectoryToDelete);
        }
    }

    record RegistryDocument(
            @JsonProperty("repositories") Map<String, RegistryEntry> repositories,
            @JsonProperty("pendingManagedDeletes") List<String> pendingManagedDeletes)
    {
        @JsonCreator
        RegistryDocument {}
    }

    record RegistryEntry(
            @JsonProperty("registrationId") String registrationId,
            @JsonProperty("url") String url,
            @JsonProperty("mode") String mode,
            @JsonProperty("credentialProfile") String credentialProfile,
            @JsonProperty("fetchIntervalMillis") Long fetchIntervalMillis,
            @JsonProperty("fetchInterval") String fetchInterval,
            @JsonProperty("fetchRefspecs") List<String> fetchRefspecs,
            @JsonProperty("cloneDepth") Integer cloneDepth,
            @JsonProperty("filter") String filter,
            @JsonProperty("writable") Boolean writable,
            @JsonProperty("protectedBranches") List<String> protectedBranches,
            @JsonProperty("managed") Boolean managed,
            @JsonProperty("defaultBranch") String defaultBranch)
    {
        @JsonCreator
        RegistryEntry {}
    }
}
