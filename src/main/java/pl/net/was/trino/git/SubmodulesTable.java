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

import com.google.common.collect.AbstractIterator;
import com.google.common.collect.ImmutableSet;
import io.trino.spi.TrinoException;
import org.eclipse.jgit.api.Git;
import org.eclipse.jgit.errors.ConfigInvalidException;
import org.eclipse.jgit.lib.BlobBasedConfig;
import org.eclipse.jgit.lib.FileMode;
import org.eclipse.jgit.lib.ObjectId;
import org.eclipse.jgit.lib.ObjectLoader;
import org.eclipse.jgit.lib.ObjectReader;
import org.eclipse.jgit.lib.Ref;
import org.eclipse.jgit.lib.Repository;
import org.eclipse.jgit.revwalk.RevCommit;
import org.eclipse.jgit.revwalk.RevWalk;
import org.eclipse.jgit.treewalk.TreeWalk;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;

import static io.trino.spi.type.VarcharType.VARCHAR;
import static org.eclipse.jgit.lib.Constants.OBJ_BLOB;
import static pl.net.was.trino.git.ColumnValues.writeOptionalString;
import static pl.net.was.trino.git.ColumnValues.writeString;
import static pl.net.was.trino.git.CommitWalks.walkCommits;
import static pl.net.was.trino.git.GitErrorCode.GIT_READ_ERROR;
import static pl.net.was.trino.git.TableColumn.column;

public class SubmodulesTable
        implements GitTableReader<SubmodulesTable.SubmoduleRow>
{
    private static final int MAX_GITMODULES_BYTES = 1024 * 1024;

    private static final List<TableColumn<SubmoduleRow>> COLUMNS = List.of(
            column("commit_id", VARCHAR, "Commit id", (row, out) -> writeString(out, row.commitId())),
            column("name", VARCHAR, "Submodule section name from .gitmodules, NULL if only a gitlink exists", (row, out) -> writeOptionalString(out, row.name())),
            column("path", VARCHAR, "Submodule path in the repository tree", (row, out) -> writeString(out, row.path())),
            column("url", VARCHAR, "Sanitized submodule URL from .gitmodules, NULL if absent", (row, out) -> writeOptionalString(out, row.url())),
            column("branch", VARCHAR, "Tracked submodule branch from .gitmodules, NULL if absent", (row, out) -> writeOptionalString(out, row.branch())),
            column("submodule_commit_id", VARCHAR, "Commit id recorded by the gitlink tree entry, NULL if absent", (row, out) -> writeOptionalString(out, row.submoduleCommitId())));

    record SubmoduleRow(
            String commitId,
            Optional<String> name,
            String path,
            Optional<String> url,
            Optional<String> branch,
            Optional<String> submoduleCommitId) {}

    private record GitmoduleConfig(String name, String path, Optional<String> url, Optional<String> branch) {}

    @Override
    public List<TableColumn<SubmoduleRow>> getColumns()
    {
        return COLUMNS;
    }

    @Override
    public RowIterator<SubmoduleRow> read(Git repo, List<Ref> refs, ScanFilter filter)
    {
        return new SubmodulesIterator(repo.getRepository(), refs, filter);
    }

    private static final class SubmodulesIterator
            extends AbstractIterator<SubmoduleRow>
            implements RowIterator<SubmoduleRow>
    {
        private final RevWalk revWalk;
        private final ObjectReader reader;
        private final Iterator<RevCommit> commits;
        private final Optional<Set<String>> paths;
        private final Optional<String> pathPrefix;
        private final Optional<List<String>> directoryTargets;
        private Iterator<SubmoduleRow> currentRows = Collections.emptyIterator();

        private SubmodulesIterator(Repository repository, List<Ref> refs, ScanFilter filter)
        {
            this.paths = filter.paths().map(ImmutableSet::copyOf);
            this.pathPrefix = filter.pathPrefix();
            if (filter.paths().isPresent()) {
                this.directoryTargets = Optional.of(List.copyOf(filter.paths().orElseThrow()));
            }
            else if (filter.pathPrefix().isPresent()) {
                this.directoryTargets = Optional.of(List.of(filter.pathPrefix().orElseThrow()));
            }
            else {
                this.directoryTargets = Optional.empty();
            }
            this.revWalk = new RevWalk(repository);
            this.revWalk.setRetainBody(false);
            this.reader = repository.newObjectReader();
            try {
                this.commits = walkCommits(revWalk, refs, filter.ids());
            }
            catch (Throwable t) {
                close();
                throw t;
            }
        }

        @Override
        protected SubmoduleRow computeNext()
        {
            while (!currentRows.hasNext()) {
                if (!commits.hasNext()) {
                    return endOfData();
                }
                RevCommit commit = commits.next();
                currentRows = readCommitSubmodules(commit).iterator();
            }
            return currentRows.next();
        }

        private List<SubmoduleRow> readCommitSubmodules(RevCommit commit)
        {
            String commitId = commit.getName();
            try {
                Map<String, List<GitmoduleConfig>> configByPath = readGitmodules(commit);
                Map<String, String> gitlinksByPath = readGitlinks(commit);
                if (configByPath.isEmpty() && gitlinksByPath.isEmpty()) {
                    return List.of();
                }
                TreeMap<String, Boolean> allPaths = new TreeMap<>();
                configByPath.keySet().forEach(path -> allPaths.put(path, Boolean.TRUE));
                gitlinksByPath.keySet().forEach(path -> allPaths.put(path, Boolean.TRUE));

                List<SubmoduleRow> rows = new ArrayList<>();
                for (String path : allPaths.keySet()) {
                    if (!matchesPathFilter(path)) {
                        continue;
                    }
                    Optional<String> gitlinkId = Optional.ofNullable(gitlinksByPath.get(path));
                    List<GitmoduleConfig> configs = configByPath.get(path);
                    if (configs == null || configs.isEmpty()) {
                        rows.add(new SubmoduleRow(commitId, Optional.empty(), path, Optional.empty(), Optional.empty(), gitlinkId));
                    }
                    else {
                        for (GitmoduleConfig config : configs) {
                            rows.add(new SubmoduleRow(commitId, Optional.of(config.name()), path, config.url(), config.branch(), gitlinkId));
                        }
                    }
                }
                return rows;
            }
            catch (IOException e) {
                throw new TrinoException(GIT_READ_ERROR, "Failed to read submodules for commit " + commitId, e);
            }
        }

        private Map<String, List<GitmoduleConfig>> readGitmodules(RevCommit commit)
                throws IOException
        {
            try (TreeWalk walk = TreeWalk.forPath(reader, ".gitmodules", commit.getTree())) {
                if (walk == null) {
                    return Map.of();
                }
                FileMode mode = walk.getFileMode(0);
                if (mode != FileMode.REGULAR_FILE && mode != FileMode.EXECUTABLE_FILE) {
                    return Map.of();
                }
                ObjectId blobId = walk.getObjectId(0);
                if (reader.getObjectSize(blobId, OBJ_BLOB) > MAX_GITMODULES_BYTES) {
                    return Map.of();
                }
                ObjectLoader loader = reader.open(blobId, OBJ_BLOB);
                if (loader.isLarge() || loader.getSize() > MAX_GITMODULES_BYTES) {
                    return Map.of();
                }
                BlobBasedConfig config;
                try {
                    config = new BlobBasedConfig(null, loader.getCachedBytes(MAX_GITMODULES_BYTES));
                }
                catch (ConfigInvalidException _) {
                    return Map.of();
                }
                Map<String, List<GitmoduleConfig>> byPath = new TreeMap<>();
                for (String name : config.getSubsections("submodule")) {
                    String rawPath = config.getString("submodule", name, "path");
                    if (rawPath == null || rawPath.isEmpty()) {
                        continue;
                    }
                    String normalizedPath = normalizeSubmodulePath(rawPath);
                    Optional<String> url = Optional.ofNullable(config.getString("submodule", name, "url"))
                            .map(ConfigTable::sanitizeUrlText);
                    Optional<String> branch = Optional.ofNullable(config.getString("submodule", name, "branch"));
                    byPath.computeIfAbsent(normalizedPath, _ -> new ArrayList<>())
                            .add(new GitmoduleConfig(name, normalizedPath, url, branch));
                }
                return byPath;
            }
        }

        private Map<String, String> readGitlinks(RevCommit commit)
                throws IOException
        {
            Map<String, String> gitlinks = new TreeMap<>();
            try (TreeWalk walk = new TreeWalk(reader)) {
                walk.reset(commit.getTree());
                walk.setRecursive(false);
                while (walk.next()) {
                    FileMode mode = walk.getFileMode(0);
                    String entryPath = walk.getPathString();
                    if (mode == FileMode.GITLINK) {
                        gitlinks.put(entryPath, walk.getObjectId(0).getName());
                    }
                    else if (mode == FileMode.TREE && shouldEnterDirectory(entryPath, walk.getRawPath())) {
                        walk.enterSubtree();
                    }
                }
            }
            return gitlinks;
        }

        private boolean shouldEnterDirectory(String dirPath, byte[] rawDirPath)
        {
            if (directoryTargets.isEmpty()) {
                return true;
            }
            return TreesTable.matchesPathTargets(dirPath, rawDirPath, true, directoryTargets.orElseThrow());
        }

        private boolean matchesPathFilter(String path)
        {
            if (paths.isPresent() && !paths.orElseThrow().contains(path)) {
                return false;
            }
            if (pathPrefix.isPresent()) {
                String dir = pathPrefix.orElseThrow();
                return path.equals(dir) || (path.startsWith(dir) && path.length() > dir.length() && path.charAt(dir.length()) == '/');
            }
            return true;
        }

        private static String normalizeSubmodulePath(String rawPath)
        {
            String path = rawPath;
            while (path.endsWith("/") && path.length() > 1) {
                path = path.substring(0, path.length() - 1);
            }
            return path;
        }

        @Override
        public void close()
        {
            try {
                reader.close();
            }
            finally {
                revWalk.close();
            }
        }
    }
}
