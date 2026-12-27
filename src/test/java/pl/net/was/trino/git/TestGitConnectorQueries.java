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
import io.trino.Session;
import io.trino.testing.AbstractTestQueryFramework;
import io.trino.testing.QueryRunner;
import org.eclipse.jgit.api.Git;
import org.eclipse.jgit.lib.CommitBuilder;
import org.eclipse.jgit.lib.FileMode;
import org.eclipse.jgit.lib.ObjectId;
import org.eclipse.jgit.lib.ObjectInserter;
import org.eclipse.jgit.lib.PersonIdent;
import org.eclipse.jgit.lib.RefUpdate;
import org.eclipse.jgit.lib.TreeFormatter;
import org.eclipse.jgit.revwalk.RevCommit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;

import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.Locale.ENGLISH;
import static org.assertj.core.api.Assertions.assertThat;
import static org.eclipse.jgit.lib.Constants.OBJ_BLOB;
import static pl.net.was.trino.git.TestingGitRepository.BINARY;
import static pl.net.was.trino.git.TestingGitRepository.DELETED;
import static pl.net.was.trino.git.TestingGitRepository.FEATURE_BRANCH;
import static pl.net.was.trino.git.TestingGitRepository.FEATURE_FILE;
import static pl.net.was.trino.git.TestingGitRepository.GUIDE;
import static pl.net.was.trino.git.TestingGitRepository.README;
import static pl.net.was.trino.git.TestingGitRepository.RENAMED_NEW;
import static pl.net.was.trino.git.TestingGitRepository.RENAMED_OLD;

final class TestGitConnectorQueries
        extends AbstractTestQueryFramework
{
    private TestingGitRepository repository;

    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        repository = closeAfterClass(new TestingGitRepository());
        return GitQueryRunner.builder(repository.getUri()).build();
    }

    @Test
    void testShowTables()
    {
        assertThat(query("SHOW TABLES"))
                .matches(
                        """
                        VALUES
                            VARCHAR 'branches',
                            VARCHAR 'commit_stats',
                            VARCHAR 'commits',
                            VARCHAR 'config',
                            VARCHAR 'diff_stats',
                            VARCHAR 'diffs',
                            VARCHAR 'files',
                            VARCHAR 'idents',
                            VARCHAR 'notes',
                            VARCHAR 'objects',
                            VARCHAR 'reflog',
                            VARCHAR 'refs',
                            VARCHAR 'submodules',
                            VARCHAR 'tags',
                            VARCHAR 'trees'
                        """);
    }

    @Test
    void testInformationSchemaQueries()
    {
        assertThat(query("SELECT table_name, table_type FROM information_schema.tables WHERE table_schema = 'default'"))
                .matches(
                        """
                        VALUES
                            (VARCHAR 'branches', VARCHAR 'BASE TABLE'),
                            (VARCHAR 'commit_stats', VARCHAR 'BASE TABLE'),
                            (VARCHAR 'commits', VARCHAR 'BASE TABLE'),
                            (VARCHAR 'config', VARCHAR 'BASE TABLE'),
                            (VARCHAR 'diff_stats', VARCHAR 'BASE TABLE'),
                            (VARCHAR 'diffs', VARCHAR 'BASE TABLE'),
                            (VARCHAR 'files', VARCHAR 'BASE TABLE'),
                            (VARCHAR 'idents', VARCHAR 'BASE TABLE'),
                            (VARCHAR 'notes', VARCHAR 'BASE TABLE'),
                            (VARCHAR 'objects', VARCHAR 'BASE TABLE'),
                            (VARCHAR 'reflog', VARCHAR 'BASE TABLE'),
                            (VARCHAR 'refs', VARCHAR 'BASE TABLE'),
                            (VARCHAR 'submodules', VARCHAR 'BASE TABLE'),
                            (VARCHAR 'tags', VARCHAR 'BASE TABLE'),
                            (VARCHAR 'trees', VARCHAR 'BASE TABLE')
                        """);
        assertThat(query("SELECT table_name FROM information_schema.tables WHERE table_schema = 'nonexistent'"))
                .returnsEmptyResult();
        assertThat(query("SELECT table_name, table_type FROM information_schema.tables WHERE table_schema = 'system'"))
                .matches("VALUES (VARCHAR 'repositories', VARCHAR 'BASE TABLE')");
        assertThat(query("SELECT table_name FROM information_schema.views WHERE table_schema = 'nonexistent'"))
                .returnsEmptyResult();
        assertThat(query("SELECT count(*) FROM information_schema.columns WHERE table_schema = 'system' AND table_name = 'repositories'"))
                .matches("VALUES BIGINT '14'");
    }

    @Test
    void testColumnComments()
    {
        assertThat(query("SELECT comment FROM information_schema.columns WHERE table_name = 'commits' AND column_name = 'message'"))
                .matches("VALUES VARCHAR 'Full commit message'");
        assertThat(query("SELECT count(*) FROM information_schema.columns WHERE table_schema = 'default' AND comment IS NULL"))
                .matches("VALUES BIGINT '0'");
    }

    @Test
    void testAuthorTime()
    {
        // the fixture makes every change 30 minutes before committing it
        assertThat(query("SELECT DISTINCT date_diff('minute', author_time, commit_time) FROM commits"))
                .matches("VALUES BIGINT '30'");
        assertThat(query("SELECT author_time FROM commits WHERE object_id = '%s'".formatted(id(repository.getInitialCommit()))))
                .matches("VALUES TIMESTAMP '2024-01-01 15:00:00 +05:30'");
    }

    @Test
    void testOutOfRangeTimezoneOffsetClampedToUtc(@TempDir Path tempDir)
            throws Exception
    {
        Path repoDir = tempDir.resolve("tz-repo");
        try (Git git = Git.init().setDirectory(repoDir.toFile()).setInitialBranch("main").call()) {
            PersonIdent plus15 = new PersonIdent("Alice", "alice@example.com", Instant.parse("2024-01-01T10:00:00Z"), ZoneOffset.ofHours(15));
            PersonIdent minus16 = new PersonIdent("Alice", "alice@example.com", Instant.parse("2024-01-01T11:00:00Z"), ZoneOffset.ofHours(-16));
            git.commit().setMessage("out of range tz").setAllowEmpty(true).setAuthor(plus15).setCommitter(minus16).setSign(false).call();
        }
        getQueryRunner().createCatalog("git_tz", "git", ImmutableMap.of(
                "git.url", repoDir.toUri().toString(),
                "git.allowed-schemes", "file",
                "git.cache-directory", tempDir.resolve("cache").toString()));
        assertThat(query("SELECT author_time, commit_time FROM git_tz.default.commits"))
                .matches("VALUES (TIMESTAMP '2024-01-01 10:00:00 UTC', TIMESTAMP '2024-01-01 11:00:00 UTC')");
    }

    @Test
    void testPost2038CommitTimeAndAdversarialPathRanges(@TempDir Path tempDir)
            throws Exception
    {
        Path repoDir = tempDir.resolve("y2038-repo");
        try (Git git = Git.init().setDirectory(repoDir.toFile()).setInitialBranch("main").call()) {
            Files.createDirectories(repoDir.resolve("dir"));
            Files.writeString(repoDir.resolve("dir/a.txt"), "a\n");
            Files.writeString(repoDir.resolve("dir0"), "b\n");
            Files.writeString(repoDir.resolve("dir0a"), "c\n");
            git.add().addFilepattern(".").call();
            // 2040-01-01T00:00:00Z exceeds signed 32-bit epoch seconds (2147483647)
            PersonIdent future = new PersonIdent("Alice", "alice@example.com", Instant.parse("2040-01-01T00:00:00Z"), ZoneOffset.UTC);
            git.commit().setMessage("future").setAuthor(future).setCommitter(future).setSign(false).call();
        }
        getQueryRunner().createCatalog("git_y2038", "git", ImmutableMap.of(
                "git.url", repoDir.toUri().toString(),
                "git.allowed-schemes", "file",
                "git.cache-directory", tempDir.resolve("cache").toString()));
        assertThat(query("SELECT count(*) FROM git_y2038.default.commits WHERE commit_time >= TIMESTAMP '2039-01-01 00:00:00 UTC'"))
                .matches("VALUES BIGINT '1'");
        assertThat(query("SELECT count(*) FROM git_y2038.default.commit_stats WHERE commit_time >= TIMESTAMP '2039-01-01 00:00:00 UTC'"))
                .matches("VALUES BIGINT '1'");
        assertThat(query("SELECT path_name FROM git_y2038.default.trees WHERE path_name >= 'dir/' AND path_name <= 'dir0'"))
                .matches("VALUES VARCHAR 'dir/a.txt', VARCHAR 'dir0'");
        assertThat(query("SELECT path_name FROM git_y2038.default.trees WHERE path_name >= 'dir/' AND path_name < 'dir0z'"))
                .matches("VALUES VARCHAR 'dir/a.txt', VARCHAR 'dir0', VARCHAR 'dir0a'");
    }

    @Test
    void testPathPushdown()
    {
        // pushdown must not change results, compared with the same filter that can't be pushed down
        for (String table : List.of("trees", "diff_stats")) {
            for (String path : List.of(GUIDE, RENAMED_NEW, "docs", "missing.txt", "/invalid")) {
                assertThat(query("SELECT * FROM %s WHERE path_name = '%s'".formatted(table, path)))
                        .matches("SELECT * FROM %s WHERE path_name || '' = '%s'".formatted(table, path));
            }
        }
        // renames are still detected
        assertThat(query("SELECT change_type FROM diff_stats WHERE path_name = '%s'".formatted(RENAMED_NEW)))
                .matches("VALUES VARCHAR 'renamed'");
        assertQueryStats(
                getSession(),
                "SELECT * FROM trees WHERE path_name = '%s'".formatted(GUIDE),
                queryStats -> assertThat(queryStats.getPhysicalInputPositions()).isLessThan((long) computeScalar("SELECT count(*) FROM trees")),
                _ -> {});
        // nullable path_name filters on diff_stats must preserve deleted files (path_name IS NULL)
        assertThat(query("SELECT old_path_name FROM diff_stats WHERE path_name IS NULL"))
                .matches("VALUES VARCHAR '%s'".formatted(DELETED));
        assertThat(query("SELECT count(*) FROM diff_stats WHERE path_name IS NULL OR path_name = '%s'".formatted(README)))
                .matches("SELECT count(*) FROM diff_stats WHERE coalesce(path_name, '') IN ('', '%s')".formatted(README));
    }

    @Test
    void testExtendedPushdownsAndLimit()
    {
        long totalTreeRows = (long) computeScalar("SELECT count(*) FROM trees");
        // depth pushdown skips subdirectories
        assertQueryStats(
                getSession(),
                "SELECT count(*) FROM trees WHERE depth = 0",
                queryStats -> assertThat(queryStats.getPhysicalInputPositions()).isLessThan(totalTreeRows),
                _ -> {});
        assertThat(query("SELECT count(*) FROM trees WHERE depth = 0"))
                .matches("SELECT count(*) FROM trees WHERE depth + 0 = 0");

        // path prefix LIKE pushdown prunes unrelated directories
        assertQueryStats(
                getSession(),
                "SELECT count(*) FROM trees WHERE path_name LIKE 'docs/%'",
                queryStats -> assertThat(queryStats.getPhysicalInputPositions()).isLessThan(totalTreeRows),
                _ -> {});
        assertThat(query("SELECT path_name FROM trees WHERE path_name LIKE 'docs/%'"))
                .matches("SELECT path_name FROM trees WHERE path_name || '' LIKE 'docs/%'");

        // branch and tag name pushdown
        assertQueryStats(
                getSession(),
                "SELECT name FROM branches WHERE name = 'refs/heads/main'",
                queryStats -> assertThat(queryStats.getPhysicalInputPositions()).isEqualTo(1),
                _ -> {});
        assertQueryStats(
                getSession(),
                "SELECT name FROM tags WHERE name = 'refs/tags/v1.0'",
                queryStats -> assertThat(queryStats.getPhysicalInputPositions()).isEqualTo(1),
                _ -> {});

        // diff_stats change_type pushdown
        assertQueryStats(
                getSession(),
                "SELECT path_name FROM diff_stats WHERE change_type = 'renamed'",
                queryStats -> assertThat(queryStats.getPhysicalInputPositions()).isEqualTo(1),
                _ -> {});

        // limit pushdown on commits stops commit walk early
        assertQueryStats(
                getSession(),
                "SELECT object_id FROM commits LIMIT 2",
                queryStats -> assertThat(queryStats.getPhysicalInputPositions()).isEqualTo(2),
                result -> assertThat(result.getRowCount()).isEqualTo(2));

        // commit_stats is a native table supporting object_id pushdown
        assertQueryStats(
                getSession(),
                "SELECT changed_files FROM commit_stats WHERE object_id = '%s'".formatted(id(repository.getEmptyCommit())),
                queryStats -> assertThat(queryStats.getPhysicalInputPositions()).isEqualTo(1),
                _ -> {});
    }

    @Test
    void testSixtyFourCharHexIdFilterReturnsEmpty()
    {
        String hex64 = "0".repeat(64);
        assertThat(query("SELECT count(*) FROM commits WHERE object_id = '%s'".formatted(hex64))).matches("VALUES BIGINT '0'");
        assertThat(query("SELECT count(*) FROM objects WHERE object_id = '%s'".formatted(hex64))).matches("VALUES BIGINT '0'");
        assertThat(query("SELECT count(*) FROM trees WHERE commit_id = '%s'".formatted(hex64))).matches("VALUES BIGINT '0'");
        assertThat(query("SELECT count(*) FROM diff_stats WHERE commit_id = '%s'".formatted(hex64))).matches("VALUES BIGINT '0'");
    }

    @Test
    void testPointLookupSkipsUnreachableDeletedBranchCommit(@TempDir Path cacheDirectory)
            throws Exception
    {
        try (TestingGitRepository upstream = new TestingGitRepository()) {
            getQueryRunner().createCatalog("git_reachability", "git", ImmutableMap.of(
                    "git.url", upstream.getUri().toString(),
                    "git.allowed-schemes", "file",
                    "git.cache-directory", cacheDirectory.toString(),
                    "git.fetch-interval", "1h"));
            String orphanId = id(upstream.getOrphanCommit());
            assertThat(query("SELECT count(*) FROM git_reachability.default.commits WHERE object_id = '%s'".formatted(orphanId)))
                    .matches("VALUES BIGINT '1'");

            upstream.deleteBranch("gh-pages");
            assertUpdate("CALL git_reachability.system.refresh()");

            assertThat(query("SELECT count(*) FROM git_reachability.default.commits WHERE object_id = '%s'".formatted(orphanId)))
                    .matches("VALUES BIGINT '0'");
            assertThat(query("SELECT count(*) FROM git_reachability.default.diff_stats WHERE commit_id = '%s'".formatted(orphanId)))
                    .matches("VALUES BIGINT '0'");
        }
    }

    @Test
    void testObjectIdPushdown()
            throws IOException
    {
        String blobId = blobId(repository.getInitialCommit(), README);
        assertThat(query("SELECT object_id FROM objects WHERE object_id = '%s'".formatted(blobId)))
                .matches("VALUES VARCHAR '%s'".formatted(blobId));
        // ids of missing objects and of commits don't match any blob
        assertThat(query("SELECT count(*) FROM objects WHERE object_id IN ('0123456789012345678901234567890123456789', '%s')".formatted(id(repository.getInitialCommit()))))
                .matches("VALUES BIGINT '0'");
        assertQueryStats(
                getSession(),
                "SELECT * FROM objects WHERE object_id = '%s'".formatted(blobId),
                queryStats -> assertThat(queryStats.getPhysicalInputPositions()).isEqualTo(1),
                _ -> {});
    }

    @Test
    void testCommits()
    {
        assertThat(query("SELECT object_id, author_name, author_email, committer_name, committer_email, message, tree_id, commit_time FROM commits"))
                .matches(
                        """
                        VALUES
                            (VARCHAR '%s', VARCHAR 'Alice', VARCHAR 'alice@example.com', VARCHAR 'Bob Builder', VARCHAR 'bob@example.com', VARCHAR 'Initial commit', VARCHAR '%s', TIMESTAMP '2024-01-01 15:30:00 +05:30'),
                            (VARCHAR '%s', VARCHAR 'Alice Example', VARCHAR 'alice@example.com', VARCHAR 'Bob Builder', VARCHAR 'bob@example.com', VARCHAR 'Describe the repository', VARCHAR '%s', TIMESTAMP '2024-01-01 16:30:00 +05:30'),
                            (VARCHAR '%s', VARCHAR 'Carol', VARCHAR 'carol@example.com', VARCHAR 'Bob Builder', VARCHAR 'bob@example.com', VARCHAR 'Add a feature', VARCHAR '%s', TIMESTAMP '2024-01-01 17:30:00 +05:30'),
                            (VARCHAR '%s', VARCHAR 'alice', VARCHAR 'alice@example.com', VARCHAR 'Bob Builder', VARCHAR 'bob@example.com', VARCHAR 'Rename a file and add a binary file', VARCHAR '%s', TIMESTAMP '2024-01-01 18:30:00 +05:30'),
                            (VARCHAR '%s', VARCHAR 'Alice', VARCHAR 'alice@example.com', VARCHAR 'Bob Builder', VARCHAR 'bob@example.com', VARCHAR 'Delete a file', VARCHAR '%s', TIMESTAMP '2024-01-01 19:30:00 +05:30'),
                            (VARCHAR '%s', VARCHAR 'Alice', VARCHAR 'alice@example.com', VARCHAR 'Bob Builder', VARCHAR 'bob@example.com', VARCHAR 'Merge branch ''feature''', VARCHAR '%s', TIMESTAMP '2024-01-01 20:30:00 +05:30'),
                            (VARCHAR '%s', VARCHAR 'Alice', VARCHAR 'alice@example.com', VARCHAR 'Bob Builder', VARCHAR 'bob@example.com', VARCHAR 'Empty commit', VARCHAR '%s', TIMESTAMP '2024-01-01 22:30:00 +05:30'),
                            (VARCHAR '%s', VARCHAR 'Carol', VARCHAR 'carol@example.com', VARCHAR 'Bob Builder', VARCHAR 'bob@example.com', VARCHAR 'Start an orphan branch with an empty tree', VARCHAR '%s', TIMESTAMP '2024-01-01 23:30:00 +05:30')
                        """.formatted(
                                id(repository.getInitialCommit()),
                                treeId(repository.getInitialCommit()),
                                id(repository.getUpdateCommit()),
                                treeId(repository.getUpdateCommit()),
                                id(repository.getFeatureCommit()),
                                treeId(repository.getFeatureCommit()),
                                id(repository.getRenameCommit()),
                                treeId(repository.getRenameCommit()),
                                id(repository.getDeleteCommit()),
                                treeId(repository.getDeleteCommit()),
                                id(repository.getMergeCommit()),
                                treeId(repository.getMergeCommit()),
                                id(repository.getEmptyCommit()),
                                treeId(repository.getEmptyCommit()),
                                id(repository.getOrphanCommit()),
                                treeId(repository.getOrphanCommit())));
    }

    @Test
    void testCommitsFilterByObjectId()
    {
        assertThat(query("SELECT object_id, message FROM commits WHERE object_id = '%s'".formatted(id(repository.getMergeCommit()))))
                .matches("VALUES (VARCHAR '%s', VARCHAR 'Merge branch ''feature''')".formatted(id(repository.getMergeCommit())));
    }

    @Test
    void testCommitsParents()
    {
        assertThat(query("SELECT object_id, parents FROM commits WHERE object_id IN ('%s', '%s', '%s')".formatted(
                id(repository.getInitialCommit()),
                id(repository.getUpdateCommit()),
                id(repository.getMergeCommit()))))
                .matches(
                        """
                        VALUES
                            (VARCHAR '%s', CAST(ARRAY[] AS array(varchar))),
                            (VARCHAR '%s', ARRAY[VARCHAR '%s']),
                            (VARCHAR '%s', ARRAY[VARCHAR '%s', VARCHAR '%s'])
                        """.formatted(
                                id(repository.getInitialCommit()),
                                id(repository.getUpdateCommit()),
                                id(repository.getInitialCommit()),
                                id(repository.getMergeCommit()),
                                id(repository.getDeleteCommit()),
                                id(repository.getFeatureCommit())));
    }

    @Test
    void testCommitsFilterByUppercaseObjectId()
    {
        assertThat(query("SELECT object_id FROM commits WHERE object_id = '%s'".formatted(id(repository.getMergeCommit()).toUpperCase(ENGLISH))))
                .returnsEmptyResult();
    }

    @Test
    void testCommitsFilterByAbbreviatedObjectId()
    {
        assertThat(query("SELECT object_id FROM commits WHERE object_id = '%s'".formatted(id(repository.getMergeCommit()).substring(0, 7))))
                .returnsEmptyResult();
    }

    @Test
    void testCommitsCombinedFilters()
    {
        assertThat(query(
                """
                SELECT object_id
                FROM commits
                WHERE object_id IN ('%s', '%s')
                AND object_id IN (SELECT object_id FROM commits WHERE message = 'Empty commit')
                """.formatted(id(repository.getInitialCommit()), id(repository.getEmptyCommit()))))
                .matches("VALUES VARCHAR '%s'".formatted(id(repository.getEmptyCommit())));
    }

    @Test
    void testBranches()
    {
        assertThat(query("SELECT name, object_id, is_merged FROM branches"))
                .matches(
                        """
                        VALUES
                            (VARCHAR 'refs/heads/main', VARCHAR '%s', true),
                            (VARCHAR 'refs/heads/feature', VARCHAR '%s', true),
                            (VARCHAR 'refs/heads/gh-pages', VARCHAR '%s', false)
                        """.formatted(
                                id(repository.getEmptyCommit()),
                                id(repository.getFeatureCommit()),
                                id(repository.getOrphanCommit())));
    }

    @Test
    void testRefreshProcedure(@TempDir Path cacheDirectory)
            throws Exception
    {
        try (TestingGitRepository upstream = new TestingGitRepository()) {
            getQueryRunner().createCatalog("git_refreshed", "git", ImmutableMap.of(
                    "git.url", upstream.getUri().toString(),
                    "git.allowed-schemes", "file",
                    "git.cache-directory", cacheDirectory.toString(),
                    "git.fetch-interval", "1h"));
            String mainBranch = "SELECT object_id FROM git_refreshed.default.branches WHERE name = 'refs/heads/main'";
            RevCommit oldCommit = upstream.getEmptyCommit();
            assertThat(query(mainBranch)).matches("VALUES VARCHAR '%s'".formatted(id(oldCommit)));

            RevCommit newCommit = upstream.addEmptyCommit("A commit pushed after the clone");
            assertThat(query(mainBranch)).matches("VALUES VARCHAR '%s'".formatted(id(oldCommit)));

            assertUpdate("CALL git_refreshed.system.refresh()");
            assertThat(query(mainBranch)).matches("VALUES VARCHAR '%s'".formatted(id(newCommit)));

            assertUpdate("CALL git_refreshed.system.refresh('default')");
            assertQueryFails("CALL git_refreshed.system.refresh('unknown')", "Unknown schema: unknown");
        }
    }

    @Test
    void testBranchesFollowUpstream(@TempDir Path cacheDirectory)
            throws Exception
    {
        try (TestingGitRepository upstream = new TestingGitRepository()) {
            getQueryRunner().createCatalog("git_upstream", "git", ImmutableMap.of(
                    "git.url", upstream.getUri().toString(),
                    "git.allowed-schemes", "file",
                    "git.cache-directory", cacheDirectory.toString(),
                    "git.fetch-interval", "0s"));
            assertThat(query("SELECT count(*) FROM git_upstream.default.branches WHERE name LIKE '%/feature'"))
                    .matches("VALUES BIGINT '1'");

            RevCommit newCommit = upstream.addEmptyCommit("A commit pushed after the clone");
            upstream.deleteBranch(FEATURE_BRANCH);

            assertThat(query("SELECT count(*) FROM git_upstream.default.branches WHERE name LIKE '%/feature'"))
                    .matches("VALUES BIGINT '0'");
            assertThat(query("SELECT DISTINCT object_id FROM git_upstream.default.branches WHERE name LIKE '%/main'"))
                    .matches("VALUES VARCHAR '%s'".formatted(id(newCommit)));
        }
    }

    @Test
    void testTags()
    {
        assertThat(query("SELECT name, object_id, tag_time FROM tags"))
                .matches(
                        """
                        VALUES
                            (VARCHAR 'refs/tags/v0.1', VARCHAR '%s', NULL),
                            (VARCHAR 'refs/tags/v1.0', VARCHAR '%s', TIMESTAMP '2024-01-01 21:30:00 +05:30')
                        """.formatted(id(repository.getInitialCommit()), repository.getAnnotatedTagId().name()));
    }

    @Test
    void testTagsCommitId()
    {
        assertThat(query("SELECT name, commit_id FROM tags"))
                .matches(
                        """
                        VALUES
                            (VARCHAR 'refs/tags/v0.1', VARCHAR '%s'),
                            (VARCHAR 'refs/tags/v1.0', VARCHAR '%s')
                        """.formatted(id(repository.getInitialCommit()), id(repository.getMergeCommit())));
    }

    @Test
    void testTreesForCommit()
            throws IOException
    {
        RevCommit commit = repository.getEmptyCommit();
        assertThat(query("SELECT commit_id, file_mode, mode, object_id, file_name, path_name, depth FROM trees WHERE commit_id = '%s'".formatted(id(commit))))
                .matches(
                        """
                        VALUES
                            (VARCHAR '%1$s', VARCHAR 'file', VARCHAR '100644', VARCHAR '%2$s', VARCHAR 'README.md', VARCHAR 'README.md', 0),
                            (VARCHAR '%1$s', VARCHAR 'directory', VARCHAR '040000', VARCHAR '%7$s', VARCHAR 'docs', VARCHAR 'docs', 0),
                            (VARCHAR '%1$s', VARCHAR 'file', VARCHAR '100644', VARCHAR '%3$s', VARCHAR 'guide.md', VARCHAR 'docs/guide.md', 1),
                            (VARCHAR '%1$s', VARCHAR 'file', VARCHAR '100644', VARCHAR '%4$s', VARCHAR 'feature.txt', VARCHAR 'feature.txt', 0),
                            (VARCHAR '%1$s', VARCHAR 'file', VARCHAR '100644', VARCHAR '%5$s', VARCHAR 'image.bin', VARCHAR 'image.bin', 0),
                            (VARCHAR '%1$s', VARCHAR 'file', VARCHAR '100644', VARCHAR '%6$s', VARCHAR 'new-name.txt', VARCHAR 'new-name.txt', 0)
                        """.formatted(
                                id(commit),
                                blobId(commit, README),
                                blobId(commit, GUIDE),
                                blobId(commit, FEATURE_FILE),
                                blobId(commit, BINARY),
                                blobId(commit, RENAMED_NEW),
                                blobId(commit, "docs")));
    }

    @Test
    void testTreesForAllCommits()
    {
        assertThat(query("SELECT commit_id, count(*) FROM trees GROUP BY commit_id"))
                .matches(
                        """
                        VALUES
                            (VARCHAR '%s', BIGINT '5'),
                            (VARCHAR '%s', BIGINT '5'),
                            (VARCHAR '%s', BIGINT '6'),
                            (VARCHAR '%s', BIGINT '6'),
                            (VARCHAR '%s', BIGINT '5'),
                            (VARCHAR '%s', BIGINT '6'),
                            (VARCHAR '%s', BIGINT '6')
                        """.formatted(
                                id(repository.getInitialCommit()),
                                id(repository.getUpdateCommit()),
                                id(repository.getFeatureCommit()),
                                id(repository.getRenameCommit()),
                                id(repository.getDeleteCommit()),
                                id(repository.getMergeCommit()),
                                id(repository.getEmptyCommit())));
    }

    @Test
    void testTreesFilterByCommitIdAndObjectId()
            throws IOException
    {
        assertThat(query("SELECT commit_id, path_name FROM trees WHERE commit_id IN ('%s', '%s') AND object_id = '%s'".formatted(
                id(repository.getInitialCommit()),
                id(repository.getEmptyCommit()),
                blobId(repository.getInitialCommit(), README))))
                .matches("VALUES (VARCHAR '%s', VARCHAR 'README.md')".formatted(id(repository.getInitialCommit())));
    }

    @Test
    void testTreesFilterByObjectId()
            throws IOException
    {
        assertThat(query("SELECT commit_id FROM trees WHERE object_id = '%s'".formatted(blobId(repository.getInitialCommit(), README))))
                .matches("VALUES VARCHAR '%s'".formatted(id(repository.getInitialCommit())));
    }

    @Test
    void testObjects()
            throws IOException
    {
        assertThat(query("SELECT object_id FROM objects"))
                .matches("VALUES VARCHAR '%s', VARCHAR '%s', VARCHAR '%s', VARCHAR '%s', VARCHAR '%s', VARCHAR '%s', VARCHAR '%s'".formatted(
                        blobId(repository.getInitialCommit(), README),
                        blobId(repository.getUpdateCommit(), README),
                        blobId(repository.getInitialCommit(), GUIDE),
                        blobId(repository.getInitialCommit(), RENAMED_OLD),
                        blobId(repository.getInitialCommit(), DELETED),
                        blobId(repository.getFeatureCommit(), FEATURE_FILE),
                        blobId(repository.getRenameCommit(), BINARY)));
        assertThat(query("SELECT contents FROM objects WHERE object_id = '%s'".formatted(blobId(repository.getRenameCommit(), BINARY))))
                .matches("VALUES X'89504e4700000000fffe0001'");
    }

    @Test
    void testDiffStatsModifiedFile()
    {
        assertThat(query("SELECT commit_id, old_commit_id, path_name, old_path_name, change_type, added_lines, deleted_lines FROM diff_stats WHERE commit_id = '%s'".formatted(
                id(repository.getUpdateCommit()))))
                .matches("VALUES (VARCHAR '%s', VARCHAR '%s', VARCHAR 'README.md', VARCHAR 'README.md', VARCHAR 'modified', 3, 0)".formatted(
                        id(repository.getUpdateCommit()),
                        id(repository.getInitialCommit())));
    }

    @Test
    void testDiffStatsJoinObjects()
            throws IOException
    {
        assertThat(query("SELECT d.path_name, o.object_id FROM diff_stats d JOIN objects o ON d.object_id = o.object_id WHERE d.commit_id = '%s'".formatted(
                id(repository.getUpdateCommit()))))
                .matches("VALUES (VARCHAR 'README.md', VARCHAR '%s')".formatted(blobId(repository.getUpdateCommit(), README)));
    }

    @Test
    void testDiffStatsRootCommit()
    {
        assertThat(query("SELECT old_commit_id, path_name, change_type, added_lines, deleted_lines FROM diff_stats WHERE commit_id = '%s'".formatted(
                id(repository.getInitialCommit()))))
                .matches(
                        """
                        VALUES
                            (CAST(NULL AS varchar), VARCHAR 'README.md', VARCHAR 'added', 1, 0),
                            (CAST(NULL AS varchar), VARCHAR 'docs/guide.md', VARCHAR 'added', 3, 0),
                            (CAST(NULL AS varchar), VARCHAR 'old-name.txt', VARCHAR 'added', 3, 0),
                            (CAST(NULL AS varchar), VARCHAR 'to-delete.txt', VARCHAR 'added', 1, 0)
                        """);
    }

    @Test
    void testDiffStatsMergeCommitComparesWithFirstParent()
    {
        assertThat(query("SELECT old_commit_id, path_name, change_type, added_lines, deleted_lines FROM diff_stats WHERE commit_id = '%s'".formatted(
                id(repository.getMergeCommit()))))
                .matches("VALUES (VARCHAR '%s', VARCHAR 'feature.txt', VARCHAR 'added', 1, 0)".formatted(id(repository.getDeleteCommit())));
    }

    @Test
    void testDiffStatsComparesWithParent()
    {
        assertThat(query("SELECT old_commit_id, path_name, change_type FROM diff_stats WHERE commit_id = '%s'".formatted(
                id(repository.getRenameCommit()))))
                .matches(
                        """
                        VALUES
                            (VARCHAR '%1$s', VARCHAR 'new-name.txt', VARCHAR 'renamed'),
                            (VARCHAR '%1$s', VARCHAR 'image.bin', VARCHAR 'added')
                        """.formatted(id(repository.getUpdateCommit())));
    }

    @Test
    void testDiffStatsAddedFile()
            throws IOException
    {
        assertThat(query("SELECT object_id, path_name, old_path_name, change_type FROM diff_stats WHERE commit_id = '%s'".formatted(
                id(repository.getFeatureCommit()))))
                .matches("VALUES (VARCHAR '%s', VARCHAR 'feature.txt', CAST(NULL AS varchar), VARCHAR 'added')".formatted(blobId(repository.getFeatureCommit(), FEATURE_FILE)));
    }

    @Test
    void testDiffStatsBinaryFile()
    {
        assertThat(query("SELECT change_type, added_lines, deleted_lines FROM diff_stats WHERE path_name = 'image.bin'"))
                .matches("VALUES (VARCHAR 'added', CAST(NULL AS integer), CAST(NULL AS integer))");
    }

    @Test
    void testDiffStatsDeletedFile()
            throws IOException
    {
        assertThat(query("SELECT object_id, old_object_id, path_name, old_path_name, change_type FROM diff_stats WHERE commit_id = '%s'".formatted(
                id(repository.getDeleteCommit()))))
                .matches("VALUES (CAST(NULL AS varchar), VARCHAR '%s', CAST(NULL AS varchar), VARCHAR 'to-delete.txt', VARCHAR 'deleted')".formatted(blobId(repository.getInitialCommit(), DELETED)));
    }

    @Test
    void testIdents()
    {
        assertThat(query("SELECT email, name, extra_emails, extra_names FROM idents"))
                .matches(
                        """
                        VALUES
                            (VARCHAR 'alice@example.com', VARCHAR 'Alice', CAST(ARRAY[] AS array(varchar)), ARRAY[VARCHAR 'Alice Example', VARCHAR 'alice']),
                            (VARCHAR 'bob@example.com', VARCHAR 'Bob Builder', CAST(ARRAY[] AS array(varchar)), CAST(ARRAY[] AS array(varchar))),
                            (VARCHAR 'carol@example.com', VARCHAR 'Carol', CAST(ARRAY[] AS array(varchar)), CAST(ARRAY[] AS array(varchar)))
                        """);
    }

    @Test
    void testCommitStatsSimilarityOfRenamesOnly()
    {
        assertThat(query("SELECT similarity_score, array_sort(change_types) FROM commit_stats WHERE object_id = '%s'".formatted(id(repository.getRenameCommit()))))
                .matches("VALUES (DOUBLE '100', ARRAY[VARCHAR 'added', VARCHAR 'renamed'])");
        assertThat(query("SELECT similarity_score, change_types FROM commit_stats WHERE object_id = '%s'".formatted(id(repository.getUpdateCommit()))))
                .matches("VALUES (CAST(NULL AS double), ARRAY[VARCHAR 'modified'])");
    }

    @Test
    void testCommitStatsIncludesAllCommits()
    {
        assertThat(query("SELECT count(*) FROM commit_stats"))
                .matches("VALUES BIGINT '8'");
        assertThat(query("SELECT changed_files FROM commit_stats WHERE object_id = '%s'".formatted(id(repository.getEmptyCommit()))))
                .matches("VALUES BIGINT '0'");
    }

    @Test
    void testCommitStatsMatchesCommitsLeftJoinDiffStats()
    {
        assertThat(query(
                """
                SELECT
                    object_id,
                    author_name,
                    author_email,
                    committer_name,
                    committer_email,
                    message,
                    parents,
                    tree_id,
                    commit_time,
                    author_time,
                    added_lines,
                    deleted_lines,
                    changed_files,
                    similarity_score,
                    array_sort(change_types)
                FROM commit_stats
                """))
                .matches(
                        """
                        SELECT
                            c.object_id,
                            c.author_name,
                            c.author_email,
                            c.committer_name,
                            c.committer_email,
                            c.message,
                            c.parents,
                            c.tree_id,
                            c.commit_time,
                            c.author_time,
                            coalesce(d.added_lines, BIGINT '0'),
                            coalesce(d.deleted_lines, BIGINT '0'),
                            coalesce(d.changed_files, BIGINT '0'),
                            d.similarity_score,
                            coalesce(d.change_types, CAST(ARRAY[] AS array(varchar)))
                        FROM commits c
                        LEFT JOIN (
                            SELECT
                                commit_id,
                                coalesce(sum(CAST(added_lines AS bigint)), BIGINT '0') AS added_lines,
                                coalesce(sum(CAST(deleted_lines AS bigint)), BIGINT '0') AS deleted_lines,
                                count(*) AS changed_files,
                                avg(CASE WHEN change_type IN ('renamed', 'copied') THEN CAST(similarity_score AS double) END) AS similarity_score,
                                array_sort(array_agg(change_type)) AS change_types
                            FROM diff_stats
                            GROUP BY commit_id
                        ) d ON c.object_id = d.commit_id
                        """);
    }

    @Test
    void testEmptyRepositoryAllTables(@TempDir Path tempDir)
            throws Exception
    {
        Path repoDir = tempDir.resolve("empty-repo");
        Git.init().setDirectory(repoDir.toFile()).setInitialBranch("main").call().close();
        getQueryRunner().createCatalog("git_empty", "git", ImmutableMap.of(
                "git.url", repoDir.toUri().toString(),
                "git.allowed-schemes", "file",
                "git.cache-directory", tempDir.resolve("cache").toString()));

        for (String table : List.of("branches", "commit_stats", "commits", "diff_stats", "idents", "objects", "tags", "trees")) {
            assertThat(query("SELECT count(*) FROM git_empty.default." + table))
                    .matches("VALUES BIGINT '0'");
        }
    }

    @Test
    void testZeroColumnProjectionAndSmallLimits()
    {
        assertThat(query("SELECT count(*) FROM branches")).matches("VALUES BIGINT '3'");
        assertThat(query("SELECT count(*) FROM commit_stats")).matches("VALUES BIGINT '8'");
        assertThat(query("SELECT count(*) FROM commits")).matches("VALUES BIGINT '8'");
        assertThat(query("SELECT count(*) FROM diff_stats")).matches("VALUES BIGINT '10'");
        assertThat(query("SELECT count(*) FROM idents")).matches("VALUES BIGINT '3'");
        assertThat(query("SELECT count(*) FROM objects")).matches("VALUES BIGINT '7'");
        assertThat(query("SELECT count(*) FROM tags")).matches("VALUES BIGINT '2'");
        assertThat(query("SELECT count(*) FROM trees")).matches("VALUES BIGINT '39'");

        for (String table : List.of("branches", "commit_stats", "commits", "diff_stats", "idents", "objects", "tags", "trees")) {
            assertThat(query("SELECT * FROM " + table + " LIMIT 0")).returnsEmptyResult();
            assertThat(query("SELECT count(*) FROM (SELECT * FROM " + table + " LIMIT 1)")).matches("VALUES BIGINT '1'");
        }
    }

    @Test
    void testDeletedLinesOctopusMergeAndSubmodule(@TempDir Path tempDir)
            throws Exception
    {
        Path repoDir = tempDir.resolve("edge-repo");
        ObjectId deleteCommitId;
        ObjectId octopusCommitId;
        ObjectId subAddCommitId;
        ObjectId subUpdateCommitId;
        ObjectId parent1Id;
        ObjectId parent2Id;
        ObjectId parent3Id;
        ObjectId subCommit1 = ObjectId.fromString("1111111111111111111111111111111111111111");
        ObjectId subCommit2 = ObjectId.fromString("2222222222222222222222222222222222222222");

        try (Git git = Git.init().setDirectory(repoDir.toFile()).setInitialBranch("main").call();
                ObjectInserter inserter = git.getRepository().newObjectInserter()) {
            PersonIdent ident = new PersonIdent("Alice", "alice@example.com", Instant.parse("2024-06-01T10:00:00Z"), ZoneOffset.UTC);

            // commit 1: create multi-line files
            Files.writeString(repoDir.resolve("keep.txt"), "line1\nline2\nline3\nline4\n");
            Files.writeString(repoDir.resolve("remove.txt"), "del1\ndel2\ndel3\n");
            git.add().addFilepattern(".").call();
            RevCommit base = git.commit().setMessage("base").setAuthor(ident).setCommitter(ident).setSign(false).call();

            // commit 2: remove 2 lines from keep.txt (+1/-2) and delete 3-line remove.txt (+0/-3)
            Files.writeString(repoDir.resolve("keep.txt"), "line1\nline2-edited\nline4\n");
            Files.delete(repoDir.resolve("remove.txt"));
            git.add().addFilepattern("keep.txt").call();
            git.rm().addFilepattern("remove.txt").call();
            RevCommit deleteCommit = git.commit().setMessage("delete lines").setAuthor(ident).setCommitter(ident).setSign(false).call();
            deleteCommitId = deleteCommit.getId();

            // 3 parents for an octopus merge
            parent1Id = deleteCommitId;
            parent2Id = insertCommit(inserter, base.getTree(), List.of(base.getId()), ident, "branch2");
            parent3Id = insertCommit(inserter, base.getTree(), List.of(base.getId()), ident, "branch3");

            ObjectId blob = inserter.insert(OBJ_BLOB, "octopus\n".getBytes(UTF_8));
            TreeFormatter octopusTree = new TreeFormatter();
            octopusTree.append("keep.txt", FileMode.REGULAR_FILE, blob);
            ObjectId octopusTreeId = inserter.insert(octopusTree);
            octopusCommitId = insertCommit(inserter, octopusTreeId, List.of(parent1Id, parent2Id, parent3Id), ident, "octopus merge");

            // submodule (GITLINK 160000) add and pointer update
            TreeFormatter subAddTree = new TreeFormatter();
            subAddTree.append("keep.txt", FileMode.REGULAR_FILE, blob);
            subAddTree.append("sub", FileMode.GITLINK, subCommit1);
            ObjectId subAddTreeId = inserter.insert(subAddTree);
            subAddCommitId = insertCommit(inserter, subAddTreeId, List.of(octopusCommitId), ident, "add submodule");

            TreeFormatter subUpdateTree = new TreeFormatter();
            subUpdateTree.append("keep.txt", FileMode.REGULAR_FILE, blob);
            subUpdateTree.append("sub", FileMode.GITLINK, subCommit2);
            ObjectId subUpdateTreeId = inserter.insert(subUpdateTree);
            subUpdateCommitId = insertCommit(inserter, subUpdateTreeId, List.of(subAddCommitId), ident, "update submodule");
            inserter.flush();

            RefUpdate refUpdate = git.getRepository().updateRef("refs/heads/main");
            refUpdate.setNewObjectId(subUpdateCommitId);
            refUpdate.setForceUpdate(true);
            assertThat(refUpdate.forceUpdate()).isEqualTo(RefUpdate.Result.FORCED);
        }

        getQueryRunner().createCatalog("git_edges", "git", ImmutableMap.of(
                "git.url", repoDir.toUri().toString(),
                "git.allowed-schemes", "file",
                "git.cache-directory", tempDir.resolve("cache").toString()));

        // deleted_lines > 0 on both modified and deleted files
        assertThat(query("SELECT path_name, old_path_name, change_type, added_lines, deleted_lines FROM git_edges.default.diff_stats WHERE commit_id = '%s'".formatted(deleteCommitId.name())))
                .matches(
                        """
                        VALUES
                            (VARCHAR 'keep.txt', VARCHAR 'keep.txt', VARCHAR 'modified', 1, 2),
                            (CAST(NULL AS varchar), VARCHAR 'remove.txt', VARCHAR 'deleted', 0, 3)
                        """);
        assertThat(query("SELECT added_lines, deleted_lines, changed_files FROM git_edges.default.commit_stats WHERE object_id = '%s'".formatted(deleteCommitId.name())))
                .matches("VALUES (BIGINT '1', BIGINT '5', BIGINT '2')");

        // octopus merge preserves all 3 parents in order and diffs against first parent
        assertThat(query("SELECT parents FROM git_edges.default.commits WHERE object_id = '%s'".formatted(octopusCommitId.name())))
                .matches("VALUES ARRAY[VARCHAR '%s', VARCHAR '%s', VARCHAR '%s']".formatted(parent1Id.name(), parent2Id.name(), parent3Id.name()));
        assertThat(query("SELECT old_commit_id, path_name, change_type, added_lines, deleted_lines FROM git_edges.default.diff_stats WHERE commit_id = '%s'".formatted(octopusCommitId.name())))
                .matches("VALUES (VARCHAR '%s', VARCHAR 'keep.txt', VARCHAR 'modified', 1, 3)".formatted(parent1Id.name()));

        // submodule entries in trees and diff_stats
        assertThat(query("SELECT file_mode, mode, object_id FROM git_edges.default.trees WHERE commit_id = '%s' AND path_name = 'sub'".formatted(subAddCommitId.name())))
                .matches("VALUES (VARCHAR 'submodule', VARCHAR '160000', VARCHAR '%s')".formatted(subCommit1.name()));
        assertThat(query("SELECT path_name, change_type, added_lines, deleted_lines FROM git_edges.default.diff_stats WHERE commit_id = '%s'".formatted(subAddCommitId.name())))
                .matches("VALUES (VARCHAR 'sub', VARCHAR 'added', 1, 0)");
        assertThat(query("SELECT path_name, change_type, added_lines, deleted_lines FROM git_edges.default.diff_stats WHERE commit_id = '%s'".formatted(subUpdateCommitId.name())))
                .matches("VALUES (VARCHAR 'sub', VARCHAR 'modified', 1, 1)");
    }

    @Test
    void testShowStatsRefreshesAfterUpstreamChange(@TempDir Path cacheDirectory)
            throws Exception
    {
        try (TestingGitRepository upstream = new TestingGitRepository()) {
            getQueryRunner().createCatalog("git_stats_fresh", "git", ImmutableMap.of(
                    "git.url", upstream.getUri().toString(),
                    "git.allowed-schemes", "file",
                    "git.cache-directory", cacheDirectory.toString(),
                    "git.fetch-interval", "0s"));

            assertThat(computeActual("SHOW STATS FOR git_stats_fresh.default.commits").getMaterializedRows())
                    .filteredOn(row -> row.getField(0) == null)
                    .extracting(row -> row.getField(4))
                    .containsExactly(8.0);

            upstream.addEmptyCommit("Stats freshness commit");

            // repeated SHOW STATS without an intervening table scan must pick up the new commit
            assertThat(computeActual("SHOW STATS FOR git_stats_fresh.default.commits").getMaterializedRows())
                    .filteredOn(row -> row.getField(0) == null)
                    .extracting(row -> row.getField(4))
                    .containsExactly(9.0);
        }
    }

    @Test
    void testWriteSessionPropertiesRegistered()
    {
        assertThat(computeActual("SHOW SESSION LIKE 'git.%'").getMaterializedRows())
                .extracting(row -> row.getField(0))
                .containsExactlyInAnyOrder(
                        "git.branch",
                        "git.commit_message",
                        "git.author_name",
                        "git.author_email",
                        "git.push",
                        "git.allow_empty_commit",
                        "git.create_branch_if_missing",
                        "git.allow_force_update");

        assertQuerySucceeds(
                Session.builder(getSession())
                        .setCatalogSessionProperty("git", "branch", "feature/test")
                        .setCatalogSessionProperty("git", "commit_message", "Add test")
                        .setCatalogSessionProperty("git", "author_name", "Jane Doe")
                        .setCatalogSessionProperty("git", "author_email", "jane@example.com")
                        .setCatalogSessionProperty("git", "push", "false")
                        .setCatalogSessionProperty("git", "allow_empty_commit", "true")
                        .setCatalogSessionProperty("git", "create_branch_if_missing", "true")
                        .setCatalogSessionProperty("git", "allow_force_update", "true")
                        .build(),
                "SELECT count(*) FROM branches");

        assertQueryFails(
                Session.builder(getSession())
                        .setCatalogSessionProperty("git", "branch", "invalid..branch")
                        .build(),
                "SELECT count(*) FROM branches",
                ".*Invalid branch session property.*");
    }

    private static ObjectId insertCommit(ObjectInserter inserter, ObjectId treeId, List<ObjectId> parents, PersonIdent ident, String message)
            throws IOException
    {
        CommitBuilder builder = new CommitBuilder();
        builder.setTreeId(treeId);
        builder.setParentIds(parents);
        builder.setAuthor(ident);
        builder.setCommitter(ident);
        builder.setMessage(message);
        return inserter.insert(builder);
    }

    private String blobId(RevCommit commit, String path)
            throws IOException
    {
        return repository.getBlobId(commit, path).name();
    }

    private static String id(RevCommit commit)
    {
        return commit.name();
    }

    private static String treeId(RevCommit commit)
    {
        return commit.getTree().name();
    }
}
