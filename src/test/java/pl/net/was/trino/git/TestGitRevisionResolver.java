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

import io.trino.spi.TrinoException;
import org.eclipse.jgit.api.Git;
import org.eclipse.jgit.lib.CommitBuilder;
import org.eclipse.jgit.lib.FileMode;
import org.eclipse.jgit.lib.ObjectId;
import org.eclipse.jgit.lib.ObjectInserter;
import org.eclipse.jgit.lib.PersonIdent;
import org.eclipse.jgit.lib.Ref;
import org.eclipse.jgit.lib.RefUpdate;
import org.eclipse.jgit.lib.Repository;
import org.eclipse.jgit.lib.StoredConfig;
import org.eclipse.jgit.lib.TagBuilder;
import org.eclipse.jgit.lib.TreeFormatter;
import org.eclipse.jgit.revwalk.RevCommit;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import pl.net.was.trino.git.GitRevisionResolver.CommitGraphIndex;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.BitSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static io.trino.spi.StandardErrorCode.INVALID_ARGUMENTS;
import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.eclipse.jgit.lib.Constants.OBJ_BLOB;
import static org.eclipse.jgit.lib.Constants.OBJ_COMMIT;

public class TestGitRevisionResolver
{
    @BeforeAll
    public static void isolateGitConfig()
    {
        GitRepositoryManager.isolateFromHostGitConfig();
    }

    @Test
    public void testIsValidObjectId()
    {
        assertThat(GitRevisionResolver.isValidObjectId("0123456789abcdef0123456789abcdef01234567")).isTrue();
        assertThat(GitRevisionResolver.isValidObjectId("0123456789ABCDEF0123456789ABCDEF01234567")).isTrue();
        assertThat(GitRevisionResolver.isValidObjectId(null)).isFalse();
        assertThat(GitRevisionResolver.isValidObjectId("0123456")).isFalse();
        assertThat(GitRevisionResolver.isValidObjectId("z".repeat(40))).isFalse();
    }

    @Test
    public void testRevisionExpressionsPeelingPathsAndReachability(@TempDir Path tempDir)
            throws Exception
    {
        try (Git git = Git.init().setDirectory(tempDir.toFile()).setInitialBranch("main").call()) {
            PersonIdent alice = new PersonIdent("Alice", "alice@example.com", Instant.parse("2024-01-01T10:00:00Z"), ZoneOffset.UTC);
            PersonIdent bob = new PersonIdent("Bob", "bob@example.com", Instant.parse("2024-01-02T10:00:00Z"), ZoneOffset.UTC);

            Files.writeString(tempDir.resolve("README.md"), "hello\n");
            Files.createDirectories(tempDir.resolve("docs"));
            Files.writeString(tempDir.resolve("docs/info.txt"), "info\n");
            git.add().addFilepattern(".").call();
            RevCommit c1 = git.commit().setAuthor(alice).setCommitter(alice).setMessage("c1").setSign(false).call();
            ObjectId c1TreeId = c1.getTree().getId();
            ObjectId readmeBlobId = git.getRepository().resolve("HEAD:README.md");
            ObjectId docsTreeId = git.getRepository().resolve("HEAD:docs");

            Files.writeString(tempDir.resolve("second.txt"), "second\n");
            git.add().addFilepattern("second.txt").call();
            RevCommit c2 = git.commit().setAuthor(alice).setCommitter(alice).setMessage("c2").setSign(false).call();

            git.checkout().setCreateBranch(true).setName("side").setStartPoint(c1).call();
            Files.writeString(tempDir.resolve("side.txt"), "side\n");
            git.add().addFilepattern("side.txt").call();
            RevCommit sideCommit = git.commit().setAuthor(bob).setCommitter(bob).setMessage("side").setSign(false).call();

            Repository repo = git.getRepository();
            ObjectId mergeCommitId;
            ObjectId v1TagId;
            ObjectId blobTagId;
            ObjectId removedTagId;
            ObjectId unreachableBlobId;
            ObjectId orphanCommitId;
            ObjectId gitlinkCommitId;
            try (ObjectInserter inserter = repo.newObjectInserter()) {
                CommitBuilder merge = new CommitBuilder();
                merge.setTreeId(c2.getTree().getId());
                merge.setParentIds(c2.getId(), sideCommit.getId());
                merge.setAuthor(alice);
                merge.setCommitter(alice);
                merge.setMessage("merge\n");
                mergeCommitId = inserter.insert(merge);

                TagBuilder v1Tag = new TagBuilder();
                v1Tag.setObjectId(c1.getId(), OBJ_COMMIT);
                v1Tag.setTag("v1.0");
                v1Tag.setTagger(alice);
                v1Tag.setMessage("Release 1.0\n");
                v1TagId = inserter.insert(v1Tag);

                TagBuilder blobTag = new TagBuilder();
                blobTag.setObjectId(readmeBlobId, OBJ_BLOB);
                blobTag.setTag("blob-tag");
                blobTag.setTagger(alice);
                blobTag.setMessage("Blob tag\n");
                blobTagId = inserter.insert(blobTag);

                TagBuilder removedTag = new TagBuilder();
                removedTag.setObjectId(c1.getId(), OBJ_COMMIT);
                removedTag.setTag("removed");
                removedTag.setTagger(alice);
                removedTag.setMessage("Removed\n");
                removedTagId = inserter.insert(removedTag);

                unreachableBlobId = inserter.insert(OBJ_BLOB, "unreachable\n".getBytes(UTF_8));

                CommitBuilder orphan = new CommitBuilder();
                orphan.setTreeId(c1TreeId);
                orphan.setAuthor(bob);
                orphan.setCommitter(bob);
                orphan.setMessage("orphan\n");
                orphanCommitId = inserter.insert(orphan);

                TreeFormatter gitlinkTree = new TreeFormatter();
                gitlinkTree.append("sub", FileMode.GITLINK, orphanCommitId);
                CommitBuilder gitlinkCommit = new CommitBuilder();
                gitlinkCommit.setTreeId(inserter.insert(gitlinkTree));
                gitlinkCommit.setParentId(c1.getId());
                gitlinkCommit.setAuthor(alice);
                gitlinkCommit.setCommitter(alice);
                gitlinkCommit.setMessage("gitlink\n");
                gitlinkCommitId = inserter.insert(gitlinkCommit);
                inserter.flush();
            }
            updateRef(repo, "refs/heads/main", mergeCommitId);
            updateRef(repo, "refs/tags/v1.0", v1TagId);
            updateRef(repo, "refs/tags/blob-tag", blobTagId);
            updateRef(repo, "refs/heads/gitlink_branch", gitlinkCommitId);
            updateRef(repo, "refs/remotes/origin/remote_only", sideCommit.getId());
            repo.updateRef("HEAD").link("refs/heads/main");

            List<Ref> refs = repo.getRefDatabase().getRefs();

            // gitrevisions(7) ref resolution, HEAD, remotes, and bare reachable tag SHA
            assertThat(GitRevisionResolver.resolveHeadCommit(repo, refs)).contains(mergeCommitId.getName());
            assertThat(GitRevisionResolver.resolveRefCommit(repo, refs, "main")).isEqualTo(mergeCommitId.getName());
            assertThat(GitRevisionResolver.resolveRefCommit(repo, refs, "v1.0")).isEqualTo(c1.getName());
            assertThat(GitRevisionResolver.resolveRefCommit(repo, refs, v1TagId.getName())).isEqualTo(c1.getName());
            assertThat(GitRevisionResolver.resolveRefCommit(repo, refs, "origin/remote_only")).isEqualTo(sideCommit.getName());
            assertThat(GitRevisionResolver.resolveRefCommit(repo, refs, sideCommit.getName().substring(0, 8))).isEqualTo(sideCommit.getName());

            // Non-commit tag, unreachable commit, and gitlink path expressions fail cleanly for commit resolution
            assertThatThrownBy(() -> GitRevisionResolver.resolveRefCommit(repo, refs, blobTagId.getName()))
                    .isInstanceOf(TrinoException.class)
                    .extracting(e -> ((TrinoException) e).getErrorCode())
                    .isEqualTo(INVALID_ARGUMENTS.toErrorCode());
            assertThatThrownBy(() -> GitRevisionResolver.resolveRefCommit(repo, refs, orphanCommitId.getName()))
                    .isInstanceOf(TrinoException.class)
                    .extracting(e -> ((TrinoException) e).getErrorCode())
                    .isEqualTo(INVALID_ARGUMENTS.toErrorCode());
            assertThatThrownBy(() -> GitRevisionResolver.resolveCommitExpression(repo, refs, "gitlink_branch:sub"))
                    .isInstanceOf(TrinoException.class)
                    .hasMessageContaining("must not contain tree path lookup");

            // Modifiers (~N, ^N, ^0, chained) and peelToType (^{}, ^{object}, ^{commit}, ^{tree}, ^{blob}, ^{tag})
            assertThat(GitRevisionResolver.resolveRevisionExpression(repo, refs, "HEAD~1")).contains(c2.getName());
            assertThat(GitRevisionResolver.resolveRevisionExpression(repo, refs, "HEAD^2")).contains(sideCommit.getName());
            assertThat(GitRevisionResolver.resolveRevisionExpression(repo, refs, "HEAD^2~1")).contains(c1.getName());
            assertThat(GitRevisionResolver.resolveRevisionExpression(repo, refs, "HEAD~99")).isEmpty();
            assertThat(GitRevisionResolver.resolveRevisionExpression(repo, refs, "HEAD^3")).isEmpty();
            assertThat(GitRevisionResolver.resolveRevisionExpression(repo, refs, "v1.0^0")).contains(c1.getName());
            assertThat(GitRevisionResolver.resolveRevisionExpression(repo, refs, "v1.0^{}")).contains(c1.getName());
            assertThat(GitRevisionResolver.resolveRevisionExpression(repo, refs, "v1.0^{object}")).contains(v1TagId.getName());
            assertThat(GitRevisionResolver.resolveRevisionExpression(repo, refs, "v1.0^{commit}")).contains(c1.getName());
            assertThat(GitRevisionResolver.resolveRevisionExpression(repo, refs, "v1.0^{tree}")).contains(c1TreeId.getName());
            assertThat(GitRevisionResolver.resolveRevisionExpression(repo, refs, "v1.0^{tag}")).contains(v1TagId.getName());
            assertThat(GitRevisionResolver.resolveRevisionExpression(repo, refs, "blob-tag^{blob}")).contains(readmeBlobId.getName());
            assertThat(GitRevisionResolver.resolveRevisionExpression(repo, refs, "v1.0^{blob}")).isEmpty();
            assertThat(GitRevisionResolver.resolveRevisionExpression(repo, refs, "v1.0^{bogus}")).isEmpty();
            assertThat(GitRevisionResolver.resolveRevisionExpression(repo, refs, "v1.0^{unclosed")).isEmpty();

            // Tree paths: root, file, directory with trailing slash, file with trailing slash, malformed paths
            assertThat(GitRevisionResolver.resolveRevisionExpression(repo, refs, "v1.0:")).contains(c1TreeId.getName());
            assertThat(GitRevisionResolver.resolveRevisionExpression(repo, refs, "v1.0:README.md")).contains(readmeBlobId.getName());
            assertThat(GitRevisionResolver.resolveRevisionExpression(repo, refs, "HEAD:docs/")).contains(docsTreeId.getName());
            assertThat(GitRevisionResolver.resolveRevisionExpression(repo, refs, "HEAD:README.md/")).isEmpty();
            assertThat(GitRevisionResolver.resolveRevisionExpression(repo, refs, "HEAD:/")).isEmpty();
            assertThat(GitRevisionResolver.resolveRevisionExpression(repo, refs, "HEAD:docs//")).isEmpty();
            assertThat(GitRevisionResolver.resolveRevisionExpression(repo, refs, "HEAD:docs//info.txt")).isEmpty();

            // Reachability enforced on the actual Git object (commit, tag, tree, blob)
            assertThat(GitRevisionResolver.resolveRevisionExpression(repo, refs, c1TreeId.getName())).contains(c1TreeId.getName());
            assertThat(GitRevisionResolver.resolveRevisionExpression(repo, refs, readmeBlobId.getName())).contains(readmeBlobId.getName());
            assertThat(GitRevisionResolver.resolveRevisionExpression(repo, refs, removedTagId.getName())).isEmpty();
            assertThat(GitRevisionResolver.resolveRevisionExpression(repo, refs, unreachableBlobId.getName())).isEmpty();
            assertThat(GitRevisionResolver.resolveRevisionExpression(repo, refs, orphanCommitId.getName())).isEmpty();
        }
    }

    @Test
    public void testDescribeRankingAndTieBreaking(@TempDir Path tempDir)
            throws Exception
    {
        try (Git git = Git.init().setDirectory(tempDir.toFile()).setInitialBranch("main").call()) {
            Repository repo = git.getRepository();
            PersonIdent t1 = new PersonIdent("Alice", "alice@example.com", Instant.parse("2024-01-01T10:00:00Z"), ZoneOffset.UTC);
            PersonIdent t2 = new PersonIdent("Alice", "alice@example.com", Instant.parse("2024-01-02T10:00:00Z"), ZoneOffset.UTC);
            PersonIdent t3 = new PersonIdent("Alice", "alice@example.com", Instant.parse("2024-01-03T10:00:00Z"), ZoneOffset.UTC);

            ObjectId emptyTree;
            ObjectId rootId;
            ObjectId mergeId;
            ObjectId tieCommitId;
            try (ObjectInserter inserter = repo.newObjectInserter()) {
                emptyTree = inserter.insert(new TreeFormatter());
                CommitBuilder root = new CommitBuilder();
                root.setTreeId(emptyTree);
                root.setAuthor(t1);
                root.setCommitter(t1);
                root.setMessage("root\n");
                rootId = inserter.insert(root);

                // Competing tags across merge:
                // 'side' is hop depth 1 from merge (side..merge = 7 commits),
                // 'near' is hop depth 2 from merge (near..merge = 3 commits) -> 'near' must win!
                ObjectId chain = rootId;
                for (int i = 1; i <= 5; i++) {
                    CommitBuilder step = new CommitBuilder();
                    step.setTreeId(emptyTree);
                    step.setParentId(chain);
                    step.setAuthor(t1);
                    step.setCommitter(t1);
                    step.setMessage("chain " + i + "\n");
                    chain = inserter.insert(step);
                }
                ObjectId nearTagCommit = chain;
                ObjectId nearTagId = insertTag(inserter, nearTagCommit, "near", t2);

                CommitBuilder afterNear = new CommitBuilder();
                afterNear.setTreeId(emptyTree);
                afterNear.setParentId(nearTagCommit);
                afterNear.setAuthor(t2);
                afterNear.setCommitter(t2);
                afterNear.setMessage("after near\n");
                ObjectId afterNearId = inserter.insert(afterNear);

                CommitBuilder sideCommit = new CommitBuilder();
                sideCommit.setTreeId(emptyTree);
                sideCommit.setParentId(rootId);
                sideCommit.setAuthor(t2);
                sideCommit.setCommitter(t2);
                sideCommit.setMessage("side\n");
                ObjectId sideCommitId = inserter.insert(sideCommit);
                ObjectId sideTagId = insertTag(inserter, sideCommitId, "side", t3);

                CommitBuilder merge = new CommitBuilder();
                merge.setTreeId(emptyTree);
                merge.setParentIds(afterNearId, sideCommitId);
                merge.setAuthor(t3);
                merge.setCommitter(t3);
                merge.setMessage("merge\n");
                mergeId = inserter.insert(merge);

                // Multiple tags on same commit: newer tagger timestamp wins; equal timestamp -> lexicographically smaller name wins
                CommitBuilder tieCommit = new CommitBuilder();
                tieCommit.setTreeId(emptyTree);
                tieCommit.setAuthor(t1);
                tieCommit.setCommitter(t1);
                tieCommit.setMessage("tie\n");
                tieCommitId = inserter.insert(tieCommit);
                ObjectId olderTag = insertTag(inserter, tieCommitId, "a-older", t1);
                ObjectId newerTagB = insertTag(inserter, tieCommitId, "z-newer", t2);
                ObjectId newerTagA = insertTag(inserter, tieCommitId, "b-newer", t2);
                inserter.flush();

                updateRef(repo, "refs/tags/near", nearTagId);
                updateRef(repo, "refs/tags/side", sideTagId);
                updateRef(repo, "refs/heads/main", mergeId);
                updateRef(repo, "refs/tags/a-older", olderTag);
                updateRef(repo, "refs/tags/z-newer", newerTagB);
                updateRef(repo, "refs/tags/b-newer", newerTagA);
                updateRef(repo, "refs/heads/tie", tieCommitId);
            }

            List<Ref> refs = repo.getRefDatabase().getRefs();
            assertThat(GitRevisionResolver.describe(repo, refs, "main"))
                    .contains("near-3-g" + mergeId.getName().substring(0, 7));
            assertThat(GitRevisionResolver.describe(repo, refs, "tie"))
                    .contains("b-newer");
        }
    }

    @Test
    public void testShallowAncestryMergeBaseAndDescribe(@TempDir Path tempDir)
            throws Exception
    {
        try (Git git = Git.init().setDirectory(tempDir.toFile()).setInitialBranch("main").call()) {
            Repository repo = git.getRepository();
            PersonIdent ident = new PersonIdent("Alice", "alice@example.com", Instant.parse("2024-05-01T10:00:00Z"), ZoneOffset.UTC);

            ObjectId emptyTree;
            ObjectId boundaryId;
            ObjectId otherBoundaryId;
            ObjectId shallowMidId;
            ObjectId dP1Id;
            ObjectId linearChildId;
            try (ObjectInserter inserter = repo.newObjectInserter()) {
                emptyTree = inserter.insert(new TreeFormatter());

                boundaryId = insertCommit(inserter, emptyTree, ident, "boundary");
                otherBoundaryId = insertCommit(inserter, emptyTree, ident, "other");

                // Indeterminate merge_base: c0 -> c1 -> c2 (base_main), c1 -> s1 (shallow), c0 -> s2, merge(s2, s1) (base_merge)
                ObjectId c0 = insertCommit(inserter, emptyTree, ident, "c0");
                ObjectId c1 = insertCommit(inserter, emptyTree, ident, "c1", c0);
                ObjectId c2 = insertCommit(inserter, emptyTree, ident, "c2", c1);
                shallowMidId = insertCommit(inserter, emptyTree, ident, "s1", c1);
                ObjectId s2 = insertCommit(inserter, emptyTree, ident, "s2", c0);
                ObjectId baseMerge = insertCommit(inserter, emptyTree, ident, "base_merge", s2, shallowMidId);

                // Complete unrelated histories alongside shallow branches elsewhere -> definitive NULL
                ObjectId completeA = insertCommit(inserter, emptyTree, ident, "complete_a");
                ObjectId completeB = insertCommit(inserter, emptyTree, ident, "complete_b");

                // Shallow describe merge: root -> p1 (tagged shallow-v1, shallow) -> merge, root -> p2 -> merge
                ObjectId dRoot = insertCommit(inserter, emptyTree, ident, "dRoot");
                dP1Id = insertCommit(inserter, emptyTree, ident, "dP1", dRoot);
                ObjectId dTagId = insertTag(inserter, dP1Id, "shallow-v1", ident);
                ObjectId dP2 = insertCommit(inserter, emptyTree, ident, "dP2", dRoot);
                ObjectId dMerge = insertCommit(inserter, emptyTree, ident, "dMerge", dP1Id, dP2);

                // Linear descendant strictly dominated by shallow tagged commit -> exact describe succeeds
                linearChildId = insertCommit(inserter, emptyTree, ident, "linear_child", dP1Id);
                inserter.flush();

                updateRef(repo, "refs/heads/main", boundaryId);
                updateRef(repo, "refs/heads/other", otherBoundaryId);
                updateRef(repo, "refs/heads/base_main", c2);
                updateRef(repo, "refs/heads/base_merge", baseMerge);
                updateRef(repo, "refs/heads/complete_a", completeA);
                updateRef(repo, "refs/heads/complete_b", completeB);
                updateRef(repo, "refs/tags/shallow-v1", dTagId);
                updateRef(repo, "refs/heads/describe_shallow_merge", dMerge);
                updateRef(repo, "refs/heads/describe_linear", linearChildId);
            }
            Files.writeString(
                    tempDir.resolve(".git/shallow"),
                    boundaryId.getName() + "\n" + otherBoundaryId.getName() + "\n" + shallowMidId.getName() + "\n" + dP1Id.getName() + "\n");

            List<Ref> refs = repo.getRefDatabase().getRefs();

            assertThatThrownBy(() -> GitRevisionResolver.isAncestor(repo, refs, "main", "other"))
                    .isInstanceOf(TrinoException.class)
                    .extracting(e -> ((TrinoException) e).getErrorCode())
                    .isEqualTo(NOT_SUPPORTED.toErrorCode());
            assertThatThrownBy(() -> GitRevisionResolver.mergeBase(repo, refs, "main", "other"))
                    .isInstanceOf(TrinoException.class)
                    .extracting(e -> ((TrinoException) e).getErrorCode())
                    .isEqualTo(NOT_SUPPORTED.toErrorCode());
            assertThatThrownBy(() -> GitRevisionResolver.mergeBase(repo, refs, "base_main", "base_merge"))
                    .isInstanceOf(TrinoException.class)
                    .extracting(e -> ((TrinoException) e).getErrorCode())
                    .isEqualTo(NOT_SUPPORTED.toErrorCode());
            assertThat(GitRevisionResolver.mergeBase(repo, refs, "complete_a", "complete_b")).isEmpty();

            assertThatThrownBy(() -> GitRevisionResolver.describe(repo, refs, "main"))
                    .isInstanceOf(TrinoException.class)
                    .extracting(e -> ((TrinoException) e).getErrorCode())
                    .isEqualTo(NOT_SUPPORTED.toErrorCode());
            assertThatThrownBy(() -> GitRevisionResolver.describe(repo, refs, "describe_shallow_merge"))
                    .isInstanceOf(TrinoException.class)
                    .extracting(e -> ((TrinoException) e).getErrorCode())
                    .isEqualTo(NOT_SUPPORTED.toErrorCode());
            assertThat(GitRevisionResolver.describe(repo, refs, "shallow-v1")).contains("shallow-v1");
            assertThat(GitRevisionResolver.describe(repo, refs, "describe_linear"))
                    .contains("shallow-v1-1-g" + linearChildId.getName().substring(0, 7));
        }
    }

    @Test
    public void testFilteredPartialCloneConsistency(@TempDir Path tempDir)
            throws Exception
    {
        Path blobPartial = tempDir.resolve("blob-partial");
        Path treePartial = tempDir.resolve("tree-partial");

        try (Git git = Git.init().setDirectory(blobPartial.toFile()).setInitialBranch("main").call()) {
            Repository repo = git.getRepository();
            PersonIdent ident = new PersonIdent("Alice", "alice@example.com", Instant.parse("2024-06-01T10:00:00Z"), ZoneOffset.UTC);
            Files.writeString(blobPartial.resolve("p.txt"), "partial\n");
            git.add().addFilepattern("p.txt").call();
            RevCommit commit = git.commit().setAuthor(ident).setCommitter(ident).setMessage("partial").setSign(false).call();
            ObjectId presentBlobId = repo.resolve("HEAD:p.txt");
            try (ObjectInserter inserter = repo.newObjectInserter()) {
                TagBuilder omittedTag = new TagBuilder();
                omittedTag.setObjectId(ObjectId.fromString("1111111111111111111111111111111111111111"), OBJ_BLOB);
                omittedTag.setTag("omitted-blob");
                omittedTag.setTagger(ident);
                omittedTag.setMessage("omitted\n");
                ObjectId tagId = inserter.insert(omittedTag);
                inserter.flush();
                updateRef(repo, "refs/tags/omitted-blob", tagId);
            }
            markFilteredClone(repo, "blob:none");
            List<Ref> refs = repo.getRefDatabase().getRefs();

            assertThat(GitRevisionResolver.describe(repo, refs, "HEAD")).isEmpty();
            assertThat(GitRevisionResolver.resolveRevisionExpression(repo, refs, commit.getName())).contains(commit.getName());
            // Both locally present and omitted blob SHAs plus abbreviated SHAs fail consistently with NOT_SUPPORTED
            assertThatThrownBy(() -> GitRevisionResolver.resolveRevisionExpression(repo, refs, presentBlobId.getName()))
                    .isInstanceOf(TrinoException.class)
                    .extracting(e -> ((TrinoException) e).getErrorCode())
                    .isEqualTo(NOT_SUPPORTED.toErrorCode());
            assertThatThrownBy(() -> GitRevisionResolver.resolveRevisionExpression(repo, refs, "1111111111111111111111111111111111111111"))
                    .isInstanceOf(TrinoException.class)
                    .extracting(e -> ((TrinoException) e).getErrorCode())
                    .isEqualTo(NOT_SUPPORTED.toErrorCode());
            assertThatThrownBy(() -> GitRevisionResolver.resolveRevisionExpression(repo, refs, commit.getName().substring(0, 8)))
                    .isInstanceOf(TrinoException.class)
                    .extracting(e -> ((TrinoException) e).getErrorCode())
                    .isEqualTo(NOT_SUPPORTED.toErrorCode());
        }

        try (Git git = Git.init().setDirectory(treePartial.toFile()).setInitialBranch("main").call()) {
            Repository repo = git.getRepository();
            PersonIdent ident = new PersonIdent("Alice", "alice@example.com", Instant.parse("2024-06-02T10:00:00Z"), ZoneOffset.UTC);
            try (ObjectInserter inserter = repo.newObjectInserter()) {
                ObjectId commitId = insertCommit(inserter, ObjectId.fromString("2222222222222222222222222222222222222222"), ident, "omitted tree");
                inserter.flush();
                updateRef(repo, "refs/heads/main", commitId);
            }
            markFilteredClone(repo, "tree:0");
            List<Ref> refs = repo.getRefDatabase().getRefs();

            assertThatThrownBy(() -> GitRevisionResolver.resolveRevisionExpression(repo, refs, "HEAD:f"))
                    .isInstanceOf(TrinoException.class)
                    .extracting(e -> ((TrinoException) e).getErrorCode())
                    .isEqualTo(NOT_SUPPORTED.toErrorCode());
            assertThatThrownBy(() -> GitRevisionResolver.resolveRevisionExpression(repo, refs, "HEAD^{tree}:f"))
                    .isInstanceOf(TrinoException.class)
                    .extracting(e -> ((TrinoException) e).getErrorCode())
                    .isEqualTo(NOT_SUPPORTED.toErrorCode());
        }
    }

    @Test
    public void testCommitGraphIndexAndAmbiguousAbbrev(@TempDir Path tempDir)
            throws Exception
    {
        try (Git git = Git.init().setDirectory(tempDir.toFile()).setInitialBranch("main").call()) {
            Repository repo = git.getRepository();
            PersonIdent ident = new PersonIdent("Alice", "alice@example.com", Instant.parse("2024-07-01T10:00:00Z"), ZoneOffset.UTC);

            // Generate commits until two share a 4-hex prefix (birthday paradox: ~300 commits on average)
            Map<String, ObjectId> byPrefix4 = new HashMap<>();
            String collidingPrefix4 = null;
            ObjectId rootId;
            ObjectId tipId;
            try (ObjectInserter inserter = repo.newObjectInserter()) {
                ObjectId emptyTree = inserter.insert(new TreeFormatter());
                rootId = insertCommit(inserter, emptyTree, ident, "commit-0");
                byPrefix4.put(rootId.getName().substring(0, 4), rootId);
                ObjectId prev = rootId;
                for (int i = 1; i <= 2_000; i++) {
                    prev = insertCommit(inserter, emptyTree, ident, "commit-" + i, prev);
                    String prefix4 = prev.getName().substring(0, 4);
                    if (byPrefix4.putIfAbsent(prefix4, prev) != null && collidingPrefix4 == null) {
                        collidingPrefix4 = prefix4;
                        if (i >= 10) {
                            break;
                        }
                    }
                }
                tipId = prev;
                inserter.flush();
            }
            assertThat(collidingPrefix4).isNotNull();
            updateRef(repo, "refs/heads/main", tipId);
            List<Ref> refs = repo.getRefDatabase().getRefs();

            // Ambiguous 4-char prefix fails for commit resolution and returns empty for resolveRevisionExpression
            String ambiguous = collidingPrefix4;
            assertThatThrownBy(() -> GitRevisionResolver.resolveRefCommit(repo, refs, ambiguous))
                    .isInstanceOf(TrinoException.class)
                    .hasMessageContaining("Ambiguous");
            assertThat(GitRevisionResolver.resolveRevisionExpression(repo, refs, ambiguous)).isEmpty();

            // CommitGraphIndex enforces maxCommits bound cleanly
            assertThat(CommitGraphIndex.buildBounded(repo, refs, Set.of(), 5)).isEmpty();

            CommitGraphIndex graph = CommitGraphIndex.buildBounded(repo, refs, Set.of(rootId), 5_000).orElseThrow();
            assertThat(graph.size()).isGreaterThanOrEqualTo(11);
            assertThat(graph.estimatedBytes()).isGreaterThan(0L);
            assertThat(graph.contains(rootId)).isTrue();
            assertThat(graph.contains(tipId)).isTrue();
            assertThat(graph.abbreviate(tipId)).startsWith(tipId.getName().substring(0, 7));

            Set<ObjectId> prefixMatches = new HashSet<>();
            graph.findByPrefix(ambiguous, prefixMatches, 2);
            assertThat(prefixMatches).hasSize(2);

            int rootIdx = graph.indexOf(rootId);
            int tipIdx = graph.indexOf(tipId);
            assertThat(graph.isAncestorDirect(rootIdx, tipIdx)).isTrue();
            assertThat(graph.isAncestorDirect(tipIdx, rootIdx)).isFalse();
            assertThat(graph.reachesShallow(tipIdx)).isTrue();

            BitSet ancestorsOfTip = graph.buildAncestorBitSet(tipIdx);
            assertThat(ancestorsOfTip.get(rootIdx)).isTrue();
            assertThat(ancestorsOfTip.get(tipIdx)).isTrue();

            BitSet descendantsOfRoot = graph.buildDescendantBitSet(rootIdx);
            assertThat(descendantsOfRoot.get(rootIdx)).isTrue();
            assertThat(descendantsOfRoot.get(tipIdx)).isTrue();
        }
    }

    private static ObjectId insertCommit(ObjectInserter inserter, ObjectId treeId, PersonIdent ident, String message, ObjectId... parents)
            throws Exception
    {
        CommitBuilder builder = new CommitBuilder();
        builder.setTreeId(treeId);
        if (parents.length > 0) {
            builder.setParentIds(parents);
        }
        builder.setAuthor(ident);
        builder.setCommitter(ident);
        builder.setMessage(message + "\n");
        return inserter.insert(builder);
    }

    private static ObjectId insertTag(ObjectInserter inserter, ObjectId targetCommit, String tagName, PersonIdent tagger)
            throws Exception
    {
        TagBuilder builder = new TagBuilder();
        builder.setObjectId(targetCommit, OBJ_COMMIT);
        builder.setTag(tagName);
        builder.setTagger(tagger);
        builder.setMessage("Tag " + tagName + "\n");
        return inserter.insert(builder);
    }

    private static void markFilteredClone(Repository repo, String filter)
            throws Exception
    {
        StoredConfig config = repo.getConfig();
        config.setInt("core", null, "repositoryformatversion", 1);
        config.setString("extensions", null, "partialclone", "origin");
        config.setBoolean("remote", "origin", "promisor", true);
        config.setString("remote", "origin", "partialclonefilter", filter);
        config.save();
    }

    private static void updateRef(Repository repo, String name, ObjectId target)
            throws Exception
    {
        RefUpdate update = repo.updateRef(name);
        update.setNewObjectId(target);
        update.setForceUpdate(true);
        assertThat(update.update()).isIn(RefUpdate.Result.NEW, RefUpdate.Result.FORCED, RefUpdate.Result.FAST_FORWARD);
    }
}
