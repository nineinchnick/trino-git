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

import com.google.common.collect.ImmutableList;
import org.eclipse.jgit.api.Git;
import org.eclipse.jgit.lib.ObjectId;
import org.eclipse.jgit.lib.ObjectInserter;
import org.eclipse.jgit.lib.RefUpdate;
import org.eclipse.jgit.revwalk.RevCommit;
import org.eclipse.jgit.revwalk.RevWalk;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;
import java.util.Optional;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.eclipse.jgit.lib.Constants.OBJ_BLOB;

public class TestCommitWalks
{
    @Test
    public void testSkipsRefsNotPointingToCommits(@TempDir Path tempDir)
            throws Exception
    {
        try (Git git = Git.init().setDirectory(tempDir.toFile()).setInitialBranch("main").call()) {
            RevCommit first = git.commit().setMessage("first").setAllowEmpty(true).setSign(false).call();
            ObjectId blob;
            try (ObjectInserter inserter = git.getRepository().newObjectInserter()) {
                blob = inserter.insert(OBJ_BLOB, "key".getBytes(UTF_8));
                inserter.flush();
            }
            // refs are read in order, so these come before the branch with the second commit
            createRef(git, "refs/heads/a-blob", blob);
            createRef(git, "refs/heads/b-tree", first.getTree());
            git.getRepository().updateRef("refs/heads/c-unborn").link("refs/heads/does-not-exist");
            git.checkout().setOrphan(true).setName("z-branch").call();
            RevCommit second = git.commit().setMessage("second").setAllowEmpty(true).setSign(false).call();
            git.checkout().setName("main").call();

            try (RevWalk revWalk = new RevWalk(git.getRepository())) {
                assertThat(ImmutableList.copyOf(CommitWalks.walkCommits(revWalk, git.getRepository().getRefDatabase().getRefs(), Optional.empty())))
                        .containsExactlyInAnyOrder(first, second);
            }
            // ids from filters that are missing, malformed, or aren't commits don't match any commit
            try (RevWalk revWalk = new RevWalk(git.getRepository())) {
                List<String> commitIds = List.of(first.getName(), blob.getName(), "0123456789012345678901234567890123456789", "0".repeat(64));
                assertThat(ImmutableList.copyOf(CommitWalks.walkCommits(revWalk, git.getRepository().getRefDatabase().getRefs(), Optional.of(commitIds))))
                        .containsExactly(first);
            }
            // unreachable commits are filtered out by filterReachableCommits
            git.branchDelete().setBranchNames("z-branch").setForce(true).call();
            try (RevWalk revWalk = new RevWalk(git.getRepository())) {
                List<String> commitIds = List.of(first.getName(), second.getName(), blob.getName(), "0".repeat(64));
                assertThat(CommitWalks.filterReachableCommits(revWalk, git.getRepository().getRefDatabase().getRefs(), commitIds))
                        .containsExactly(first.getName());
            }
        }
    }

    private static void createRef(Git git, String name, ObjectId target)
            throws Exception
    {
        RefUpdate update = git.getRepository().updateRef(name);
        update.setNewObjectId(target);
        assertThat(update.update()).isEqualTo(RefUpdate.Result.NEW);
    }
}
