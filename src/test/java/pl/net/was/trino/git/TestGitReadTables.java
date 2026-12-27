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

import io.trino.Session;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.statistics.ColumnStatistics;
import io.trino.spi.statistics.Estimate;
import io.trino.spi.statistics.TableStatistics;
import io.trino.spi.type.TimeZoneKey;
import io.trino.testing.AbstractTestQueryFramework;
import io.trino.testing.DistributedQueryRunner;
import io.trino.testing.QueryRunner;
import org.eclipse.jgit.api.Git;
import org.eclipse.jgit.lib.CommitBuilder;
import org.eclipse.jgit.lib.FileMode;
import org.eclipse.jgit.lib.GpgSignature;
import org.eclipse.jgit.lib.ObjectId;
import org.eclipse.jgit.lib.ObjectInserter;
import org.eclipse.jgit.lib.PersonIdent;
import org.eclipse.jgit.lib.RefUpdate;
import org.eclipse.jgit.lib.StoredConfig;
import org.eclipse.jgit.lib.TagBuilder;
import org.eclipse.jgit.lib.TreeFormatter;
import org.eclipse.jgit.notes.NoteMap;
import org.eclipse.jgit.revwalk.RevCommit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.Set;

import static com.google.common.io.MoreFiles.deleteRecursively;
import static com.google.common.io.RecursiveDeleteOption.ALLOW_INSECURE;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.eclipse.jgit.lib.Constants.OBJ_BLOB;
import static org.eclipse.jgit.lib.Constants.OBJ_COMMIT;
import static org.eclipse.jgit.lib.Constants.OBJ_TAG;

public class TestGitReadTables
        extends AbstractTestQueryFramework
{
    private static final String PGP_SIGNATURE = "-----BEGIN PGP SIGNATURE-----\nfake-pgp-signature\n-----END PGP SIGNATURE-----\n";
    private static final String SSH_SIGNATURE = "-----BEGIN SSH SIGNATURE-----\nfake-ssh-signature\n-----END SSH SIGNATURE-----\n";
    private static final String X509_SIGNATURE = "-----BEGIN SIGNED MESSAGE-----\nfake-x509-signature\n-----END SIGNED MESSAGE-----\n";
    private static final String UNKNOWN_SIGNATURE = "-----BEGIN CUSTOM SIGNATURE-----\nfake-custom\n-----END CUSTOM SIGNATURE-----\n";

    private Path repoDir;
    private ObjectId initialCommitId;
    private ObjectId secondCommitId;
    private ObjectId mergeCommitId;
    private ObjectId featureCommitId;
    private ObjectId divergedCommitId;
    private ObjectId unreachableCommitId;
    private ObjectId annotatedTagId;
    private ObjectId nestedTagId;
    private ObjectId noTaggerTagId;
    private ObjectId signedTagId;
    private ObjectId textBlobId;
    private ObjectId binaryBlobId;
    private ObjectId largeTextBlobId;
    private ObjectId subCommitId;
    private ObjectId orphanSubCommitId;
    private ObjectId partialCommitId;

    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        GitRepositoryManager.isolateFromHostGitConfig();
        Path tempRoot = Files.createTempDirectory("trino-git-read-tables-");
        closeAfterClass(() -> deleteRecursively(tempRoot, ALLOW_INSECURE));

        repoDir = tempRoot.resolve("repo");
        Path emptyDir = tempRoot.resolve("empty");
        Path detachedDir = tempRoot.resolve("detached");
        Path shallowDir = tempRoot.resolve("shallow");

        try (Git _ = Git.init().setDirectory(emptyDir.toFile()).setInitialBranch("main").call()) {
            // empty repository with unborn HEAD
        }

        subCommitId = ObjectId.fromString("1111111111111111111111111111111111111111");
        orphanSubCommitId = ObjectId.fromString("2222222222222222222222222222222222222222");

        try (Git git = Git.init().setDirectory(repoDir.toFile()).setInitialBranch("main").call();
                ObjectInserter inserter = git.getRepository().newObjectInserter()) {
            PersonIdent alice1 = new PersonIdent("Alice", "alice@example.com", Instant.parse("2024-01-01T10:00:00Z"), ZoneOffset.ofHoursMinutes(2, 0));
            PersonIdent bob1 = new PersonIdent("Bob", "bob@example.com", Instant.parse("2024-01-01T10:00:00Z"), ZoneOffset.ofHoursMinutes(-5, -30));

            // Commit 1 (2024-01-01 10:00:00Z): text, binary, executable, symlink, .gitattributes, multiline subject, duplicate trailers, PGP-signed
            textBlobId = inserter.insert(OBJ_BLOB, "line1\nline2\nline3".getBytes(UTF_8));
            binaryBlobId = inserter.insert(OBJ_BLOB, new byte[] {0, 1, 2, 3, 0, 4});
            ObjectId execBlobId = inserter.insert(OBJ_BLOB, "#!/bin/sh\necho hi\n".getBytes(UTF_8));
            ObjectId linkBlobId = inserter.insert(OBJ_BLOB, "README.md".getBytes(UTF_8));
            ObjectId attrsBlobId = inserter.insert(OBJ_BLOB, "*.md linguist-documentation\n".getBytes(UTF_8));
            ObjectId emptyBlobId = inserter.insert(OBJ_BLOB, new byte[0]);
            ObjectId deleteMeBlobId = inserter.insert(OBJ_BLOB, "delete-1\ndelete-2\n".getBytes(UTF_8));
            ObjectId renameSrcBlobId = inserter.insert(OBJ_BLOB, "same-1\nsame-2\nsame-3\nsame-4\n".getBytes(UTF_8));
            ObjectId multiHunkOldId = inserter.insert(OBJ_BLOB, "l1\nl2\nl3\nl4\nl5\nl6\nl7\nl8\nl9\nl10\nl11\nl12\n".getBytes(UTF_8));
            ObjectId latin1OldId = inserter.insert(OBJ_BLOB, "ascii\n".getBytes(UTF_8));
            // exceed test git.max-blob-size (2KB) to verify text/contents return NULL while line_count still works
            largeTextBlobId = inserter.insert(OBJ_BLOB, "a".repeat(3000).concat("\nsecond\n").getBytes(UTF_8));

            TreeFormatter docsTree = new TreeFormatter();
            docsTree.append("guide.md", FileMode.REGULAR_FILE, textBlobId);
            ObjectId docsTreeId = inserter.insert(docsTree);

            TreeFormatter root1 = new TreeFormatter();
            root1.append(".gitattributes", FileMode.REGULAR_FILE, attrsBlobId);
            root1.append("README.md", FileMode.REGULAR_FILE, textBlobId);
            root1.append("bin.dat", FileMode.REGULAR_FILE, binaryBlobId);
            root1.append("delete-me.txt", FileMode.REGULAR_FILE, deleteMeBlobId);
            root1.append("docs", FileMode.TREE, docsTreeId);
            root1.append("empty.txt", FileMode.REGULAR_FILE, emptyBlobId);
            root1.append("large.txt", FileMode.REGULAR_FILE, largeTextBlobId);
            root1.append("latin1.txt", FileMode.REGULAR_FILE, latin1OldId);
            root1.append("link.md", FileMode.SYMLINK, linkBlobId);
            root1.append("multi.txt", FileMode.REGULAR_FILE, multiHunkOldId);
            root1.append("old-name.txt", FileMode.REGULAR_FILE, renameSrcBlobId);
            root1.append("run.sh", FileMode.EXECUTABLE_FILE, execBlobId);
            ObjectId root1Id = inserter.insert(root1);

            CommitBuilder c1 = new CommitBuilder();
            c1.setTreeId(root1Id);
            c1.setAuthor(alice1);
            c1.setCommitter(bob1);
            c1.setEncoding(StandardCharsets.ISO_8859_1);
            c1.setMessage("Initial release\nsecond subject line\n\nBody text.\n\nSigned-off-by: Alice <alice@example.com>\nReviewed-by: Bob <bob@example.com>\nReviewed-by: Carol <carol@example.com>\n");
            c1.setGpgSignature(new GpgSignature(PGP_SIGNATURE.getBytes(UTF_8)));
            initialCommitId = inserter.insert(c1);

            // Commit 2 on main (2024-01-02 10:00:00Z): modifies README.md, multi-hunk diff, non-UTF-8 expansion diff, rename, delete, submodules, SSH-signed
            ObjectId updatedReadmeId = inserter.insert(OBJ_BLOB, ("line1\nline2-updated\nline3\n" + "é".repeat(600) + "\n").getBytes(UTF_8));
            ObjectId multiHunkNewId = inserter.insert(OBJ_BLOB, "l1-mod\nl2\nl3\nl4\nl5\nl6\nl7\nl8\nl9\nl10\nl11\nl12-mod\n".getBytes(UTF_8));
            // 500 bytes of 0xFF (no NUL -> text, raw bytes < 1024, but UTF-8 U+FFFD expansion = 1500+ bytes > 1024!)
            byte[] invalidUtf8Bytes = new byte[500];
            Arrays.fill(invalidUtf8Bytes, (byte) 0xFF);
            invalidUtf8Bytes[499] = '\n';
            ObjectId latin1NewId = inserter.insert(OBJ_BLOB, invalidUtf8Bytes);
            ObjectId gitmodulesId = inserter.insert(OBJ_BLOB,
                    """
                    [submodule "libs/core"]
                    \tpath = libs/core
                    \turl = https://user:secret@github.com/org/core.git?token=abc
                    \tbranch = main
                    [submodule "libs/config_only"]
                    \tpath = libs/config_only
                    \turl = https://github.com/org/config-only.git
                    """.getBytes(UTF_8));
            TreeFormatter libsTree = new TreeFormatter();
            libsTree.append("core", FileMode.GITLINK, subCommitId);
            libsTree.append("orphan", FileMode.GITLINK, orphanSubCommitId);
            ObjectId libsTreeId = inserter.insert(libsTree);

            // mixed-encoding directory: valid UTF-8 directory "é" containing invalid-UTF-8 gitlink child
            TreeFormatter mixedSubTree = new TreeFormatter();
            mixedSubTree.append(new byte[] {(byte) 0xFF}, FileMode.GITLINK, orphanSubCommitId);
            ObjectId mixedSubTreeId = inserter.insert(mixedSubTree);

            TreeFormatter root2 = new TreeFormatter();
            root2.append(".gitattributes", FileMode.REGULAR_FILE, attrsBlobId);
            root2.append(".gitmodules", FileMode.REGULAR_FILE, gitmodulesId);
            root2.append("README.md", FileMode.REGULAR_FILE, updatedReadmeId);
            root2.append("bin.dat", FileMode.REGULAR_FILE, binaryBlobId);
            root2.append("docs", FileMode.TREE, docsTreeId);
            root2.append("empty.txt", FileMode.REGULAR_FILE, emptyBlobId);
            root2.append("large.txt", FileMode.REGULAR_FILE, largeTextBlobId);
            root2.append("latin1.txt", FileMode.REGULAR_FILE, latin1NewId);
            root2.append("libs", FileMode.TREE, libsTreeId);
            root2.append("link.md", FileMode.SYMLINK, linkBlobId);
            root2.append("multi.txt", FileMode.REGULAR_FILE, multiHunkNewId);
            root2.append("new-name.txt", FileMode.REGULAR_FILE, renameSrcBlobId);
            root2.append("run.sh", FileMode.EXECUTABLE_FILE, execBlobId);
            root2.append("é".getBytes(UTF_8), FileMode.TREE, mixedSubTreeId);
            ObjectId root2Id = inserter.insert(root2);

            PersonIdent alice2 = new PersonIdent("Alice", "alice@example.com", Instant.parse("2024-01-02T10:00:00Z"), ZoneOffset.UTC);
            CommitBuilder c2 = new CommitBuilder();
            c2.setTreeId(root2Id);
            c2.setParentId(initialCommitId);
            c2.setAuthor(alice2);
            c2.setCommitter(alice2);
            c2.setMessage("Update README and add submodules\n");
            c2.setGpgSignature(new GpgSignature(SSH_SIGNATURE.getBytes(UTF_8)));
            secondCommitId = inserter.insert(c2);

            // Feature branch commit (2024-01-02 12:00:00Z) branching off initialCommitId (merged into main -> 0 ahead, 2 behind HEAD)
            ObjectId featureBlobId = inserter.insert(OBJ_BLOB, "feature file\n".getBytes(UTF_8));
            TreeFormatter featureRoot = new TreeFormatter();
            featureRoot.append("README.md", FileMode.REGULAR_FILE, textBlobId);
            featureRoot.append("feature.txt", FileMode.REGULAR_FILE, featureBlobId);
            ObjectId featureRootId = inserter.insert(featureRoot);

            PersonIdent carol = new PersonIdent("Carol", "carol@example.com", Instant.parse("2024-01-02T12:00:00Z"), ZoneOffset.UTC);
            CommitBuilder cFeature = new CommitBuilder();
            cFeature.setTreeId(featureRootId);
            cFeature.setParentId(initialCommitId);
            cFeature.setAuthor(carol);
            cFeature.setCommitter(carol);
            cFeature.setMessage("Feature branch commit\n");
            cFeature.setGpgSignature(new GpgSignature(X509_SIGNATURE.getBytes(UTF_8)));
            featureCommitId = inserter.insert(cFeature);

            // Commit 3 on main (2024-01-03 10:00:00Z): merge commit with 2 parents
            PersonIdent alice3 = new PersonIdent("Alice", "alice@example.com", Instant.parse("2024-01-03T10:00:00Z"), ZoneOffset.UTC);
            CommitBuilder cMerge = new CommitBuilder();
            cMerge.setTreeId(root2Id);
            cMerge.setParentIds(secondCommitId, featureCommitId);
            cMerge.setAuthor(alice3);
            cMerge.setCommitter(alice3);
            cMerge.setMessage("Merge feature/sub into main\n");
            mergeCommitId = inserter.insert(cMerge);

            // Diverged branch off initialCommitId (1 ahead, 3 behind mergeCommitId) with malformed .gitmodules and unknown signature format
            ObjectId badGitmodulesId = inserter.insert(OBJ_BLOB, "[submodule \"broken\nnot valid config".getBytes(UTF_8));
            TreeFormatter divergedRoot = new TreeFormatter();
            divergedRoot.append(".gitmodules", FileMode.REGULAR_FILE, badGitmodulesId);
            divergedRoot.append("README.md", FileMode.REGULAR_FILE, textBlobId);
            divergedRoot.append("feature.txt", FileMode.REGULAR_FILE, featureBlobId);
            ObjectId divergedRootId = inserter.insert(divergedRoot);

            CommitBuilder cDiverged = new CommitBuilder();
            cDiverged.setTreeId(divergedRootId);
            cDiverged.setParentId(initialCommitId);
            cDiverged.setAuthor(carol);
            cDiverged.setCommitter(carol);
            cDiverged.setMessage("Diverged branch commit\n");
            cDiverged.setGpgSignature(new GpgSignature(UNKNOWN_SIGNATURE.getBytes(UTF_8)));
            divergedCommitId = inserter.insert(cDiverged);

            // Unreachable commit (never pointed to by any ref)
            CommitBuilder cUnreachable = new CommitBuilder();
            cUnreachable.setTreeId(featureRootId);
            cUnreachable.setAuthor(carol);
            cUnreachable.setCommitter(carol);
            cUnreachable.setMessage("Orphaned unreachable commit\n");
            unreachableCommitId = inserter.insert(cUnreachable);

            // Tags: annotated unsigned, annotated signed, nested tag-to-tag, annotated missing tagger, lightweight, blob tag
            TagBuilder unsignedTag = new TagBuilder();
            unsignedTag.setObjectId(initialCommitId, OBJ_COMMIT);
            unsignedTag.setTag("v1.0");
            unsignedTag.setTagger(alice1);
            unsignedTag.setMessage("Release 1.0\n");
            annotatedTagId = inserter.insert(unsignedTag);

            TagBuilder nestedTag = new TagBuilder();
            nestedTag.setObjectId(annotatedTagId, OBJ_TAG);
            nestedTag.setTag("nested");
            nestedTag.setTagger(alice2);
            nestedTag.setMessage("Nested tag\n");
            nestedTagId = inserter.insert(nestedTag);

            TagBuilder noTaggerTag = new TagBuilder();
            noTaggerTag.setObjectId(initialCommitId, OBJ_COMMIT);
            noTaggerTag.setTag("no-tagger");
            noTaggerTag.setMessage("Historical tag without tagger\n");
            noTaggerTagId = inserter.insert(noTaggerTag);

            TagBuilder signedTag = new TagBuilder();
            signedTag.setObjectId(secondCommitId, OBJ_COMMIT);
            signedTag.setTag("v2.0-signed");
            signedTag.setTagger(alice2);
            signedTag.setMessage("Signed release 2.0\n");
            signedTag.setGpgSignature(new GpgSignature(PGP_SIGNATURE.getBytes(UTF_8)));
            signedTagId = inserter.insert(signedTag);

            // Notes under refs/notes/tree-only (tree object) and refs/notes/oversized (note > 2KB) and refs/notes/blob-ignored
            NoteMap treeNoteMap = NoteMap.newEmptyMap();
            ObjectId treeNoteBlobId = inserter.insert(OBJ_BLOB, "tree-note-payload".getBytes(UTF_8));
            treeNoteMap.set(mergeCommitId, treeNoteBlobId);
            ObjectId treeNoteTreeId = treeNoteMap.writeTree(inserter);

            NoteMap oversizedNoteMap = NoteMap.newEmptyMap();
            ObjectId hugeNoteBlobId = inserter.insert(OBJ_BLOB, "n".repeat(3000).getBytes(UTF_8));
            oversizedNoteMap.set(initialCommitId, hugeNoteBlobId);
            ObjectId oversizedNoteTreeId = oversizedNoteMap.writeTree(inserter);

            inserter.flush();

            // Write refs with reflog enabled
            updateRefWithLog(git, "refs/heads/main", initialCommitId, alice1, "commit (initial): Initial release");
            updateRefWithLog(git, "refs/heads/main", secondCommitId, alice2, "commit: Update README and add submodules");
            updateRefWithLog(git, "refs/heads/main", mergeCommitId, alice3, "merge feature/sub: Merge made");
            updateRefWithLog(git, "refs/heads/feature/sub", featureCommitId, carol, "branch: Created feature/sub");
            updateRefWithLog(git, "refs/heads/diverged", divergedCommitId, carol, "branch: Created diverged");
            // name collision: both refs/heads/shared (featureCommitId) and refs/tags/shared (initialCommitId) exist
            updateRefWithLog(git, "refs/heads/shared", featureCommitId, carol, "branch: Created shared");

            RefUpdate headToFeature = git.getRepository().updateRef("HEAD");
            headToFeature.setRefLogIdent(carol);
            headToFeature.setRefLogMessage("checkout: moving to feature/sub", false);
            headToFeature.setForceRefLog(true);
            headToFeature.link("refs/heads/feature/sub");

            RefUpdate headLink = git.getRepository().updateRef("HEAD");
            headLink.setRefLogIdent(alice3);
            headLink.setRefLogMessage("checkout: moving to main", false);
            headLink.setForceRefLog(true);
            headLink.link("refs/heads/main");

            // Non-HEAD symbolic ref
            RefUpdate remoteHead = git.getRepository().updateRef("refs/remotes/origin/HEAD");
            remoteHead.link("refs/heads/main");

            // Tags and extra refs (v1.0-alias shares annotatedTagId with v1.0 to verify body reload after disposeBody())
            updateRef(git, "refs/tags/v1.0", annotatedTagId);
            updateRef(git, "refs/tags/v1.0-alias", annotatedTagId);
            updateRef(git, "refs/tags/nested", nestedTagId);
            updateRef(git, "refs/tags/no-tagger", noTaggerTagId);
            updateRef(git, "refs/tags/v2.0-signed", signedTagId);
            updateRef(git, "refs/tags/lightweight", initialCommitId);
            updateRef(git, "refs/tags/shared", initialCommitId);
            updateRef(git, "refs/tags/blob-tag", textBlobId);
            updateRef(git, "refs/pull/42/head", featureCommitId);
            updateRef(git, "refs/replace/" + initialCommitId.getName(), secondCommitId);

            // Notes
            RevCommit parsedInitial = git.getRepository().parseCommit(initialCommitId);
            RevCommit parsedSecond = git.getRepository().parseCommit(secondCommitId);
            git.notesAdd().setObjectId(parsedInitial).setMessage("reviewed: ok").call();
            git.notesAdd().setNotesRef("refs/notes/ci").setObjectId(parsedSecond).setMessage("ci: green").call();
            updateRef(git, "refs/notes/tree-only", treeNoteTreeId);
            updateRef(git, "refs/notes/oversized", oversizedNoteTreeId);
            updateRef(git, "refs/notes/blob-ignored", textBlobId);

            // Config entries for redaction, multi-valued, empty/valueless, and remote.<name>.proxy tests
            StoredConfig config = git.getRepository().getConfig();
            config.setString("remote", "origin", "url", "https://alice:topsecret@github.com/org/repo.git?token=xyz");
            config.setString("remote", "origin", "proxy", "remuser:rempass@remote-proxy.internal:8080");
            config.setString("http", null, "extraHeader", "Authorization: Bearer super-secret");
            config.setString("http", null, "cookieFile", "/etc/git/cookies");
            config.setString("http", null, "proxy", "proxyuser:proxypass@proxy.internal:8080");
            config.setString("http", "https://bob:pw@corp.example", "extraHeader", "X-Token: hidden");
            config.setString("credential", null, "helper", "store --file=/etc/creds");
            config.setString("credential", "https://carol:pw2@corp.example", "username", "carol");
            config.setString("custom", null, "apiToken", "tok-12345");
            config.setString("custom", null, "safeKey", "visible-value");
            config.setStringList("custom", null, "multiKey", List.of("v1", "v2"));
            config.save();
            // append both an empty assignment (NULL in JGit) and a valueless boolean flag (empty sentinel in JGit)
            Files.writeString(repoDir.resolve(".git/config"), Files.readString(repoDir.resolve(".git/config")) + "\n[custom]\n\temptyValue =\n\temptyFlag\n");
        }

        // Detached HEAD repository
        try (Git git = Git.init().setDirectory(detachedDir.toFile()).setInitialBranch("main").call()) {
            Files.writeString(detachedDir.resolve("a.txt"), "one\n");
            git.add().addFilepattern("a.txt").call();
            RevCommit first = git.commit().setMessage("first").setSign(false).call();
            Files.writeString(detachedDir.resolve("a.txt"), "two\n");
            git.add().addFilepattern("a.txt").call();
            git.commit().setMessage("second").setSign(false).call();
            RefUpdate detach = git.getRepository().updateRef("HEAD", true);
            detach.setNewObjectId(first.getId());
            detach.forceUpdate();
        }

        // Shallow local_direct repository (main at shallow boundary commit, ahead branch above boundary, diverged_shallow at shallow boundary)
        try (Git git = Git.init().setDirectory(shallowDir.toFile()).setInitialBranch("main").call()) {
            PersonIdent ident = new PersonIdent("Alice", "alice@example.com", Instant.parse("2024-05-01T10:00:00Z"), ZoneOffset.UTC);
            Files.writeString(shallowDir.resolve("s.txt"), "v1\n");
            git.add().addFilepattern("s.txt").call();
            RevCommit boundary = git.commit().setAuthor(ident).setCommitter(ident).setMessage("boundary").setSign(false).call();
            git.checkout().setCreateBranch(true).setName("ahead").call();
            Files.writeString(shallowDir.resolve("s.txt"), "v2\n");
            git.add().addFilepattern("s.txt").call();
            git.commit().setAuthor(ident).setCommitter(ident).setMessage("ahead").setSign(false).call();
            git.checkout().setName("main").call();
            git.checkout().setCreateBranch(true).setName("diverged_shallow").call();
            Files.writeString(shallowDir.resolve("d.txt"), "div\n");
            git.add().addFilepattern("d.txt").call();
            RevCommit divergedShallow = git.commit().setAuthor(ident).setCommitter(ident).setMessage("diverged shallow").setSign(false).call();
            git.checkout().setName("main").call();
            Files.writeString(shallowDir.resolve(".git/shallow"), boundary.getName() + "\n" + divergedShallow.getName() + "\n");
        }

        // Unborn multi-hop symbolic chain: HEAD -> refs/heads/alias -> refs/heads/unborn
        Path unbornChainDir = tempRoot.resolve("unborn-chain");
        try (Git git = Git.init().setDirectory(unbornChainDir.toFile()).setInitialBranch("unborn").call()) {
            git.getRepository().updateRef("refs/heads/alias").link("refs/heads/unborn");
            git.getRepository().updateRef("HEAD").link("refs/heads/alias");
        }

        // Partial-clone local_direct repository with an annotated tag pointing to an omitted blob
        Path partialDir = tempRoot.resolve("partial-repo");
        try (Git git = Git.init().setDirectory(partialDir.toFile()).setInitialBranch("main").call()) {
            PersonIdent ident = new PersonIdent("Alice", "alice@example.com", Instant.parse("2024-06-01T10:00:00Z"), ZoneOffset.UTC);
            Files.writeString(partialDir.resolve("p.txt"), "partial\n");
            git.add().addFilepattern("p.txt").call();
            partialCommitId = git.commit().setAuthor(ident).setCommitter(ident).setMessage("partial commit").setSign(false).call().getId();

            ObjectId omittedBlobId = ObjectId.fromString("1111111111111111111111111111111111111111");
            TagBuilder tagToOmittedBlob = new TagBuilder();
            tagToOmittedBlob.setObjectId(omittedBlobId, OBJ_BLOB);
            tagToOmittedBlob.setTag("omitted-blob-tag");
            tagToOmittedBlob.setTagger(ident);
            tagToOmittedBlob.setMessage("Tag pointing to omitted blob\n");
            ObjectId tagId;
            try (ObjectInserter inserter = git.getRepository().newObjectInserter()) {
                tagId = inserter.insert(tagToOmittedBlob);
                inserter.flush();
            }
            updateRef(git, "refs/tags/omitted-blob-tag", tagId);

            StoredConfig partialConfig = git.getRepository().getConfig();
            partialConfig.setInt("core", null, "repositoryformatversion", 1);
            partialConfig.setString("extensions", null, "partialclone", "origin");
            partialConfig.setBoolean("remote", "origin", "promisor", true);
            partialConfig.setString("remote", "origin", "partialclonefilter", "blob:none");
            partialConfig.save();
        }

        Path reposFile = tempRoot.resolve("repos.json");
        Files.writeString(reposFile,
                """
                {
                  "repositories": {
                    "local": {
                      "url": "%s",
                      "mode": "local_direct"
                    },
                    "empty_repo": {
                      "url": "%s",
                      "mode": "local_direct"
                    },
                    "detached_repo": {
                      "url": "%s",
                      "mode": "local_direct"
                    },
                    "shallow_repo": {
                      "url": "%s",
                      "mode": "local_direct"
                    },
                    "partial_repo": {
                      "url": "%s",
                      "mode": "local_direct"
                    },
                    "unborn_chain": {
                      "url": "%s",
                      "mode": "local_direct"
                    }
                  }
                }
                """.formatted(repoDir.toUri(), emptyDir.toUri(), detachedDir.toUri(), shallowDir.toUri(), partialDir.toUri(), unbornChainDir.toUri()));

        Session session = testSessionBuilder()
                .setCatalog("git")
                .setSchema("local")
                .build();
        DistributedQueryRunner queryRunner = DistributedQueryRunner.builder(session)
                .setWorkerCount(0)
                .build();
        try {
            queryRunner.installPlugin(new GitPlugin());
            queryRunner.createCatalog("git", "git", Map.of(
                    "git.repositories-file", reposFile.toString(),
                    "git.allowed-schemes", "file",
                    "git.max-blob-size", "2kB",
                    "git.max-patch-bytes", "1kB",
                    "git.cache-directory", tempRoot.resolve("cache").toString()));
            return queryRunner;
        }
        catch (Throwable t) {
            queryRunner.close();
            throw t;
        }
    }

    @Test
    public void testCommitsEnrichments()
    {
        // multiline subject joins first paragraph with spaces, duplicate trailers preserved, actual PGP signature matches
        assertThat(query(
                """
                SELECT
                    subject,
                    parent_count,
                    is_merge,
                    encoding,
                    cardinality(trailers),
                    is_signed,
                    signature_type,
                    signature,
                    author_tz_offset_minutes,
                    committer_tz_offset_minutes
                FROM commits
                WHERE object_id = '%s'
                """.formatted(initialCommitId.getName())))
                .matches("VALUES (VARCHAR 'Initial release second subject line', 0, false, VARCHAR 'ISO-8859-1', BIGINT '3', true, VARCHAR 'gpg', VARCHAR '%s', 120, -330)"
                        .formatted(PGP_SIGNATURE.stripTrailing()));

        assertThat(query(
                """
                SELECT t.key, t.value
                FROM commits CROSS JOIN UNNEST(trailers) AS t(key, value)
                WHERE object_id = '%s'
                """.formatted(initialCommitId.getName())))
                .matches(
                        """
                        VALUES
                            (VARCHAR 'Signed-off-by', VARCHAR 'Alice <alice@example.com>'),
                            (VARCHAR 'Reviewed-by', VARCHAR 'Bob <bob@example.com>'),
                            (VARCHAR 'Reviewed-by', VARCHAR 'Carol <carol@example.com>')
                        """);

        // ssh, x509, unknown, and unsigned signature types
        assertThat(query("SELECT object_id, is_signed, signature_type FROM commits WHERE object_id IN ('%s', '%s', '%s', '%s')"
                .formatted(secondCommitId.getName(), featureCommitId.getName(), divergedCommitId.getName(), mergeCommitId.getName())))
                .matches(
                        """
                        VALUES
                            (VARCHAR '%s', true, VARCHAR 'ssh'),
                            (VARCHAR '%s', true, VARCHAR 'x509'),
                            (VARCHAR '%s', true, VARCHAR 'unknown'),
                            (VARCHAR '%s', false, CAST(NULL AS varchar))
                        """.formatted(secondCommitId.getName(), featureCommitId.getName(), divergedCommitId.getName(), mergeCommitId.getName()));

        assertThat(query("SELECT parent_count, is_merge FROM commits WHERE object_id = '%s'".formatted(mergeCommitId.getName())))
                .matches("VALUES (2, true)");
    }

    @Test
    public void testTagsEnrichments()
    {
        assertThat(query(
                """
                SELECT name, commit_id, is_annotated, target_type, tagger_name, tagger_email, message, is_signed, signature
                FROM tags
                WHERE name IN ('refs/tags/blob-tag', 'refs/tags/lightweight', 'refs/tags/v1.0', 'refs/tags/v1.0-alias', 'refs/tags/nested', 'refs/tags/no-tagger', 'refs/tags/v2.0-signed')
                """))
                .matches(
                        """
                        VALUES
                            (VARCHAR 'refs/tags/blob-tag', CAST(NULL AS varchar), false, VARCHAR 'blob', CAST(NULL AS varchar), CAST(NULL AS varchar), CAST(NULL AS varchar), false, CAST(NULL AS varchar)),
                            (VARCHAR 'refs/tags/lightweight', VARCHAR '%s', false, VARCHAR 'commit', CAST(NULL AS varchar), CAST(NULL AS varchar), CAST(NULL AS varchar), false, CAST(NULL AS varchar)),
                            (VARCHAR 'refs/tags/nested', VARCHAR '%s', true, VARCHAR 'tag', VARCHAR 'Alice', VARCHAR 'alice@example.com', VARCHAR 'Nested tag\n', false, CAST(NULL AS varchar)),
                            (VARCHAR 'refs/tags/no-tagger', VARCHAR '%s', true, VARCHAR 'commit', CAST(NULL AS varchar), CAST(NULL AS varchar), VARCHAR 'Historical tag without tagger\n', false, CAST(NULL AS varchar)),
                            (VARCHAR 'refs/tags/v1.0', VARCHAR '%s', true, VARCHAR 'commit', VARCHAR 'Alice', VARCHAR 'alice@example.com', VARCHAR 'Release 1.0\n', false, CAST(NULL AS varchar)),
                            (VARCHAR 'refs/tags/v1.0-alias', VARCHAR '%s', true, VARCHAR 'commit', VARCHAR 'Alice', VARCHAR 'alice@example.com', VARCHAR 'Release 1.0\n', false, CAST(NULL AS varchar)),
                            (VARCHAR 'refs/tags/v2.0-signed', VARCHAR '%s', true, VARCHAR 'commit', VARCHAR 'Alice', VARCHAR 'alice@example.com', VARCHAR 'Signed release 2.0\n', true, VARCHAR '%s')
                        """.formatted(
                                initialCommitId.getName(),
                                initialCommitId.getName(),
                                initialCommitId.getName(),
                                initialCommitId.getName(),
                                initialCommitId.getName(),
                                secondCommitId.getName(),
                                PGP_SIGNATURE));
    }

    @Test
    public void testBranchesEnrichments()
    {
        assertThat(query("SELECT short_name, is_head, is_merged, ahead_of_head, behind_head FROM branches"))
                .matches(
                        """
                        VALUES
                            (VARCHAR 'diverged', false, false, 1, 3),
                            (VARCHAR 'feature/sub', false, true, 0, 2),
                            (VARCHAR 'main', true, true, 0, 0),
                            (VARCHAR 'shared', false, true, 0, 2)
                        """);

        // detached HEAD: is_head is false for main, ahead_of_head is 1 relative to detached HEAD
        assertThat(query("SELECT short_name, is_head, ahead_of_head, behind_head FROM git.detached_repo.branches"))
                .matches("VALUES (VARCHAR 'main', false, 1, 0)");

        // empty repo and unborn symbolic branch chain: 0 branches without NPE
        assertThat(query("SELECT count(*) FROM git.empty_repo.branches")).matches("VALUES BIGINT '0'");
        assertThat(query("SELECT object_id FROM git.unborn_chain.branches")).returnsEmptyResult();

        // shallow repo: main is HEAD (0, 0), ahead above shallow returns exact (1, 0), diverged_shallow at shallow boundary returns (NULL, NULL)
        assertThat(query("SELECT short_name, is_head, ahead_of_head, behind_head FROM git.shallow_repo.branches"))
                .matches(
                        """
                        VALUES
                            (VARCHAR 'ahead', false, 1, 0),
                            (VARCHAR 'diverged_shallow', false, CAST(NULL AS integer), CAST(NULL AS integer)),
                            (VARCHAR 'main', true, 0, 0)
                        """);
    }

    @Test
    public void testObjectsEnrichments()
    {
        assertThat(query(
                """
                SELECT size, is_binary, line_count, text
                FROM objects
                WHERE object_id = '%s'
                """.formatted(textBlobId.getName())))
                .matches("VALUES (BIGINT '17', false, 3, VARCHAR 'line1\nline2\nline3')");

        assertThat(query(
                """
                SELECT size, is_binary, line_count, text
                FROM objects
                WHERE object_id = '%s'
                """.formatted(binaryBlobId.getName())))
                .matches("VALUES (BIGINT '6', true, CAST(NULL AS integer), CAST(NULL AS varchar))");

        // exceeds git.max-blob-size (2KB): size and line_count still work, text is NULL
        assertThat(query(
                """
                SELECT size, is_binary, line_count, text
                FROM objects
                WHERE object_id = '%s'
                """.formatted(largeTextBlobId.getName())))
                .matches("VALUES (BIGINT '3008', false, 2, CAST(NULL AS varchar))");
    }

    @Test
    public void testFilesAndTimeTravel()
    {
        // default (HEAD) snapshot includes submodules, symlinks, executables, attributes, contents, and oversized contents=NULL
        assertThat(query(
                """
                SELECT path, file_name, directory, file_mode, mode, size, is_binary, contents IS NOT NULL, text IS NOT NULL, element_at(attributes, 'linguist-documentation'), depth
                FROM files
                WHERE path IN ('README.md', 'docs/guide.md', 'run.sh', 'link.md', 'bin.dat', 'libs/core', 'large.txt')
                """))
                .matches(
                        """
                        VALUES
                            (VARCHAR 'README.md', VARCHAR 'README.md', VARCHAR '', VARCHAR 'file', VARCHAR '100644', BIGINT '1227', false, true, true, VARCHAR 'true', 0),
                            (VARCHAR 'bin.dat', VARCHAR 'bin.dat', VARCHAR '', VARCHAR 'file', VARCHAR '100644', BIGINT '6', true, true, false, CAST(NULL AS varchar), 0),
                            (VARCHAR 'docs/guide.md', VARCHAR 'guide.md', VARCHAR 'docs', VARCHAR 'file', VARCHAR '100644', BIGINT '17', false, true, true, VARCHAR 'true', 1),
                            (VARCHAR 'large.txt', VARCHAR 'large.txt', VARCHAR '', VARCHAR 'file', VARCHAR '100644', BIGINT '3008', false, false, false, CAST(NULL AS varchar), 0),
                            (VARCHAR 'libs/core', VARCHAR 'core', VARCHAR 'libs', VARCHAR 'submodule', VARCHAR '160000', CAST(NULL AS bigint), CAST(NULL AS boolean), false, false, CAST(NULL AS varchar), 1),
                            (VARCHAR 'link.md', VARCHAR 'link.md', VARCHAR '', VARCHAR 'symlink', VARCHAR '120000', BIGINT '9', false, true, true, VARCHAR 'true', 0),
                            (VARCHAR 'run.sh', VARCHAR 'run.sh', VARCHAR '', VARCHAR 'executable', VARCHAR '100755', BIGINT '18', false, true, true, CAST(NULL AS varchar), 0)
                        """);

        assertThat(query("SELECT from_utf8(contents) FROM files WHERE path = 'docs/guide.md'"))
                .matches("VALUES VARCHAR 'line1\nline2\nline3'");

        // prefix and depth pushdown on files
        assertThat(query("SELECT path FROM files WHERE path LIKE 'docs/%'"))
                .matches("VALUES VARCHAR 'docs/guide.md'");
        assertThat(query("SELECT count(*) FROM files WHERE depth = 0 AND path = 'docs/guide.md'"))
                .matches("VALUES BIGINT '0'");

        // FOR VERSION AS OF: annotated tag, nested tag, branch short name, tag-before-branch precedence on collision, full ref, full SHA, abbreviated SHA
        assertThat(query("SELECT text FROM files FOR VERSION AS OF 'v1.0' WHERE path = 'README.md'"))
                .matches("VALUES VARCHAR 'line1\nline2\nline3'");
        assertThat(query("SELECT text FROM files FOR VERSION AS OF 'nested' WHERE path = 'README.md'"))
                .matches("VALUES VARCHAR 'line1\nline2\nline3'");
        assertThat(query("SELECT path, text FROM files FOR VERSION AS OF 'feature/sub' WHERE path = 'feature.txt'"))
                .matches("VALUES (VARCHAR 'feature.txt', VARCHAR 'feature file\n')");
        // 'shared' collides between refs/tags/shared (initialCommitId, has delete-me.txt) and refs/heads/shared (featureCommitId, has feature.txt):
        // gitrevisions(7) resolves tags before branches
        assertThat(query("SELECT count(*) FROM files FOR VERSION AS OF 'shared' WHERE path = 'delete-me.txt'"))
                .matches("VALUES BIGINT '1'");
        assertThat(query("SELECT count(*) FROM files FOR VERSION AS OF 'refs/heads/shared' WHERE path = 'feature.txt'"))
                .matches("VALUES BIGINT '1'");
        assertThat(query("SELECT text FROM files FOR VERSION AS OF '%s' WHERE path = 'README.md'".formatted(initialCommitId.getName())))
                .matches("VALUES VARCHAR 'line1\nline2\nline3'");
        assertThat(query("SELECT text FROM files FOR VERSION AS OF '%s' WHERE path = 'README.md'".formatted(initialCommitId.getName().substring(0, 8))))
                .matches("VALUES VARCHAR 'line1\nline2\nline3'");
        // gitrevisions(7) steps 2 (refs/<name>) and 6 (refs/remotes/<name>/HEAD)
        assertThat(query("SELECT path, text FROM files FOR VERSION AS OF 'pull/42/head' WHERE path = 'feature.txt'"))
                .matches("VALUES (VARCHAR 'feature.txt', VARCHAR 'feature file\n')");
        assertThat(query("SELECT count(*) FROM files FOR VERSION AS OF 'origin' WHERE path = 'libs/core'"))
                .matches("VALUES BIGINT '1'");

        // FOR TIMESTAMP AS OF: short & long precisions, DATE, and explicit UTC & non-UTC session time zones
        Session utcSession = Session.builder(getSession())
                .setTimeZoneKey(TimeZoneKey.UTC_KEY)
                .build();
        assertThat(query("SELECT text FROM files FOR TIMESTAMP AS OF TIMESTAMP '2024-01-01 12:00:00 UTC' WHERE path = 'README.md'"))
                .matches("VALUES VARCHAR 'line1\nline2\nline3'");
        assertThat(query("SELECT text FROM files FOR TIMESTAMP AS OF TIMESTAMP '2024-01-01 12:00:00.123456 UTC' WHERE path = 'README.md'"))
                .matches("VALUES VARCHAR 'line1\nline2\nline3'");
        assertThat(query(utcSession, "SELECT text FROM files FOR TIMESTAMP AS OF TIMESTAMP '2024-01-01 12:00:00.123456789' WHERE path = 'README.md'"))
                .matches("VALUES VARCHAR 'line1\nline2\nline3'");
        assertThat(query("SELECT count(*) FROM files FOR TIMESTAMP AS OF TIMESTAMP '2024-01-02 12:00:00 UTC' WHERE path = 'libs/core'"))
                .matches("VALUES BIGINT '1'");
        assertThat(query("SELECT count(*) FROM files FOR TIMESTAMP AS OF DATE '2024-01-02' WHERE path = 'README.md'"))
                .matches("VALUES BIGINT '1'");
        assertThat(query("SELECT count(*) FROM files FOR TIMESTAMP AS OF TIMESTAMP '2020-01-01 00:00:00 UTC'"))
                .matches("VALUES BIGINT '0'");

        // non-UTC session time zone: 2024-01-02 04:30:00 America/New_York == 2024-01-02 09:30:00Z (before commit 2 at 10:00Z -> resolves commit 1)
        Session nySession = Session.builder(getSession())
                .setTimeZoneKey(TimeZoneKey.getTimeZoneKey("America/New_York"))
                .build();
        assertThat(query(nySession, "SELECT text FROM files FOR TIMESTAMP AS OF TIMESTAMP '2024-01-02 04:30:00' WHERE path = 'README.md'"))
                .matches("VALUES VARCHAR 'line1\nline2\nline3'");

        // empty repository returns 0 rows
        assertThat(query("SELECT count(*) FROM git.empty_repo.files")).matches("VALUES BIGINT '0'");

        // invalid, unreachable, shallow-boundary, and unsupported time-travel queries fail cleanly
        assertQueryFails("SELECT * FROM files FOR VERSION AS OF 'does-not-exist'", ".*Unknown version reference.*");
        assertQueryFails("SELECT * FROM files FOR VERSION AS OF '%s'".formatted(unreachableCommitId.getName()), ".*Unknown version reference.*");
        assertQueryFails("SELECT * FROM files FOR VERSION AS OF 'blob-tag'", ".*does not point to a commit.*");
        assertQueryFails("SELECT * FROM commits FOR VERSION AS OF 'v1.0'", ".*does not support versioned queries.*");
        assertQueryFails("SELECT * FROM git.shallow_repo.files FOR TIMESTAMP AS OF TIMESTAMP '2024-01-01 00:00:00 UTC'", ".*shallow clone boundary.*");
    }

    @Test
    public void testRefsTable()
    {
        assertThat(query("SELECT name, ref_type, is_symbolic, symbolic_target, target_type FROM refs WHERE name IN ('HEAD', 'refs/heads/main', 'refs/remotes/origin/HEAD', 'refs/tags/v1.0', 'refs/tags/blob-tag', 'refs/pull/42/head', 'refs/notes/commits')"))
                .matches(
                        """
                        VALUES
                            (VARCHAR 'HEAD', VARCHAR 'head', true, VARCHAR 'refs/heads/main', VARCHAR 'commit'),
                            (VARCHAR 'refs/heads/main', VARCHAR 'branch', false, CAST(NULL AS varchar), VARCHAR 'commit'),
                            (VARCHAR 'refs/notes/commits', VARCHAR 'note', false, CAST(NULL AS varchar), VARCHAR 'commit'),
                            (VARCHAR 'refs/pull/42/head', VARCHAR 'pull', false, CAST(NULL AS varchar), VARCHAR 'commit'),
                            (VARCHAR 'refs/remotes/origin/HEAD', VARCHAR 'remote', true, VARCHAR 'refs/heads/main', VARCHAR 'commit'),
                            (VARCHAR 'refs/tags/blob-tag', VARCHAR 'tag', false, CAST(NULL AS varchar), VARCHAR 'blob'),
                            (VARCHAR 'refs/tags/v1.0', VARCHAR 'tag', false, CAST(NULL AS varchar), VARCHAR 'commit')
                        """);

        // annotated tag object_id differs from peeled_object_id
        assertThat(query("SELECT object_id, peeled_object_id FROM refs WHERE name = 'refs/tags/v1.0'"))
                .matches("VALUES (VARCHAR '%s', VARCHAR '%s')".formatted(annotatedTagId.getName(), initialCommitId.getName()));

        // unborn symbolic HEAD in empty repository and multi-hop unborn symbolic chain
        assertThat(query("SELECT name, ref_type, object_id, peeled_object_id, target_type, is_symbolic, symbolic_target FROM git.empty_repo.refs"))
                .matches("VALUES (VARCHAR 'HEAD', VARCHAR 'head', CAST(NULL AS varchar), CAST(NULL AS varchar), CAST(NULL AS varchar), true, VARCHAR 'refs/heads/main')");
        assertThat(query("SELECT name, ref_type, object_id, is_symbolic, symbolic_target FROM git.unborn_chain.refs"))
                .matches(
                        """
                        VALUES
                            (VARCHAR 'HEAD', VARCHAR 'head', CAST(NULL AS varchar), true, VARCHAR 'refs/heads/alias'),
                            (VARCHAR 'refs/heads/alias', VARCHAR 'branch', CAST(NULL AS varchar), true, VARCHAR 'refs/heads/unborn')
                        """);

        // partial clone: annotated tag pointing to an omitted blob still succeeds on tags, refs, commits, and SHA-versioned path-only files
        assertThat(query("SELECT name, commit_id, target_type, message FROM git.partial_repo.tags WHERE name = 'refs/tags/omitted-blob-tag'"))
                .matches("VALUES (VARCHAR 'refs/tags/omitted-blob-tag', CAST(NULL AS varchar), VARCHAR 'blob', VARCHAR 'Tag pointing to omitted blob\n')");
        assertThat(query("SELECT name, peeled_object_id, target_type FROM git.partial_repo.refs WHERE name = 'refs/tags/omitted-blob-tag'"))
                .matches("VALUES (VARCHAR 'refs/tags/omitted-blob-tag', VARCHAR '1111111111111111111111111111111111111111', VARCHAR 'blob')");
        assertThat(query("SELECT count(*) FROM git.partial_repo.commits"))
                .matches("VALUES BIGINT '1'");
        assertThat(query("SELECT path FROM git.partial_repo.files FOR VERSION AS OF '%s'".formatted(partialCommitId.getName())))
                .matches("VALUES VARCHAR 'p.txt'");
        assertThat(query("SELECT path FROM git.partial_repo.files FOR VERSION AS OF '%s'".formatted(partialCommitId.getName().substring(0, 8))))
                .matches("VALUES VARCHAR 'p.txt'");
        assertQueryFails("SELECT * FROM git.partial_repo.files", ".*partial clone.*");
    }

    @Test
    public void testDiffsTableTruncationAndEdgeCases(@TempDir Path tempDir)
            throws Exception
    {
        // README.md modification in secondCommitId has 1 hunk and exceeds 1KB max-patch-bytes -> truncated cleanly
        assertThat(query(
                """
                SELECT change_type, is_truncated, cardinality(hunks), hunks[1].old_start, hunks[1].old_lines, hunks[1].new_start, hunks[1].new_lines
                FROM diffs
                WHERE commit_id = '%s' AND path_name = 'README.md'
                """.formatted(secondCommitId.getName())))
                .matches("VALUES (VARCHAR 'modified', true, BIGINT '1', 1, 3, 1, 4)");

        String truncatedPatch = (String) computeScalar("SELECT patch FROM diffs WHERE commit_id = '%s' AND path_name = 'README.md'".formatted(secondCommitId.getName()));
        assertThat(truncatedPatch).contains("diff --git a/README.md b/README.md");
        assertThat(truncatedPatch.getBytes(UTF_8).length).isLessThanOrEqualTo(1024);
        assertThat(truncatedPatch).doesNotContain("\uFFFD");

        // non-UTF-8 file (500 bytes of 0xFF < 1024 raw, but U+FFFD expansion > 1024 UTF-8 bytes) MUST truncate on final UTF-8 bytes
        assertThat(query("SELECT is_truncated FROM diffs WHERE commit_id = '%s' AND path_name = 'latin1.txt'".formatted(secondCommitId.getName())))
                .matches("VALUES true");
        String latin1Patch = (String) computeScalar("SELECT patch FROM diffs WHERE commit_id = '%s' AND path_name = 'latin1.txt'".formatted(secondCommitId.getName()));
        assertThat(latin1Patch.getBytes(UTF_8).length).isLessThanOrEqualTo(1024);

        // multiple hunks, rename, delete (with old_path_name pushdown), and binary file (0 hunks)
        assertThat(query(
                """
                SELECT cardinality(hunks), hunks[1].old_start, hunks[2].old_start
                FROM diffs
                WHERE commit_id = '%s' AND path_name = 'multi.txt'
                """.formatted(secondCommitId.getName())))
                .matches("VALUES (BIGINT '2', 1, 9)");
        assertThat(query(
                """
                SELECT change_type, old_path_name, path_name, cardinality(hunks)
                FROM diffs
                WHERE commit_id = '%s' AND old_path_name IN ('delete-me.txt', 'old-name.txt')
                """.formatted(secondCommitId.getName())))
                .matches(
                        """
                        VALUES
                            (VARCHAR 'deleted', VARCHAR 'delete-me.txt', CAST(NULL AS varchar), BIGINT '1'),
                            (VARCHAR 'renamed', VARCHAR 'old-name.txt', VARCHAR 'new-name.txt', BIGINT '0')
                        """);
        assertThat(query("SELECT change_type, cardinality(hunks) FROM diffs WHERE commit_id = '%s' AND path_name = 'bin.dat'".formatted(initialCommitId.getName())))
                .matches("VALUES (VARCHAR 'added', BIGINT '0')");

        // invalid diff config must fail cleanly during DiffsTable construction without leaking resources
        Path badConfigRepo = tempDir.resolve("bad-diff-config");
        try (Git git = Git.init().setDirectory(badConfigRepo.toFile()).setInitialBranch("main").call()) {
            git.commit().setMessage("init").setAllowEmpty(true).setSign(false).call();
            StoredConfig config = git.getRepository().getConfig();
            config.setString("diff", null, "algorithm", "nonexistent-algorithm");
            config.save();
            assertThatThrownBy(() -> new DiffsTable(1024L).read(git, git.getRepository().getRefDatabase().getRefs(), ScanFilter.empty()))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    public void testSubmodulesTable()
    {
        assertThat(query(
                """
                SELECT name, path, url, branch, submodule_commit_id
                FROM submodules
                WHERE commit_id = '%s' AND path LIKE 'libs/%%'
                """.formatted(secondCommitId.getName())))
                .matches(
                        """
                        VALUES
                            (VARCHAR 'libs/config_only', VARCHAR 'libs/config_only', VARCHAR 'https://github.com/org/config-only.git', CAST(NULL AS varchar), CAST(NULL AS varchar)),
                            (VARCHAR 'libs/core', VARCHAR 'libs/core', VARCHAR 'https://***@github.com/org/core.git', VARCHAR 'main', VARCHAR '%s'),
                            (CAST(NULL AS varchar), VARCHAR 'libs/orphan', CAST(NULL AS varchar), CAST(NULL AS varchar), VARCHAR '%s')
                        """.formatted(subCommitId.getName(), orphanSubCommitId.getName()));

        // mixed-encoding directory (UTF-8 "é" with 0xFF child) must not be pruned by exact path pushdown
        String mixedPath = "Ã©/ÿ";
        assertThat(query("SELECT path, submodule_commit_id FROM submodules WHERE commit_id = '%s' AND path = '%s'".formatted(secondCommitId.getName(), mixedPath)))
                .matches("VALUES (VARCHAR '%s', VARCHAR '%s')".formatted(mixedPath, orphanSubCommitId.getName()));

        // malformed .gitmodules does not fail the scan
        assertThat(query("SELECT count(*) FROM submodules WHERE commit_id = '%s'".formatted(divergedCommitId.getName())))
                .matches("VALUES BIGINT '0'");
    }

    @Test
    public void testNotesTable()
    {
        assertThat(query("SELECT note_ref, target_object_id, note_object_id IS NOT NULL, contents FROM notes"))
                .matches(
                        """
                        VALUES
                            (VARCHAR 'refs/notes/ci', VARCHAR '%s', true, VARCHAR 'ci: green'),
                            (VARCHAR 'refs/notes/commits', VARCHAR '%s', true, VARCHAR 'reviewed: ok'),
                            (VARCHAR 'refs/notes/oversized', VARCHAR '%s', true, CAST(NULL AS varchar)),
                            (VARCHAR 'refs/notes/tree-only', VARCHAR '%s', true, VARCHAR 'tree-note-payload')
                        """.formatted(secondCommitId.getName(), initialCommitId.getName(), initialCommitId.getName(), mergeCommitId.getName()));

        assertThat(query("SELECT contents FROM notes WHERE note_ref = 'refs/notes/ci'"))
                .matches("VALUES VARCHAR 'ci: green'");
    }

    @Test
    public void testConfigTableRedaction()
    {
        assertThat(query("SELECT value FROM config WHERE section = 'remote' AND subsection = 'origin' AND name = 'url'"))
                .matches("VALUES VARCHAR 'https://***@github.com/org/repo.git'");
        assertThat(query("SELECT value FROM config WHERE section = 'remote' AND subsection = 'origin' AND name = 'proxy'"))
                .matches("VALUES VARCHAR '***@remote-proxy.internal:8080'");
        assertThat(query("SELECT value FROM config WHERE section = 'http' AND subsection IS NULL AND name = 'extraHeader'"))
                .matches("VALUES VARCHAR '***'");
        assertThat(query("SELECT value FROM config WHERE section = 'http' AND subsection IS NULL AND name = 'cookieFile'"))
                .matches("VALUES VARCHAR '***'");
        assertThat(query("SELECT value FROM config WHERE section = 'http' AND subsection IS NULL AND name = 'proxy'"))
                .matches("VALUES VARCHAR '***@proxy.internal:8080'");
        assertThat(query("SELECT subsection, value FROM config WHERE section = 'http' AND subsection IS NOT NULL AND name = 'extraHeader'"))
                .matches("VALUES (VARCHAR 'https://***@corp.example', VARCHAR '***')");
        assertThat(query("SELECT value FROM config WHERE section = 'credential' AND subsection IS NULL AND name = 'helper'"))
                .matches("VALUES VARCHAR '***'");
        assertThat(query("SELECT subsection, value FROM config WHERE section = 'credential' AND subsection IS NOT NULL AND name = 'username'"))
                .matches("VALUES (VARCHAR 'https://***@corp.example', VARCHAR '***')");
        assertThat(query("SELECT value FROM config WHERE section = 'custom' AND name = 'apiToken'"))
                .matches("VALUES VARCHAR '***'");
        assertThat(query("SELECT value FROM config WHERE section = 'custom' AND name = 'safeKey'"))
                .matches("VALUES VARCHAR 'visible-value'");
        assertThat(query("SELECT value FROM config WHERE section = 'custom' AND name = 'multiKey'"))
                .matches("VALUES VARCHAR 'v1', VARCHAR 'v2'");
        assertThat(query("SELECT value FROM config WHERE section = 'custom' AND name = 'emptyValue'"))
                .matches("VALUES CAST(NULL AS varchar)");
        assertThat(query("SELECT value FROM config WHERE section = 'custom' AND name = 'emptyFlag'"))
                .matches("VALUES VARCHAR ''");

        // no secret string appears anywhere in config output
        assertThat(query("SELECT count(*) FROM config WHERE value LIKE '%secret%' OR value LIKE '%pw%' OR value LIKE '%rempass%' OR value LIKE '%tok-12345%' OR subsection LIKE '%pw%'"))
                .matches("VALUES BIGINT '0'");
    }

    @Test
    public void testReflogTableAndMemoryAccounting()
            throws Exception
    {
        assertThat(query(
                """
                SELECT entry_index, old_object_id, new_object_id, who_name, who_email, entry_time IS NOT NULL, comment
                FROM reflog
                WHERE ref_name = 'refs/heads/main'
                """))
                .matches(
                        """
                        VALUES
                            (0, VARCHAR '%s', VARCHAR '%s', VARCHAR 'Alice', VARCHAR 'alice@example.com', true, VARCHAR 'merge feature/sub: Merge made'),
                            (1, VARCHAR '%s', VARCHAR '%s', VARCHAR 'Alice', VARCHAR 'alice@example.com', true, VARCHAR 'commit: Update README and add submodules'),
                            (2, VARCHAR '%s', VARCHAR '%s', VARCHAR 'Alice', VARCHAR 'alice@example.com', true, VARCHAR 'commit (initial): Initial release')
                        """.formatted(
                                secondCommitId.getName(),
                                mergeCommitId.getName(),
                                initialCommitId.getName(),
                                secondCommitId.getName(),
                                ObjectId.zeroId().getName(),
                                initialCommitId.getName()));

        assertThat(query("SELECT count(*) FROM reflog WHERE ref_name = 'HEAD'"))
                .matches("VALUES BIGINT '2'");
        assertThat(query("SELECT count(*) FROM (SELECT * FROM reflog LIMIT 1)"))
                .matches("VALUES BIGINT '1'");
        assertThat(query("SELECT count(*) FROM git.empty_repo.reflog"))
                .matches("VALUES BIGINT '0'");

        // direct iterator check: lazy loading accounts retained bytes while reading and releases them on close()
        try (Git git = Git.open(repoDir.toFile())) {
            RowIterator<ReflogTable.ReflogRow> iterator = new ReflogTable().read(
                    git,
                    git.getRepository().getRefDatabase().getRefs(),
                    ScanFilter.builder().setLimit(OptionalLong.of(1)).build());
            long initialBytes = iterator.getRetainedSizeInBytes();
            assertThat(iterator.hasNext()).isTrue();
            iterator.next();
            assertThat(iterator.getRetainedSizeInBytes()).isGreaterThan(initialBytes);
            assertThat(iterator.hasNext()).isFalse();
            iterator.close();
            assertThat(iterator.getRetainedSizeInBytes()).isEqualTo(initialBytes);
        }
    }

    @Test
    public void testTableStatisticsForNewTables(@TempDir Path tempDir)
    {
        GitConfig config = new GitConfig()
                .setUrl(repoDir.toUri())
                .setAllowedSchemes(Set.of("file"))
                .setCloneMode(RepositoryMode.LOCAL_DIRECT)
                .setCacheDirectory(tempDir.resolve("cache").toFile());
        GitClient client = new GitClient(config, TESTING_TYPE_MANAGER);
        GitRepositoryManager manager = new GitRepositoryManager(config);
        try {
            GitTableStatistics stats = new GitTableStatistics(manager, new RefreshGenerations(config));

            // config.value must allow nulls (nullsFraction unknown)
            TableStatistics configStats = stats.getTableStatistics(
                    new GitTableHandle("default", "config", TupleDomain.all()),
                    client.getTable("default", "config"));
            ColumnStatistics valueStats = findColumnStats(configStats, "value");
            assertThat(valueStats.getNullsFraction()).isEqualTo(Estimate.unknown());

            // refs estimate includes all refs (branches, tags, notes, remotes, pull, replace, HEAD)
            TableStatistics refsStats = stats.getTableStatistics(
                    new GitTableHandle("default", "refs", TupleDomain.all()),
                    client.getTable("default", "refs"));
            assertThat(refsStats.getRowCount().getValue()).isGreaterThanOrEqualTo(17.0);
            assertThat(findColumnStats(refsStats, "is_symbolic").getDistinctValuesCount().getValue()).isLessThanOrEqualTo(2.0);

            // boolean NDV capped at 2 and patch/text average bytes = 1024
            TableStatistics diffsStats = stats.getTableStatistics(
                    new GitTableHandle("default", "diffs", TupleDomain.all()),
                    client.getTable("default", "diffs"));
            assertThat(findColumnStats(diffsStats, "is_truncated").getDistinctValuesCount().getValue()).isLessThanOrEqualTo(2.0);
            assertThat(findColumnStats(diffsStats, "patch").getDataSize().getValue())
                    .isEqualTo(diffsStats.getRowCount().getValue() * 1024.0);
        }
        finally {
            manager.close();
        }
    }

    private static ColumnStatistics findColumnStats(TableStatistics tableStatistics, String columnName)
    {
        for (Map.Entry<ColumnHandle, ColumnStatistics> entry : tableStatistics.getColumnStatistics().entrySet()) {
            if (((GitColumnHandle) entry.getKey()).columnName().equals(columnName)) {
                return entry.getValue();
            }
        }
        throw new AssertionError("Missing column statistics for " + columnName);
    }

    private static void updateRef(Git git, String name, ObjectId target)
            throws Exception
    {
        RefUpdate update = git.getRepository().updateRef(name);
        update.setNewObjectId(target);
        update.setForceUpdate(true);
        assertThat(update.update()).isIn(RefUpdate.Result.NEW, RefUpdate.Result.FORCED, RefUpdate.Result.FAST_FORWARD);
    }

    private static void updateRefWithLog(Git git, String name, ObjectId target, PersonIdent ident, String message)
            throws Exception
    {
        RefUpdate update = git.getRepository().updateRef(name);
        update.setNewObjectId(target);
        update.setForceUpdate(true);
        update.setRefLogIdent(ident);
        update.setRefLogMessage(message, false);
        update.setForceRefLog(true);
        assertThat(update.update()).isIn(RefUpdate.Result.NEW, RefUpdate.Result.FORCED, RefUpdate.Result.FAST_FORWARD);
    }
}
