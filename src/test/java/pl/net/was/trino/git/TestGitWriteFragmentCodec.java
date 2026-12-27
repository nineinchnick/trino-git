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

import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.spi.TrinoException;
import org.eclipse.jgit.lib.FileMode;
import org.junit.jupiter.api.Test;
import pl.net.was.trino.git.GitWriteFragmentCodec.BranchAction;
import pl.net.was.trino.git.GitWriteFragmentCodec.BranchFragmentMutation;
import pl.net.was.trino.git.GitWriteFragmentCodec.CommitFragmentRecord;
import pl.net.was.trino.git.GitWriteFragmentCodec.FileAction;
import pl.net.was.trino.git.GitWriteFragmentCodec.FileFragmentMutation;
import pl.net.was.trino.git.GitWriteFragmentCodec.NoteAction;
import pl.net.was.trino.git.GitWriteFragmentCodec.NoteFragmentMutation;
import pl.net.was.trino.git.GitWriteFragmentCodec.TagAction;
import pl.net.was.trino.git.GitWriteFragmentCodec.TagFragmentMutation;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Random;

import static io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR;
import static io.trino.spi.StandardErrorCode.INVALID_ARGUMENTS;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestGitWriteFragmentCodec
{
    private static final String OID_A = "1111111111111111111111111111111111111111";
    private static final String OID_B = "2222222222222222222222222222222222222222";

    @Test
    public void testAllFragmentKindsRoundTrip()
    {
        List<BranchFragmentMutation> branches = List.of(
                new BranchFragmentMutation(BranchAction.INSERT, "refs/heads/feat", Optional.of("0".repeat(40)), Optional.of(OID_A)),
                new BranchFragmentMutation(BranchAction.UPDATE, "refs/heads/dev", Optional.of(OID_A), Optional.of(OID_B)),
                new BranchFragmentMutation(BranchAction.DELETE, "refs/heads/old", Optional.of(OID_B), Optional.empty()));
        assertThat(GitWriteFragmentCodec.decodeBranches(GitWriteFragmentCodec.encodeBranches(branches), 1024, 100))
                .isEqualTo(branches);

        List<TagFragmentMutation> tags = List.of(
                new TagFragmentMutation(TagAction.CREATE, "refs/tags/v1", Optional.of("0".repeat(40)), Optional.of(OID_A), false, Optional.empty(), Optional.empty(), Optional.empty(), OptionalLong.empty(), Optional.empty()),
                new TagFragmentMutation(TagAction.UPDATE, "refs/tags/v2", Optional.of(OID_A), Optional.empty(), true, Optional.of("Release 2"), Optional.of("Alice"), Optional.of("a@example.com"), OptionalLong.of(1_700_000_000_000L), Optional.of("UTC")));
        assertThat(GitWriteFragmentCodec.decodeTags(GitWriteFragmentCodec.encodeTags(tags), 1024, 100))
                .isEqualTo(tags);

        List<NoteFragmentMutation> notes = List.of(
                new NoteFragmentMutation(NoteAction.INSERT, "refs/notes/commits", OID_A, Optional.empty(), Optional.of("note text")),
                new NoteFragmentMutation(NoteAction.DELETE, "refs/notes/review", OID_B, Optional.of(OID_A), Optional.empty()));
        assertThat(GitWriteFragmentCodec.decodeNotes(GitWriteFragmentCodec.encodeNotes(notes), 1024, 100))
                .isEqualTo(notes);

        List<FileFragmentMutation> files = List.of(
                new FileFragmentMutation(FileAction.CREATE, "a.txt", FileMode.REGULAR_FILE.getBits(), Optional.of(Slices.utf8Slice("hello")), Optional.empty(), Optional.empty()),
                new FileFragmentMutation(FileAction.COPY_BLOB, "b.sh", FileMode.EXECUTABLE_FILE.getBits(), Optional.empty(), Optional.of(OID_A), Optional.of("old.sh")),
                new FileFragmentMutation(FileAction.DELETE, "c.txt", 0, Optional.empty(), Optional.empty(), Optional.of("c.txt")));
        assertThat(GitWriteFragmentCodec.decodeFiles(GitWriteFragmentCodec.encodeFiles(files), 1024, 100))
                .isEqualTo(files);

        List<byte[]> blobs = List.of("blob1".getBytes(UTF_8), new byte[] {0, 1, 2, 3});
        List<byte[]> decodedBlobs = GitWriteFragmentCodec.decodeObjects(GitWriteFragmentCodec.encodeObjects(blobs), 1024, 100);
        assertThat(decodedBlobs).hasSize(2);
        assertThat(decodedBlobs.get(0)).isEqualTo(blobs.get(0));
        assertThat(decodedBlobs.get(1)).isEqualTo(blobs.get(1));

        List<CommitFragmentRecord> commits = List.of(
                new CommitFragmentRecord(
                        OID_A,
                        List.of(OID_B),
                        "Commit msg",
                        Optional.of("Alice"),
                        Optional.of("alice@example.com"),
                        OptionalLong.of(1_700_000_000_000L),
                        Optional.of("UTC"),
                        Optional.empty(),
                        Optional.empty(),
                        OptionalLong.empty(),
                        Optional.empty()));
        assertThat(GitWriteFragmentCodec.decodeCommits(GitWriteFragmentCodec.encodeCommits(commits), 1024, 100))
                .isEqualTo(commits);
    }

    @Test
    public void testChunkedFragmentEncodingOutOfOrderReassemblyAndCorruption()
    {
        byte[] randomBlob = new byte[20_000];
        new Random(42).nextBytes(randomBlob);
        List<Slice> chunks = GitWriteFragmentCodec.encodeObjects(List.of(randomBlob), 4096);
        assertThat(chunks.size()).isGreaterThan(3);
        for (Slice chunk : chunks) {
            assertThat(chunk.length()).isLessThanOrEqualTo(4096 + 64);
        }

        // out-of-order reassembly succeeds
        List<Slice> reversed = new ArrayList<>(chunks);
        Collections.reverse(reversed);
        List<byte[]> decoded = GitWriteFragmentCodec.decodeObjects(reversed, 64_000, 10);
        assertThat(decoded).hasSize(1);
        assertThat(decoded.getFirst()).isEqualTo(randomBlob);

        // missing chunk rejected
        List<Slice> missing = chunks.subList(0, chunks.size() - 1);
        assertThatThrownBy(() -> GitWriteFragmentCodec.decodeObjects(missing, 64_000, 10))
                .isInstanceOf(TrinoException.class)
                .extracting(e -> ((TrinoException) e).getErrorCode())
                .isEqualTo(GENERIC_INTERNAL_ERROR.toErrorCode());

        // duplicate chunk rejected
        List<Slice> duplicate = new ArrayList<>(chunks);
        duplicate.add(chunks.getFirst());
        assertThatThrownBy(() -> GitWriteFragmentCodec.decodeObjects(duplicate, 64_000, 10))
                .isInstanceOf(TrinoException.class)
                .extracting(e -> ((TrinoException) e).getErrorCode())
                .isEqualTo(GENERIC_INTERNAL_ERROR.toErrorCode());
    }

    @Test
    public void testCumulativeBudgetTruncatedAndDecompressionStreamCap()
            throws Exception
    {
        List<Slice> frag1 = GitWriteFragmentCodec.encodeObjects(List.of(new byte[600]));
        List<Slice> frag2 = GitWriteFragmentCodec.encodeObjects(List.of(new byte[600]));
        List<Slice> both = List.of(frag1.getFirst(), frag2.getFirst());

        assertThatThrownBy(() -> GitWriteFragmentCodec.decodeObjects(both, 1000, 100))
                .isInstanceOf(TrinoException.class)
                .extracting(e -> ((TrinoException) e).getErrorCode())
                .isEqualTo(INVALID_ARGUMENTS.toErrorCode());

        assertThatThrownBy(() -> GitWriteFragmentCodec.decodeObjects(both, 10_000, 1))
                .isInstanceOf(TrinoException.class)
                .extracting(e -> ((TrinoException) e).getErrorCode())
                .isEqualTo(INVALID_ARGUMENTS.toErrorCode());

        // cumulative notes string budget fails before allocating second fragment's note
        List<Slice> note1 = GitWriteFragmentCodec.encodeNotes(List.of(
                new NoteFragmentMutation(NoteAction.INSERT, "refs/notes/commits", OID_A, Optional.empty(), Optional.of("a".repeat(600)))));
        List<Slice> note2 = GitWriteFragmentCodec.encodeNotes(List.of(
                new NoteFragmentMutation(NoteAction.INSERT, "refs/notes/commits", OID_B, Optional.empty(), Optional.of("b".repeat(600)))));
        assertThatThrownBy(() -> GitWriteFragmentCodec.decodeNotes(List.of(note1.getFirst(), note2.getFirst()), 1000, 10))
                .isInstanceOf(TrinoException.class)
                .extracting(e -> ((TrinoException) e).getErrorCode())
                .isEqualTo(INVALID_ARGUMENTS.toErrorCode());

        // kind mismatch rejected
        assertThatThrownBy(() -> GitWriteFragmentCodec.decodeBranches(frag1, 10_000, 100))
                .isInstanceOf(TrinoException.class)
                .extracting(e -> ((TrinoException) e).getErrorCode())
                .isEqualTo(GENERIC_INTERNAL_ERROR.toErrorCode());

        // truncated fragment rejected
        Slice valid = frag1.getFirst();
        Slice truncated = valid.slice(0, valid.length() / 2);
        assertThatThrownBy(() -> GitWriteFragmentCodec.decodeObjects(List.of(truncated), 10_000, 10))
                .isInstanceOf(TrinoException.class)
                .extracting(e -> ((TrinoException) e).getErrorCode())
                .isEqualTo(GENERIC_INTERNAL_ERROR.toErrorCode());

        // malformed chunk claiming Integer.MAX_VALUE length is rejected before allocation
        ByteArrayOutputStream badChunk = new ByteArrayOutputStream();
        try (DataOutputStream out = new DataOutputStream(badChunk)) {
            out.writeInt(0x47495457);
            out.writeByte(1);
            out.writeByte(7); // KIND_CHUNK
            out.writeLong(1L);
            out.writeLong(2L);
            out.writeInt(0);
            out.writeInt(1);
            out.writeInt(Integer.MAX_VALUE);
            out.write(new byte[4]);
        }
        assertThatThrownBy(() -> GitWriteFragmentCodec.decodeObjects(List.of(Slices.wrappedBuffer(badChunk.toByteArray())), 64_000, 10))
                .isInstanceOf(TrinoException.class)
                .extracting(e -> ((TrinoException) e).getErrorCode())
                .isEqualTo(GENERIC_INTERNAL_ERROR.toErrorCode());

        // valid batch of maximum-length 4096-byte file renames fits cleanly within the metadata allowance
        String longSource = "s".repeat(4096);
        String longTarget = "t".repeat(4096);
        List<FileFragmentMutation> longRenames = new ArrayList<>();
        for (int i = 0; i < 20; i++) {
            longRenames.add(new FileFragmentMutation(
                    FileAction.COPY_BLOB,
                    longTarget.substring(0, 4090) + "%06d".formatted(i),
                    FileMode.REGULAR_FILE.getBits(),
                    Optional.empty(),
                    Optional.of(OID_A),
                    Optional.of(longSource.substring(0, 4090) + "%06d".formatted(i))));
        }
        assertThat(GitWriteFragmentCodec.decodeFiles(GitWriteFragmentCodec.encodeFiles(longRenames), 1024, 20))
                .isEqualTo(longRenames);
    }
}
