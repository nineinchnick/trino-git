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

import io.airlift.json.JsonCodec;
import io.trino.spi.connector.SchemaTableName;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Optional;

import static io.airlift.json.JsonCodec.jsonCodec;
import static org.assertj.core.api.Assertions.assertThat;

public class TestGitSplit
{
    private final GitSplit split = new GitSplit(new SchemaTableName("default", "tableName"), Optional.empty(), Snapshot.latest(0));

    @Test
    public void testAddresses()
    {
        assertThat(split.isRemotelyAccessible()).isTrue();
    }

    @Test
    public void testJsonRoundTrip()
    {
        JsonCodec<GitSplit> codec = jsonCodec(GitSplit.class);
        String json = codec.toJson(split);
        GitSplit copy = codec.fromJson(json);
        assertThat(copy).isEqualTo(split);
        assertThat(json).doesNotContain("uri");
        assertThat(json).doesNotContain("retainedSizeInBytes");

        assertThat(copy.isRemotelyAccessible()).isTrue();

        GitSplit populated = GitSplit.builder(
                        new SchemaTableName("default", "trees"),
                        new Snapshot(3, Optional.of(Map.of("refs/heads/main", "0123456789012345678901234567890123456789")), Optional.of("refs/heads/main")))
                .setCommitIds(Optional.of(List.of("0123456789012345678901234567890123456789")))
                .setPaths(Optional.of(List.of("README.md")))
                .setSplitAffinity(false)
                .build();
        assertThat(populated.getAffinityKey()).isEmpty();
        assertThat(split.getAffinityKey()).contains("default");
        String populatedJson = codec.toJson(populated);
        assertThat(populatedJson).doesNotContain("retainedSizeInBytes");
        assertThat(codec.fromJson(populatedJson)).isEqualTo(populated);
    }

    @Test
    public void testRetainedSize()
    {
        GitSplit withCommits = new GitSplit(new SchemaTableName("default", "tableName"), Optional.of(List.of("a", "b")), Snapshot.latest(0));
        assertThat(withCommits.getRetainedSizeInBytes()).isGreaterThan(split.getRetainedSizeInBytes());
    }
}
