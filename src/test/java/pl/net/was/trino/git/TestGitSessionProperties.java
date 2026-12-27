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
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.session.PropertyMetadata;
import io.trino.testing.TestingConnectorSession;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static io.trino.spi.StandardErrorCode.INVALID_SESSION_PROPERTY;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestGitSessionProperties
{
    @Test
    public void testDefaultsAndOverrides()
    {
        GitSessionProperties properties = new GitSessionProperties();
        assertThat(properties.getSessionProperties())
                .extracting(PropertyMetadata::getName)
                .containsExactlyInAnyOrder(
                        GitSessionProperties.BRANCH,
                        GitSessionProperties.COMMIT_MESSAGE,
                        GitSessionProperties.AUTHOR_NAME,
                        GitSessionProperties.AUTHOR_EMAIL,
                        GitSessionProperties.PUSH,
                        GitSessionProperties.ALLOW_EMPTY_COMMIT,
                        GitSessionProperties.CREATE_BRANCH_IF_MISSING,
                        GitSessionProperties.ALLOW_FORCE_UPDATE);

        ConnectorSession defaultSession = TestingConnectorSession.builder()
                .setPropertyMetadata(properties.getSessionProperties())
                .build();
        assertThat(GitSessionProperties.getBranch(defaultSession)).isEmpty();
        assertThat(GitSessionProperties.getCommitMessage(defaultSession)).isEmpty();
        assertThat(GitSessionProperties.getAuthorName(defaultSession)).isEmpty();
        assertThat(GitSessionProperties.getAuthorEmail(defaultSession)).isEmpty();
        assertThat(GitSessionProperties.getPush(defaultSession)).isEmpty();
        assertThat(GitSessionProperties.isAllowEmptyCommit(defaultSession)).isFalse();
        assertThat(GitSessionProperties.isCreateBranchIfMissing(defaultSession)).isFalse();
        assertThat(GitSessionProperties.isAllowForceUpdate(defaultSession)).isFalse();

        ConnectorSession customSession = TestingConnectorSession.builder()
                .setPropertyMetadata(properties.getSessionProperties())
                .setPropertyValues(Map.of(
                        GitSessionProperties.BRANCH, "feature/test",
                        GitSessionProperties.COMMIT_MESSAGE, "Add feature",
                        GitSessionProperties.AUTHOR_NAME, "Jane Doe",
                        GitSessionProperties.AUTHOR_EMAIL, "jane@example.com",
                        GitSessionProperties.PUSH, false,
                        GitSessionProperties.ALLOW_EMPTY_COMMIT, true,
                        GitSessionProperties.CREATE_BRANCH_IF_MISSING, true,
                        GitSessionProperties.ALLOW_FORCE_UPDATE, true))
                .build();
        assertThat(GitSessionProperties.getBranch(customSession)).contains("feature/test");
        assertThat(GitSessionProperties.getCommitMessage(customSession)).contains("Add feature");
        assertThat(GitSessionProperties.getAuthorName(customSession)).contains("Jane Doe");
        assertThat(GitSessionProperties.getAuthorEmail(customSession)).contains("jane@example.com");
        assertThat(GitSessionProperties.getPush(customSession)).contains(false);
        assertThat(GitSessionProperties.isAllowEmptyCommit(customSession)).isTrue();
        assertThat(GitSessionProperties.isCreateBranchIfMissing(customSession)).isTrue();
        assertThat(GitSessionProperties.isAllowForceUpdate(customSession)).isTrue();
    }

    @Test
    public void testInvalidSessionPropertyValuesRejected()
    {
        GitSessionProperties properties = new GitSessionProperties();
        PropertyMetadata<?> branch = findProperty(properties, GitSessionProperties.BRANCH);
        PropertyMetadata<?> commitMessage = findProperty(properties, GitSessionProperties.COMMIT_MESSAGE);
        PropertyMetadata<?> authorName = findProperty(properties, GitSessionProperties.AUTHOR_NAME);
        PropertyMetadata<?> authorEmail = findProperty(properties, GitSessionProperties.AUTHOR_EMAIL);
        PropertyMetadata<?> push = findProperty(properties, GitSessionProperties.PUSH);

        assertThat(branch.decode(null)).isNull();
        assertThat(push.decode(null)).isNull();

        assertThatThrownBy(() -> branch.decode("bad..branch"))
                .isInstanceOf(TrinoException.class)
                .extracting(t -> ((TrinoException) t).getErrorCode())
                .isEqualTo(INVALID_SESSION_PROPERTY.toErrorCode());
        assertThatThrownBy(() -> branch.decode("refs/tags/v1"))
                .isInstanceOf(TrinoException.class)
                .extracting(t -> ((TrinoException) t).getErrorCode())
                .isEqualTo(INVALID_SESSION_PROPERTY.toErrorCode());
        assertThatThrownBy(() -> commitMessage.decode("bad\0msg"))
                .isInstanceOf(TrinoException.class)
                .extracting(t -> ((TrinoException) t).getErrorCode())
                .isEqualTo(INVALID_SESSION_PROPERTY.toErrorCode());
        assertThatThrownBy(() -> authorName.decode("Evil <evil@x>"))
                .isInstanceOf(TrinoException.class)
                .extracting(t -> ((TrinoException) t).getErrorCode())
                .isEqualTo(INVALID_SESSION_PROPERTY.toErrorCode());
        assertThatThrownBy(() -> authorEmail.decode("alice\n@example.com"))
                .isInstanceOf(TrinoException.class)
                .extracting(t -> ((TrinoException) t).getErrorCode())
                .isEqualTo(INVALID_SESSION_PROPERTY.toErrorCode());
    }

    private static PropertyMetadata<?> findProperty(GitSessionProperties properties, String name)
    {
        return properties.getSessionProperties().stream()
                .filter(property -> property.getName().equals(name))
                .findFirst()
                .orElseThrow();
    }
}
