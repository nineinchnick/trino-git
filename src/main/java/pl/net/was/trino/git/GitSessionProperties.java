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

import com.google.inject.Inject;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.session.PropertyMetadata;

import java.util.List;
import java.util.Optional;
import java.util.function.Consumer;

import static io.trino.spi.StandardErrorCode.INVALID_SESSION_PROPERTY;
import static io.trino.spi.session.PropertyMetadata.booleanProperty;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.VarcharType.VARCHAR;

public final class GitSessionProperties
{
    public static final String BRANCH = "branch";
    public static final String COMMIT_MESSAGE = "commit_message";
    public static final String AUTHOR_NAME = "author_name";
    public static final String AUTHOR_EMAIL = "author_email";
    public static final String PUSH = "push";
    public static final String ALLOW_EMPTY_COMMIT = "allow_empty_commit";
    public static final String CREATE_BRANCH_IF_MISSING = "create_branch_if_missing";
    public static final String ALLOW_FORCE_UPDATE = "allow_force_update";

    private final List<PropertyMetadata<?>> sessionProperties;

    @Inject
    public GitSessionProperties()
    {
        this.sessionProperties = List.of(
                nullableStringProperty(
                        BRANCH,
                        "Target branch for write operations (defaults to repository HEAD branch)",
                        GitSessionProperties::validateBranch),
                nullableStringProperty(
                        COMMIT_MESSAGE,
                        "Commit message for write operations",
                        GitSessionProperties::validateCommitMessage),
                nullableStringProperty(
                        AUTHOR_NAME,
                        "Commit author name (defaults to the Trino session user)",
                        value -> validateIdentityProperty(AUTHOR_NAME, value)),
                nullableStringProperty(
                        AUTHOR_EMAIL,
                        "Commit author email (defaults to git.author-email-template)",
                        value -> validateIdentityProperty(AUTHOR_EMAIL, value)),
                new PropertyMetadata<>(
                        PUSH,
                        "Push write operations to the remote repository (defaults to true for remote repositories, false for local_direct)",
                        BOOLEAN,
                        Boolean.class,
                        null,
                        false,
                        value -> (Boolean) value,
                        value -> value),
                booleanProperty(
                        ALLOW_EMPTY_COMMIT,
                        "Allow creating commits with no tree changes",
                        false,
                        false),
                booleanProperty(
                        CREATE_BRANCH_IF_MISSING,
                        "Create the target branch if it does not exist",
                        false,
                        false),
                booleanProperty(
                        ALLOW_FORCE_UPDATE,
                        "Allow non-fast-forward ref updates and force-with-lease pushes when git.allow-force-push is enabled",
                        false,
                        false));
    }

    public List<PropertyMetadata<?>> getSessionProperties()
    {
        return sessionProperties;
    }

    public static Optional<String> getBranch(ConnectorSession session)
    {
        return Optional.ofNullable(session.getProperty(BRANCH, String.class));
    }

    public static Optional<String> getCommitMessage(ConnectorSession session)
    {
        return Optional.ofNullable(session.getProperty(COMMIT_MESSAGE, String.class));
    }

    public static Optional<String> getAuthorName(ConnectorSession session)
    {
        return Optional.ofNullable(session.getProperty(AUTHOR_NAME, String.class));
    }

    public static Optional<String> getAuthorEmail(ConnectorSession session)
    {
        return Optional.ofNullable(session.getProperty(AUTHOR_EMAIL, String.class));
    }

    public static Optional<Boolean> getPush(ConnectorSession session)
    {
        return Optional.ofNullable(session.getProperty(PUSH, Boolean.class));
    }

    public static boolean isAllowEmptyCommit(ConnectorSession session)
    {
        return Boolean.TRUE.equals(session.getProperty(ALLOW_EMPTY_COMMIT, Boolean.class));
    }

    public static boolean isCreateBranchIfMissing(ConnectorSession session)
    {
        return Boolean.TRUE.equals(session.getProperty(CREATE_BRANCH_IF_MISSING, Boolean.class));
    }

    public static boolean isAllowForceUpdate(ConnectorSession session)
    {
        return Boolean.TRUE.equals(session.getProperty(ALLOW_FORCE_UPDATE, Boolean.class));
    }

    private static PropertyMetadata<String> nullableStringProperty(
            String name,
            String description,
            Consumer<String> validation)
    {
        return new PropertyMetadata<>(
                name,
                description,
                VARCHAR,
                String.class,
                null,
                false,
                value -> {
                    String text = (String) value;
                    if (text != null) {
                        validation.accept(text);
                    }
                    return text;
                },
                value -> value);
    }

    private static void validateBranch(String branch)
    {
        try {
            GitWriteGuard.resolveBranchRef(branch);
        }
        catch (TrinoException e) {
            throw new TrinoException(INVALID_SESSION_PROPERTY, "Invalid %s session property: %s".formatted(BRANCH, e.getMessage()), e);
        }
    }

    private static void validateCommitMessage(String message)
    {
        if (message.indexOf('\0') >= 0) {
            throw new TrinoException(INVALID_SESSION_PROPERTY, "Invalid %s session property: message must not contain NUL bytes".formatted(COMMIT_MESSAGE));
        }
    }

    private static void validateIdentityProperty(String name, String value)
    {
        if (!GitWriteGuard.isValidIdentityValue(value)) {
            throw new TrinoException(
                    INVALID_SESSION_PROPERTY,
                    "Invalid %s session property: must be non-blank and must not contain angle brackets or control characters".formatted(name));
        }
    }
}
