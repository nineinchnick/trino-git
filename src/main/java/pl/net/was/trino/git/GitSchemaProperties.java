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
import io.trino.spi.session.PropertyMetadata;
import io.trino.spi.type.ArrayType;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;

import static io.trino.spi.StandardErrorCode.INVALID_ARGUMENTS;
import static io.trino.spi.session.PropertyMetadata.booleanProperty;
import static io.trino.spi.session.PropertyMetadata.integerProperty;
import static io.trino.spi.session.PropertyMetadata.stringProperty;
import static io.trino.spi.type.VarcharType.VARCHAR;

public final class GitSchemaProperties
{
    public static final String URL = "url";
    public static final String LOCAL_PATH = "local_path";
    public static final String WRITABLE = "writable";
    public static final String CLONE_MODE = "clone_mode";
    public static final String DEFAULT_BRANCH = "default_branch";
    public static final String CREDENTIAL_PROFILE = "credential_profile";
    public static final String PROTECTED_BRANCHES = "protected_branches";
    public static final String FETCH_REFSPECS = "fetch_refspecs";
    public static final String FETCH_INTERVAL = "fetch_interval";
    public static final String CLONE_DEPTH = "clone_depth";
    public static final String FILTER = "filter";

    private static final List<PropertyMetadata<?>> SCHEMA_PROPERTIES = List.of(
            stringProperty(
                    URL,
                    "Git repository URL without embedded credentials (omit both url and local_path to initialize a new managed bare repository)",
                    null,
                    false),
            stringProperty(
                    LOCAL_PATH,
                    "Absolute local filesystem path to an existing Git repository (requires 'file' in git.allowed-schemes)",
                    null,
                    false),
            booleanProperty(
                    WRITABLE,
                    "Whether write operations are enabled for this repository (defaults to true for managed repositories, else git.writable)",
                    null,
                    false),
            stringProperty(
                    CLONE_MODE,
                    "Storage mode: remote_clone, local_direct, or partial_clone",
                    null,
                    false),
            stringProperty(
                    DEFAULT_BRANCH,
                    "Initial default branch name when initializing a new managed bare repository (default: main)",
                    null,
                    false),
            stringProperty(
                    CREDENTIAL_PROFILE,
                    "Named credential profile from git.repositories-file, or 'none' for anonymous access",
                    null,
                    false),
            new PropertyMetadata<>(
                    PROTECTED_BRANCHES,
                    "Glob patterns of protected branches for this repository",
                    new ArrayType(VARCHAR),
                    List.class,
                    null,
                    false,
                    value -> decodeStringList(PROTECTED_BRANCHES, value),
                    value -> value),
            new PropertyMetadata<>(
                    FETCH_REFSPECS,
                    "Git fetch refspecs for this repository",
                    new ArrayType(VARCHAR),
                    List.class,
                    null,
                    false,
                    value -> decodeStringList(FETCH_REFSPECS, value),
                    value -> value),
            stringProperty(
                    FETCH_INTERVAL,
                    "Minimum interval between fetches from the remote repository (for example '1m' or '30s')",
                    null,
                    false),
            integerProperty(
                    CLONE_DEPTH,
                    "Shallow clone depth when clone_mode='partial_clone'",
                    null,
                    false),
            stringProperty(
                    FILTER,
                    "Partial clone filter spec when clone_mode='partial_clone' (for example 'blob:none' or 'blob:limit=1m')",
                    null,
                    false));

    private GitSchemaProperties() {}

    public static List<PropertyMetadata<?>> getSchemaProperties()
    {
        return SCHEMA_PROPERTIES;
    }

    static Optional<String> getOptionalString(Map<String, Object> properties, String key)
    {
        Object value = properties.get(key);
        if (value == null) {
            return Optional.empty();
        }
        return Optional.of((String) value);
    }

    static Optional<Boolean> getOptionalBoolean(Map<String, Object> properties, String key)
    {
        Object value = properties.get(key);
        if (value == null) {
            return Optional.empty();
        }
        return Optional.of((Boolean) value);
    }

    static OptionalInt getOptionalInt(Map<String, Object> properties, String key)
    {
        Object value = properties.get(key);
        if (value == null) {
            return OptionalInt.empty();
        }
        return OptionalInt.of((Integer) value);
    }

    @SuppressWarnings("unchecked")
    static Optional<List<String>> getOptionalStringList(Map<String, Object> properties, String key)
    {
        Object value = properties.get(key);
        if (value == null) {
            return Optional.empty();
        }
        return Optional.of((List<String>) value);
    }

    private static List<String> decodeStringList(String propertyName, Object raw)
    {
        if (raw == null) {
            return null;
        }
        List<?> elements = (List<?>) raw;
        List<String> decoded = new ArrayList<>(elements.size());
        for (Object element : elements) {
            if (!(element instanceof String text) || text.isBlank()) {
                throw new TrinoException(
                        INVALID_ARGUMENTS,
                        "Schema property '%s' must not contain null or blank entries".formatted(propertyName));
            }
            decoded.add(text.strip());
        }
        return List.copyOf(decoded);
    }
}
