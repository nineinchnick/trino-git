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

import static com.google.common.base.Preconditions.checkArgument;
import static java.util.Locale.ENGLISH;
import static java.util.Objects.requireNonNull;

public enum RepositoryMode
{
    REMOTE_CLONE("remote_clone"),
    LOCAL_DIRECT("local_direct"),
    PARTIAL_CLONE("partial_clone");

    private final String configValue;

    RepositoryMode(String configValue)
    {
        this.configValue = configValue;
    }

    public String configValue()
    {
        return configValue;
    }

    public static RepositoryMode fromConfigValue(String value)
    {
        requireNonNull(value, "value is null");
        String normalized = value.strip().toLowerCase(ENGLISH).replace('-', '_');
        for (RepositoryMode mode : values()) {
            if (mode.configValue.equals(normalized)) {
                return mode;
            }
        }
        checkArgument(false, "Invalid repository mode: %s (expected remote_clone, local_direct, or partial_clone)", value);
        throw new AssertionError();
    }
}
