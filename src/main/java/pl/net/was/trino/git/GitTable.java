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
import io.trino.spi.connector.ColumnMetadata;

import java.util.List;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Strings.isNullOrEmpty;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static java.util.Objects.requireNonNull;

public record GitTable(String name, List<GitColumn> columns, List<ColumnMetadata> columnsMetadata)
{
    public GitTable
    {
        checkArgument(!isNullOrEmpty(name), "name is null or is empty");
        columns = ImmutableList.copyOf(requireNonNull(columns, "columns is null"));
        columnsMetadata = ImmutableList.copyOf(requireNonNull(columnsMetadata, "columnsMetadata is null"));
        checkArgument(columnsMetadata.equals(metadataFor(columns)), "columnsMetadata must match columns");
    }

    public GitTable(String name, List<GitColumn> columns)
    {
        this(name, columns, metadataFor(requireNonNull(columns, "columns is null")));
    }

    private static List<ColumnMetadata> metadataFor(List<GitColumn> columns)
    {
        return columns.stream()
                .map(GitColumn::getColumnMetadata)
                .collect(toImmutableList());
    }
}
