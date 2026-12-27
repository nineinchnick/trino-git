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
import org.eclipse.jgit.lib.Ref;

import java.util.List;

import static java.util.Objects.requireNonNull;
import static pl.net.was.trino.git.TableColumn.column;

public class DiffTableFunctionReader
        implements GitTableReader<DiffsTable.DiffRow>
{
    static final List<TableColumn<DiffsTable.DiffRow>> COLUMNS = buildColumns();

    private final DiffsTable diffsTable;
    private final GitTableFunctionSpec spec;

    public DiffTableFunctionReader(GitTableFunctionSpec spec, long maxPatchBytes)
    {
        this.spec = requireNonNull(spec, "spec is null");
        this.diffsTable = new DiffsTable(maxPatchBytes);
    }

    @Override
    public List<TableColumn<DiffsTable.DiffRow>> getColumns()
    {
        return COLUMNS;
    }

    @Override
    public RowIterator<DiffsTable.DiffRow> read(Git repo, List<Ref> refs, ScanFilter filter)
    {
        return read(repo, refs, filter, List.of());
    }

    @Override
    public RowIterator<DiffsTable.DiffRow> read(Git repo, List<Ref> refs, ScanFilter filter, List<GitColumnHandle> projectedColumns)
    {
        List<String> commitIds = filter.ids().orElse(List.of());
        if (commitIds.size() < 2) {
            return RowIterator.empty();
        }
        String newCommitId = commitIds.get(0);
        String oldCommitId = commitIds.get(1);
        return diffsTable.readCommitPair(
                repo.getRepository(),
                oldCommitId,
                newCommitId,
                filter,
                projectedColumns,
                spec.detectRenames(),
                spec.includePatch());
    }

    private static List<TableColumn<DiffsTable.DiffRow>> buildColumns()
    {
        ImmutableList.Builder<TableColumn<DiffsTable.DiffRow>> builder = ImmutableList.builder();
        for (TableColumn<DiffsTable.DiffRow> tableColumn : DiffsTable.COLUMNS) {
            if ("old_commit_id".equals(tableColumn.column().name())) {
                builder.add(column(
                        "old_commit_id",
                        tableColumn.column().type(),
                        "Id of the compared base commit or merge base",
                        tableColumn.writer()));
            }
            else {
                builder.add(tableColumn);
            }
        }
        return builder.build();
    }
}
