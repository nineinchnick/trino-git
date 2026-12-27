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

import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.SqlMap;
import io.trino.spi.connector.ConnectorPageSource;
import io.trino.spi.connector.DynamicFilter;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.BigintType;
import io.trino.spi.type.BooleanType;
import io.trino.spi.type.IntegerType;
import io.trino.spi.type.MapType;
import io.trino.spi.type.TimestampWithTimeZoneType;
import io.trino.spi.type.Type;
import io.trino.spi.type.VarbinaryType;
import io.trino.spi.type.VarcharType;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.IntStream;

import static io.trino.spi.type.VarcharType.VARCHAR;

final class TestingPageSources
{
    private TestingPageSources() {}

    static List<List<Object>> readRows(ConnectorPageSource pageSource, List<GitColumnHandle> columns)
            throws IOException
    {
        List<List<Object>> rows = new ArrayList<>();
        try (pageSource) {
            while (!pageSource.isFinished()) {
                SourcePage sourcePage = pageSource.getNextSourcePage();
                if (sourcePage == null) {
                    continue;
                }
                Page page = sourcePage.getPage();
                for (int position = 0; position < page.getPositionCount(); position++) {
                    List<Object> row = new ArrayList<>(columns.size());
                    for (int channel = 0; channel < columns.size(); channel++) {
                        Block block = page.getBlock(channel);
                        if (block.isNull(position)) {
                            row.add(null);
                            continue;
                        }
                        row.add(readValue(columns.get(channel).columnType(), block, position));
                    }
                    rows.add(row);
                }
            }
        }
        return rows;
    }

    static DynamicFilter emptyDynamicFilter()
    {
        return DynamicFilter.EMPTY;
    }

    private static Object readValue(Type type, Block block, int position)
    {
        if (type instanceof VarcharType || type instanceof VarbinaryType) {
            return type.getSlice(block, position).toStringUtf8();
        }
        if (type instanceof IntegerType || type instanceof BigintType || type instanceof TimestampWithTimeZoneType) {
            return type.getLong(block, position);
        }
        if (type instanceof BooleanType) {
            return type.getBoolean(block, position);
        }
        if (type instanceof ArrayType) {
            Block array = (Block) type.getObject(block, position);
            return IntStream.range(0, array.getPositionCount())
                    .mapToObj(index -> VARCHAR.getSlice(array, index).toStringUtf8())
                    .toList();
        }
        if (type instanceof MapType) {
            SqlMap sqlMap = (SqlMap) type.getObject(block, position);
            Map<String, String> map = new HashMap<>();
            for (int index = 0; index < sqlMap.getSize(); index++) {
                map.put(VARCHAR.getSlice(sqlMap.getRawKeyBlock(), sqlMap.getRawOffset() + index).toStringUtf8(),
                        VARCHAR.getSlice(sqlMap.getRawValueBlock(), sqlMap.getRawOffset() + index).toStringUtf8());
            }
            return map;
        }
        throw new UnsupportedOperationException("Unsupported type in test helper: " + type);
    }
}
