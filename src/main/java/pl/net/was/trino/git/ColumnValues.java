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
import io.trino.spi.block.ArrayBlockBuilder;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.MapBlockBuilder;
import io.trino.spi.block.RowBlockBuilder;
import org.eclipse.jgit.lib.PersonIdent;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalDouble;
import java.util.OptionalLong;

import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DateTimeEncoding.packDateTimeWithZone;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_SECONDS;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.spi.type.VarcharType.VARCHAR;

/**
 * Writes values read from repositories directly into Trino block builders.
 */
final class ColumnValues
{
    private static final int MAX_OFFSET_MINUTES = 14 * 60;

    private ColumnValues() {}

    static void writeSlice(BlockBuilder out, Slice value)
    {
        if (value == null) {
            out.appendNull();
            return;
        }
        VARCHAR.writeSlice(out, value);
    }

    static void writeString(BlockBuilder out, String value)
    {
        if (value == null) {
            out.appendNull();
            return;
        }
        VARCHAR.writeString(out, value);
    }

    static void writeOptionalString(BlockBuilder out, Optional<String> value)
    {
        if (value.isEmpty()) {
            out.appendNull();
            return;
        }
        VARCHAR.writeString(out, value.orElseThrow());
    }

    static void writeBytes(BlockBuilder out, Optional<byte[]> value)
    {
        if (value.isEmpty()) {
            out.appendNull();
            return;
        }
        VARBINARY.writeSlice(out, Slices.wrappedBuffer(value.orElseThrow()));
    }

    static void writeBoolean(BlockBuilder out, boolean value)
    {
        BOOLEAN.writeBoolean(out, value);
    }

    static void writeOptionalBoolean(BlockBuilder out, Optional<Boolean> value)
    {
        if (value.isEmpty()) {
            out.appendNull();
            return;
        }
        BOOLEAN.writeBoolean(out, value.orElseThrow());
    }

    static void writeInt(BlockBuilder out, int value)
    {
        INTEGER.writeLong(out, value);
    }

    static void writeBigint(BlockBuilder out, long value)
    {
        BIGINT.writeLong(out, value);
    }

    static void writeOptionalBigint(BlockBuilder out, OptionalLong value)
    {
        if (value.isEmpty()) {
            out.appendNull();
            return;
        }
        BIGINT.writeLong(out, value.orElseThrow());
    }

    static void writeOptionalDouble(BlockBuilder out, OptionalDouble value)
    {
        if (value.isEmpty()) {
            out.appendNull();
            return;
        }
        DOUBLE.writeDouble(out, value.orElseThrow());
    }

    static void writeOptionalInt(BlockBuilder out, Optional<Integer> value)
    {
        if (value.isEmpty()) {
            out.appendNull();
            return;
        }
        INTEGER.writeLong(out, value.orElseThrow());
    }

    static void writeTimestamp(BlockBuilder out, PersonIdent ident)
    {
        if (ident == null) {
            out.appendNull();
            return;
        }
        TIMESTAMP_TZ_SECONDS.writeLong(out, toTimestamp(ident));
    }

    static void writeOptionalTimestamp(BlockBuilder out, Optional<PersonIdent> ident)
    {
        if (ident.isEmpty()) {
            out.appendNull();
            return;
        }
        TIMESTAMP_TZ_SECONDS.writeLong(out, toTimestamp(ident.orElseThrow()));
    }

    static long toTimestamp(PersonIdent ident)
    {
        int offsetMinutes = ident.getZoneOffset().getTotalSeconds() / 60;
        // Trino supports timezone offsets in [-14:00, +14:00], while JGit accepts [-18:00, +18:00]
        if (offsetMinutes < -MAX_OFFSET_MINUTES || offsetMinutes > MAX_OFFSET_MINUTES) {
            offsetMinutes = 0;
        }
        return packDateTimeWithZone(ident.getWhenAsInstant().toEpochMilli(), offsetMinutes);
    }

    static void writeVarcharArray(BlockBuilder out, List<String> values)
    {
        ((ArrayBlockBuilder) out).buildEntry(elementBuilder -> {
            for (String value : values) {
                VARCHAR.writeString(elementBuilder, value);
            }
        });
    }

    static void writeVarcharMap(BlockBuilder out, Map<String, String> values)
    {
        ((MapBlockBuilder) out).buildEntry((keyBuilder, valueBuilder) -> values.forEach((key, value) -> {
            VARCHAR.writeString(keyBuilder, key);
            VARCHAR.writeString(valueBuilder, value);
        }));
    }

    static void writeKeyValueRows(BlockBuilder out, List<Map.Entry<String, String>> entries)
    {
        ((ArrayBlockBuilder) out).buildEntry(elementBuilder -> {
            RowBlockBuilder rowBuilder = (RowBlockBuilder) elementBuilder;
            for (Map.Entry<String, String> entry : entries) {
                rowBuilder.buildEntry(fieldBuilders -> {
                    writeString(fieldBuilders.get(0), entry.getKey());
                    writeString(fieldBuilders.get(1), entry.getValue());
                });
            }
        });
    }

    static void writeHunkRows(BlockBuilder out, List<DiffHunk> hunks)
    {
        ((ArrayBlockBuilder) out).buildEntry(elementBuilder -> {
            RowBlockBuilder rowBuilder = (RowBlockBuilder) elementBuilder;
            for (DiffHunk hunk : hunks) {
                rowBuilder.buildEntry(fieldBuilders -> {
                    INTEGER.writeLong(fieldBuilders.get(0), hunk.oldStart());
                    INTEGER.writeLong(fieldBuilders.get(1), hunk.oldLines());
                    INTEGER.writeLong(fieldBuilders.get(2), hunk.newStart());
                    INTEGER.writeLong(fieldBuilders.get(3), hunk.newLines());
                });
            }
        });
    }

    static void writeVarcharRow(BlockBuilder out, String... values)
    {
        ((RowBlockBuilder) out).buildEntry(fieldBuilders -> {
            for (int i = 0; i < values.length; i++) {
                writeString(fieldBuilders.get(i), values[i]);
            }
        });
    }

    record DiffHunk(int oldStart, int oldLines, int newStart, int newLines) {}
}
