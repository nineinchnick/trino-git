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
import io.trino.spi.TrinoException;
import io.trino.spi.block.Block;
import io.trino.spi.block.RowBlockBuilder;
import io.trino.spi.function.Description;
import io.trino.spi.function.ScalarFunction;
import io.trino.spi.function.SqlType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.StandardTypes;
import org.eclipse.jgit.revwalk.FooterLine;
import org.eclipse.jgit.util.RawParseUtils;
import org.eclipse.jgit.util.StringUtils;

import java.util.List;
import java.util.Locale;

import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.spi.StandardErrorCode.INVALID_FUNCTION_ARGUMENT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static java.nio.charset.StandardCharsets.UTF_8;
import static pl.net.was.trino.git.ColumnValues.writeString;

public final class GitScalarFunctions
{
    private static final int DEFAULT_SHORT_ID_LENGTH = 7;
    private static final int MIN_SHORT_ID_LENGTH = 4;
    private static final int FULL_OBJECT_ID_LENGTH = 40;
    // RawParseUtils.commitMessage skips the 46-byte "tree <40 hex>\n" prefix before scanning for headers and "\n\n"
    private static final byte[] UTF8_HEADER_PREFIX = "tree 0000000000000000000000000000000000000000\nencoding UTF-8\n\n".getBytes(UTF_8);
    private static final RowType TRAILER_ROW_TYPE = RowType.from(List.of(
            RowType.field("key", VARCHAR),
            RowType.field("value", VARCHAR)));

    private GitScalarFunctions() {}

    @ScalarFunction("git_subject")
    @Description("Extracts the Git subject line (first paragraph joined with spaces) from a commit message")
    @SqlType(StandardTypes.VARCHAR)
    public static Slice gitSubject(@SqlType(StandardTypes.VARCHAR) Slice message)
    {
        byte[] bytes = message.getBytes();
        if (bytes.length == 0) {
            return utf8Slice("");
        }
        int end = RawParseUtils.endOfParagraph(bytes, 0);
        String subject = new String(bytes, 0, end, UTF_8);
        if (containsLineFeed(bytes, end)) {
            subject = StringUtils.replaceLineBreaksWithSpace(subject);
        }
        return utf8Slice(subject);
    }

    @ScalarFunction("git_parse_trailers")
    @Description("Parses structured key-value Git trailers from the footer of a commit message")
    @SqlType("array(row(key varchar, value varchar))")
    public static Block gitParseTrailers(@SqlType(StandardTypes.VARCHAR) Slice message)
    {
        byte[] messageBytes = message.getBytes();
        // prefix a minimal commit header so FooterLine.fromMessage always uses UTF-8 and never misclassifies message lines as headers
        byte[] syntheticCommit = new byte[UTF8_HEADER_PREFIX.length + messageBytes.length];
        System.arraycopy(UTF8_HEADER_PREFIX, 0, syntheticCommit, 0, UTF8_HEADER_PREFIX.length);
        System.arraycopy(messageBytes, 0, syntheticCommit, UTF8_HEADER_PREFIX.length, messageBytes.length);

        List<FooterLine> footers = FooterLine.fromMessage(syntheticCommit);
        RowBlockBuilder rowBlockBuilder = TRAILER_ROW_TYPE.createBlockBuilder(null, footers.size());
        for (FooterLine footer : footers) {
            rowBlockBuilder.buildEntry(fieldBuilders -> {
                writeString(fieldBuilders.get(0), footer.getKey());
                writeString(fieldBuilders.get(1), footer.getValue());
            });
        }
        return rowBlockBuilder.build();
    }

    @ScalarFunction("git_short_id")
    @Description("Abbreviates a 40-character Git object ID to 7 lowercase hex characters")
    @SqlType(StandardTypes.VARCHAR)
    public static Slice gitShortId(@SqlType(StandardTypes.VARCHAR) Slice objectId)
    {
        return gitShortId(objectId, DEFAULT_SHORT_ID_LENGTH);
    }

    @ScalarFunction("git_short_id")
    @Description("Abbreviates a 40-character Git object ID to the specified length (4 to 40)")
    @SqlType(StandardTypes.VARCHAR)
    public static Slice gitShortId(
            @SqlType(StandardTypes.VARCHAR) Slice objectId,
            @SqlType(StandardTypes.BIGINT) long length)
    {
        if (length < MIN_SHORT_ID_LENGTH || length > FULL_OBJECT_ID_LENGTH) {
            throw new TrinoException(
                    INVALID_FUNCTION_ARGUMENT,
                    "Abbreviated object ID length must be between %d and %d, got: %d".formatted(MIN_SHORT_ID_LENGTH, FULL_OBJECT_ID_LENGTH, length));
        }
        String value = objectId.toStringUtf8();
        if (!GitRevisionResolver.isValidObjectId(value)) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "Invalid Git object ID: " + value);
        }
        return utf8Slice(value.substring(0, (int) length).toLowerCase(Locale.ENGLISH));
    }

    @ScalarFunction("git_valid_object_id")
    @Description("Returns true if the string is a valid 40-character hexadecimal Git object ID")
    @SqlType(StandardTypes.BOOLEAN)
    public static boolean gitValidObjectId(@SqlType(StandardTypes.VARCHAR) Slice value)
    {
        return GitRevisionResolver.isValidObjectId(value.toStringUtf8());
    }

    private static boolean containsLineFeed(byte[] bytes, int end)
    {
        for (int i = 0; i < end; i++) {
            if (bytes[i] == '\n') {
                return true;
            }
        }
        return false;
    }
}
