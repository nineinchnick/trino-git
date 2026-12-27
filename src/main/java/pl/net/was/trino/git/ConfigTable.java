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

import org.eclipse.jgit.api.Git;
import org.eclipse.jgit.lib.Config;
import org.eclipse.jgit.lib.Ref;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static io.trino.spi.type.VarcharType.VARCHAR;
import static java.util.Locale.ENGLISH;
import static pl.net.was.trino.git.ColumnValues.writeOptionalString;
import static pl.net.was.trino.git.ColumnValues.writeString;
import static pl.net.was.trino.git.TableColumn.column;

public class ConfigTable
        implements GitTableReader<ConfigTable.ConfigRow>
{
    private static final String REDACTED = "***";
    private static final Pattern URL_PATTERN = Pattern.compile("[a-zA-Z][a-zA-Z0-9+.-]*://\\S+");
    private static final Set<String> SENSITIVE_NAME_SUBSTRINGS = Set.of(
            "password",
            "passwd",
            "secret",
            "token",
            "passphrase",
            "apikey",
            "api_key",
            "smtppass",
            "auth");

    private static final List<TableColumn<ConfigRow>> COLUMNS = List.of(
            column("section", VARCHAR, "Git config section name", (row, out) -> writeString(out, row.section())),
            column("subsection", VARCHAR, "Git config subsection name, NULL for top-level keys", (row, out) -> writeOptionalString(out, row.subsection())),
            column("name", VARCHAR, "Git config key name", (row, out) -> writeString(out, row.name())),
            column("value", VARCHAR, "Git config value with credentials, tokens, and sensitive headers redacted", (row, out) -> writeString(out, row.value())));

    record ConfigRow(String section, Optional<String> subsection, String name, String value) {}

    @Override
    public List<TableColumn<ConfigRow>> getColumns()
    {
        return COLUMNS;
    }

    @Override
    public RowIterator<ConfigRow> read(Git repo, List<Ref> refs, ScanFilter filter)
    {
        Config config = repo.getRepository().getConfig();
        List<ConfigRow> rows = new ArrayList<>();
        for (String section : sorted(config.getSections())) {
            for (String name : sorted(config.getNames(section))) {
                for (String value : config.getStringList(section, null, name)) {
                    rows.add(new ConfigRow(section, Optional.empty(), name, redactValue(section, name, value)));
                }
            }
            for (String subsection : sorted(config.getSubsections(section))) {
                String safeSubsection = sanitizeUrlText(subsection);
                for (String name : sorted(config.getNames(section, subsection))) {
                    for (String value : config.getStringList(section, subsection, name)) {
                        rows.add(new ConfigRow(section, Optional.of(safeSubsection), name, redactValue(section, name, value)));
                    }
                }
            }
        }
        return RowIterator.of(rows.iterator(), row -> row, () -> {});
    }

    static String redactValue(String section, String name, String value)
    {
        if (value == null) {
            return null;
        }
        String lowerSection = section.toLowerCase(ENGLISH);
        String lowerName = name.toLowerCase(ENGLISH);
        if ("credential".equals(lowerSection)) {
            return REDACTED;
        }
        if ("http".equals(lowerSection) && ("extraheader".equals(lowerName) || "cookiefile".equals(lowerName))) {
            return REDACTED;
        }
        for (String sensitive : SENSITIVE_NAME_SUBSTRINGS) {
            if (lowerName.contains(sensitive)) {
                return REDACTED;
            }
        }
        if (("http".equals(lowerSection) || "remote".equals(lowerSection)) && "proxy".equals(lowerName)) {
            return sanitizeProxyValue(value);
        }
        return sanitizeUrlText(value);
    }

    static String sanitizeUrlText(String text)
    {
        if (text == null) {
            return null;
        }
        Matcher matcher = URL_PATTERN.matcher(text);
        if (!matcher.find()) {
            return text;
        }
        StringBuilder sanitized = new StringBuilder();
        matcher.reset();
        while (matcher.find()) {
            matcher.appendReplacement(sanitized, Matcher.quoteReplacement(GitConfig.redactEntry(matcher.group())));
        }
        matcher.appendTail(sanitized);
        return sanitized.toString();
    }

    private static String sanitizeProxyValue(String value)
    {
        if (value.contains("://")) {
            return sanitizeUrlText(value);
        }
        int atIndex = value.indexOf('@');
        if (atIndex >= 0) {
            return REDACTED + "@" + value.substring(atIndex + 1);
        }
        return value;
    }

    private static List<String> sorted(Set<String> values)
    {
        List<String> list = new ArrayList<>(values);
        list.sort(String::compareTo);
        return list;
    }
}
