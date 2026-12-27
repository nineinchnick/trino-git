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

import com.google.common.collect.AbstractIterator;
import io.trino.spi.TrinoException;
import org.eclipse.jgit.api.Git;
import org.eclipse.jgit.lib.FileMode;
import org.eclipse.jgit.lib.ObjectId;
import org.eclipse.jgit.lib.ObjectLoader;
import org.eclipse.jgit.lib.ObjectReader;
import org.eclipse.jgit.lib.Ref;
import org.eclipse.jgit.lib.Repository;
import org.eclipse.jgit.revwalk.RevCommit;
import org.eclipse.jgit.revwalk.RevTree;
import org.eclipse.jgit.revwalk.RevWalk;
import org.eclipse.jgit.treewalk.TreeWalk;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.regex.PatternSyntaxException;

import static io.airlift.slice.SizeOf.instanceSize;
import static io.trino.spi.StandardErrorCode.INVALID_FUNCTION_ARGUMENT;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static java.nio.charset.StandardCharsets.UTF_8;
import static pl.net.was.trino.git.ColumnValues.writeInt;
import static pl.net.was.trino.git.ColumnValues.writeString;
import static pl.net.was.trino.git.GitErrorCode.GIT_READ_ERROR;
import static pl.net.was.trino.git.TableColumn.column;

public class GrepTableFunctionReader
        implements GitTableReader<GrepTableFunctionReader.GrepRow>
{
    static final int MAX_PATTERN_LENGTH = 4_096;
    static final int DEFAULT_MAX_MATCHES_PER_FILE = 100;
    static final int MAX_MATCHES_PER_FILE_LIMIT = 100_000;
    private static final int MAX_REGEX_CHAR_PROBES_PER_LINE = 1_000_000;

    static final List<TableColumn<GrepRow>> COLUMNS = List.of(
            column("path", VARCHAR, "Repository path of the matched file", (row, out) -> writeString(out, row.path())),
            column("object_id", VARCHAR, "Blob id of the matched file", (row, out) -> writeString(out, row.objectId())),
            column("line_number", INTEGER, "1-based line number of the match", (row, out) -> writeInt(out, row.lineNumber())),
            column("line_content", VARCHAR, "Full text of the matching line", (row, out) -> writeString(out, row.lineContent())),
            column("matched_text", VARCHAR, "Substring matched by the regular expression", (row, out) -> writeString(out, row.matchedText())));

    private final GitTableFunctionSpec spec;
    private final long maxBlobBytes;

    public GrepTableFunctionReader(GitTableFunctionSpec spec, long maxBlobBytes)
    {
        this.spec = spec;
        this.maxBlobBytes = maxBlobBytes;
    }

    record GrepRow(String path, String objectId, int lineNumber, String lineContent, String matchedText) {}

    @Override
    public List<TableColumn<GrepRow>> getColumns()
    {
        return COLUMNS;
    }

    @Override
    public RowIterator<GrepRow> read(Git repo, List<Ref> refs, ScanFilter filter)
    {
        List<String> commitIds = filter.ids().orElse(List.of());
        List<String> paths = filter.paths().orElse(List.of());
        if (commitIds.isEmpty() || paths.isEmpty()) {
            return RowIterator.empty();
        }
        Pattern compiledPattern = compilePattern(spec.pattern().orElseThrow(), spec.ignoreCase());
        int maxMatchesPerFile = spec.maxMatchesPerFile().orElse(DEFAULT_MAX_MATCHES_PER_FILE);
        Optional<List<String>> objectIds = filter.objectIds().filter(ids -> ids.size() == paths.size());
        return new GrepIterator(
                repo.getRepository(),
                ObjectId.fromString(commitIds.get(0)),
                paths,
                objectIds,
                compiledPattern,
                maxMatchesPerFile,
                maxBlobBytes,
                filter.limit());
    }

    static Pattern compilePattern(String regex, boolean ignoreCase)
    {
        if (regex == null || regex.isEmpty()) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "Grep pattern must not be empty");
        }
        if (regex.length() > MAX_PATTERN_LENGTH) {
            throw new TrinoException(
                    INVALID_FUNCTION_ARGUMENT,
                    "Grep pattern exceeds maximum length of %d characters".formatted(MAX_PATTERN_LENGTH));
        }
        try {
            int flags = ignoreCase ? (Pattern.CASE_INSENSITIVE | Pattern.UNICODE_CASE) : 0;
            return Pattern.compile(regex, flags);
        }
        catch (PatternSyntaxException e) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "Invalid regular expression: " + e.getDescription(), e);
        }
    }

    private static final class GrepIterator
            extends AbstractIterator<GrepRow>
            implements RowIterator<GrepRow>
    {
        private static final int INSTANCE_SIZE = instanceSize(GrepIterator.class);
        private static final long ACTIVE_READER_BUFFER_BYTES = 24L * 1024;

        private final Repository repository;
        private final RevTree rootTree;
        private final ObjectReader streamingReader;
        private final List<String> paths;
        private final Optional<List<String>> objectIds;
        private final Pattern pattern;
        private final int maxMatchesPerFile;
        private final long maxBlobBytes;
        private final OptionalLong limit;
        private int fileIndex;
        private BufferedReader currentReader;
        private String currentPath;
        private String currentBlobId;
        private int currentLineNumber;
        private int matchesInCurrentFile;
        private long emitted;

        private GrepIterator(
                Repository repository,
                ObjectId commitId,
                List<String> paths,
                Optional<List<String>> objectIds,
                Pattern pattern,
                int maxMatchesPerFile,
                long maxBlobBytes,
                OptionalLong limit)
        {
            this.repository = repository;
            this.paths = paths;
            this.objectIds = objectIds;
            this.pattern = pattern;
            this.maxMatchesPerFile = maxMatchesPerFile;
            this.maxBlobBytes = maxBlobBytes;
            this.limit = limit;

            if (objectIds.isPresent()) {
                this.rootTree = null;
            }
            else {
                try (RevWalk walk = new RevWalk(repository)) {
                    walk.setRetainBody(false);
                    RevCommit commit = walk.parseCommit(commitId);
                    this.rootTree = commit.getTree();
                }
                catch (IOException e) {
                    throw new TrinoException(GIT_READ_ERROR, "Failed to open commit tree " + commitId.getName(), e);
                }
            }
            this.streamingReader = BlobInspector.newStreamingReader(repository);
        }

        @Override
        protected GrepRow computeNext()
        {
            if (limit.isPresent() && emitted >= limit.orElseThrow()) {
                closeCurrentReader();
                return endOfData();
            }
            while (true) {
                if (currentReader == null && !openNextFile()) {
                    return endOfData();
                }
                if (matchesInCurrentFile >= maxMatchesPerFile) {
                    closeCurrentReader();
                    continue;
                }
                try {
                    String line = currentReader.readLine();
                    if (line == null) {
                        closeCurrentReader();
                        continue;
                    }
                    currentLineNumber++;
                    StepLimitedCharSequence bounded = new StepLimitedCharSequence(line, MAX_REGEX_CHAR_PROBES_PER_LINE);
                    Matcher matcher = pattern.matcher(bounded);
                    if (matcher.find()) {
                        String matchedText = line.substring(matcher.start(), matcher.end());
                        matchesInCurrentFile++;
                        emitted++;
                        return new GrepRow(currentPath, currentBlobId, currentLineNumber, line, matchedText);
                    }
                }
                catch (IOException e) {
                    String failedPath = currentPath;
                    closeCurrentReader();
                    throw new TrinoException(GIT_READ_ERROR, "Failed to grep file '%s'".formatted(failedPath), e);
                }
            }
        }

        private boolean openNextFile()
        {
            while (fileIndex < paths.size()) {
                int index = fileIndex++;
                String path = paths.get(index);
                try {
                    ObjectId blobId = resolveBlobId(index, path);
                    if (blobId == null) {
                        continue;
                    }
                    long size = BlobInspector.getKnownBlobSize(streamingReader, blobId);
                    if (size == 0 || size > maxBlobBytes) {
                        continue;
                    }
                    if (BlobInspector.isBinary(streamingReader, blobId)) {
                        continue;
                    }
                    ObjectLoader loader = BlobInspector.openBlob(streamingReader, blobId);
                    currentReader = new BufferedReader(new InputStreamReader(loader.openStream(), UTF_8));
                    currentPath = path;
                    currentBlobId = blobId.getName();
                    currentLineNumber = 0;
                    matchesInCurrentFile = 0;
                    return true;
                }
                catch (IOException e) {
                    throw new TrinoException(GIT_READ_ERROR, "Failed to grep file '%s'".formatted(path), e);
                }
            }
            return false;
        }

        private ObjectId resolveBlobId(int index, String path)
                throws IOException
        {
            if (objectIds.isPresent()) {
                return ObjectId.fromString(objectIds.orElseThrow().get(index));
            }
            try (TreeWalk treeWalk = TreeWalk.forPath(repository, path, rootTree)) {
                if (treeWalk == null) {
                    return null;
                }
                FileMode mode = treeWalk.getFileMode(0);
                if (mode == FileMode.TREE || mode == FileMode.GITLINK) {
                    return null;
                }
                return treeWalk.getObjectId(0);
            }
        }

        private void closeCurrentReader()
        {
            if (currentReader != null) {
                try {
                    currentReader.close();
                }
                catch (IOException _) {
                    // best effort
                }
                finally {
                    currentReader = null;
                    currentPath = null;
                    currentBlobId = null;
                }
            }
        }

        @Override
        public long getRetainedSizeInBytes()
        {
            return INSTANCE_SIZE + (currentReader != null ? ACTIVE_READER_BUFFER_BYTES : 0L);
        }

        @Override
        public void close()
        {
            try {
                closeCurrentReader();
            }
            finally {
                streamingReader.close();
            }
        }
    }

    /**
     * Bounds regex engine character probes per line to defend against catastrophic backtracking (ReDoS).
     */
    private static final class StepLimitedCharSequence
            implements CharSequence
    {
        private final CharSequence delegate;
        private final int maxSteps;
        private final int[] counter;

        private StepLimitedCharSequence(CharSequence delegate, int maxSteps)
        {
            this(delegate, maxSteps, new int[1]);
        }

        private StepLimitedCharSequence(CharSequence delegate, int maxSteps, int[] counter)
        {
            this.delegate = delegate;
            this.maxSteps = maxSteps;
            this.counter = counter;
        }

        @Override
        public int length()
        {
            return delegate.length();
        }

        @Override
        public char charAt(int index)
        {
            if (++counter[0] > maxSteps) {
                throw new TrinoException(
                        INVALID_FUNCTION_ARGUMENT,
                        "Regex pattern exceeded character-probe limit of %d per line".formatted(maxSteps));
            }
            return delegate.charAt(index);
        }

        @Override
        public CharSequence subSequence(int start, int end)
        {
            return new StepLimitedCharSequence(delegate.subSequence(start, end), maxSteps, counter);
        }

        @Override
        public String toString()
        {
            return delegate.toString();
        }
    }
}
