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
import org.eclipse.jgit.diff.RawText;
import org.eclipse.jgit.lib.ObjectId;
import org.eclipse.jgit.lib.ObjectLoader;
import org.eclipse.jgit.lib.ObjectReader;
import org.eclipse.jgit.lib.ObjectStream;
import org.eclipse.jgit.lib.Repository;

import java.io.IOException;
import java.util.Optional;

import static java.lang.Math.toIntExact;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.eclipse.jgit.lib.Constants.OBJ_BLOB;
import static pl.net.was.trino.git.GitErrorCode.GIT_READ_ERROR;

/**
 * Inspects blob metadata and contents lazily while avoiding full-blob inflation for size, binary probes, and line counts.
 */
final class BlobInspector
{
    private static final int STREAM_BUFFER_BYTES = 8_192;

    private BlobInspector() {}

    /**
     * Creates an ObjectReader whose stream threshold is zero so loose and whole packed blobs open lazily without
     * decompressing their full payloads into memory when inspecting headers, binary prefixes, or line counts.
     */
    static ObjectReader newStreamingReader(Repository repository)
    {
        ObjectReader reader = repository.newObjectReader();
        reader.setStreamFileThreshold(0);
        return reader;
    }

    static ObjectLoader openBlob(ObjectReader streamingReader, ObjectId objectId)
            throws IOException
    {
        return streamingReader.open(objectId, OBJ_BLOB);
    }

    static long getKnownBlobSize(ObjectReader streamingReader, ObjectId objectId)
            throws IOException
    {
        return streamingReader.getObjectSize(objectId, OBJ_BLOB);
    }

    static boolean isBinary(ObjectReader streamingReader, ObjectId objectId)
            throws IOException
    {
        ObjectLoader loader = streamingReader.open(objectId, OBJ_BLOB);
        try (ObjectStream stream = loader.openStream()) {
            return RawText.isBinary(stream);
        }
    }

    static Optional<Integer> countLines(ObjectReader streamingReader, ObjectId objectId, boolean isBinary, long size)
            throws IOException
    {
        if (isBinary) {
            return Optional.empty();
        }
        if (size == 0) {
            return Optional.of(0);
        }
        ObjectLoader loader = streamingReader.open(objectId, OBJ_BLOB);
        long lines = 0;
        byte lastByte = '\n';
        byte[] buffer = new byte[STREAM_BUFFER_BYTES];
        try (ObjectStream stream = loader.openStream()) {
            int read;
            while ((read = stream.read(buffer)) != -1) {
                if (read == 0) {
                    continue;
                }
                for (int i = 0; i < read; i++) {
                    if (buffer[i] == '\n') {
                        lines++;
                    }
                }
                lastByte = buffer[read - 1];
            }
        }
        if (lastByte != '\n') {
            lines++;
        }
        if (lines > Integer.MAX_VALUE) {
            throw new TrinoException(GIT_READ_ERROR, "Blob %s line count exceeds INTEGER maximum: %d".formatted(objectId.getName(), lines));
        }
        return Optional.of((int) lines);
    }

    static Optional<byte[]> readContents(ObjectReader contentReader, ObjectId objectId, Optional<Long> maxBytes)
            throws IOException
    {
        ObjectLoader loader = contentReader.open(objectId, OBJ_BLOB);
        if (maxBytes.isPresent()) {
            long limit = maxBytes.orElseThrow();
            long size = loader.getSize();
            if (size > limit) {
                return Optional.empty();
            }
            if (!loader.isLarge()) {
                return Optional.of(loader.getCachedBytes());
            }
            try (ObjectStream stream = loader.openStream()) {
                return Optional.of(stream.readNBytes(toIntExact(size)));
            }
        }
        // blobs larger than core.streamFileThreshold can't be loaded into memory at once
        return loader.isLarge() ? Optional.empty() : Optional.of(loader.getCachedBytes());
    }

    static Optional<String> readText(ObjectReader contentReader, ObjectId objectId, boolean isBinary, long size, long maxBlobBytes)
            throws IOException
    {
        if (size > maxBlobBytes || isBinary) {
            return Optional.empty();
        }
        if (size == 0) {
            return Optional.of("");
        }
        return readContents(contentReader, objectId, Optional.of(maxBlobBytes))
                .map(bytes -> new String(bytes, UTF_8));
    }
}
