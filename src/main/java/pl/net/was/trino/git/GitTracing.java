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

import com.google.inject.Inject;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanBuilder;
import io.opentelemetry.api.trace.StatusCode;
import io.opentelemetry.api.trace.Tracer;
import io.opentelemetry.api.trace.TracerProvider;
import io.opentelemetry.context.Scope;

import java.util.Map;

import static java.util.Objects.requireNonNull;

/**
 * Lightweight OpenTelemetry tracing helper for Git transport, walk, diff, and maintenance operations.
 * Attributes are restricted to non-secret metadata (schema name, storage mode, counts) so credentials
 * and raw URLs never enter trace backends.
 */
public final class GitTracing
{
    public static final AttributeKey<String> GIT_SCHEMA = AttributeKey.stringKey("git.schema");
    public static final AttributeKey<String> GIT_MODE = AttributeKey.stringKey("git.mode");
    public static final AttributeKey<String> GIT_OPERATION = AttributeKey.stringKey("git.operation");

    private static final GitTracing NOOP = new GitTracing(TracerProvider.noop().get("pl.net.was.trino.git"));

    private final Tracer tracer;

    @Inject
    public GitTracing(Tracer tracer)
    {
        this.tracer = requireNonNull(tracer, "tracer is null");
    }

    public static GitTracing noop()
    {
        return NOOP;
    }

    public TraceScope startSpan(String spanName, String schemaName, Map<String, String> attributes)
    {
        SpanBuilder builder = tracer.spanBuilder(spanName)
                .setAttribute(GIT_SCHEMA, schemaName)
                .setAttribute(GIT_OPERATION, spanName);
        for (Map.Entry<String, String> entry : attributes.entrySet()) {
            if (entry.getValue() != null) {
                builder.setAttribute(entry.getKey(), entry.getValue());
            }
        }
        Span span = builder.startSpan();
        return new TraceScope(span);
    }

    public TraceScope startSpan(String spanName, String schemaName)
    {
        return startSpan(spanName, schemaName, Map.of());
    }

    /**
     * Starts a span without attaching a thread-local {@link Scope}, suitable for asynchronous or
     * multi-call lifecycles such as {@code ConnectorPageSource} and {@code ConnectorSplitSource}.
     */
    public AsyncSpan startAsyncSpan(String spanName, String schemaName, Map<String, String> attributes)
    {
        SpanBuilder builder = tracer.spanBuilder(spanName)
                .setAttribute(GIT_SCHEMA, schemaName)
                .setAttribute(GIT_OPERATION, spanName);
        for (Map.Entry<String, String> entry : attributes.entrySet()) {
            if (entry.getValue() != null) {
                builder.setAttribute(entry.getKey(), entry.getValue());
            }
        }
        return new AsyncSpan(builder.startSpan());
    }

    public AsyncSpan startAsyncSpan(String spanName, String schemaName)
    {
        return startAsyncSpan(spanName, schemaName, Map.of());
    }

    public static final class AsyncSpan
            implements AutoCloseable
    {
        private final Span span;
        private boolean ended;

        private AsyncSpan(Span span)
        {
            this.span = span;
        }

        public void setAttribute(String key, long value)
        {
            span.setAttribute(key, value);
        }

        public void recordFailure(Throwable error)
        {
            span.setStatus(StatusCode.ERROR, error.getClass().getSimpleName());
        }

        @Override
        public synchronized void close()
        {
            if (!ended) {
                ended = true;
                span.end();
            }
        }
    }

    public static final class TraceScope
            implements AutoCloseable
    {
        private final Span span;
        private final Scope scope;

        @SuppressWarnings("MustBeClosedChecker")
        private TraceScope(Span span)
        {
            this.span = span;
            this.scope = span.makeCurrent();
        }

        public void setAttribute(String key, long value)
        {
            span.setAttribute(key, value);
        }

        public void setAttribute(String key, boolean value)
        {
            span.setAttribute(key, value);
        }

        public void recordFailure(Throwable error)
        {
            // avoid attaching raw exception messages that could contain paths or transport details
            span.setStatus(StatusCode.ERROR, error.getClass().getSimpleName());
        }

        @Override
        public void close()
        {
            try {
                scope.close();
            }
            finally {
                span.end();
            }
        }
    }
}
