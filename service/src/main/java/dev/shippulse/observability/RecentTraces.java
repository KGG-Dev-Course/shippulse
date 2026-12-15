package dev.shippulse.observability;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.sdk.common.CompletableResultCode;
import io.opentelemetry.sdk.trace.data.SpanData;
import io.opentelemetry.sdk.trace.export.SpanExporter;
import org.springframework.stereotype.Component;

/**
 * Keeps the most recent traces in memory for the built-in trace viewer (/traces.html), so a request can
 * be followed from the HTTP call through SQS to the worker without running Jaeger or X-Ray locally.
 * Production exports the same spans over OTLP (management.opentelemetry.tracing.export.otlp.endpoint).
 */
@Component
public class RecentTraces implements SpanExporter {

    private static final int MAX_TRACES = 300;
    private static final int MAX_SPANS_PER_TRACE = 200;

    public record SpanView(String traceId, String spanId, String parentSpanId, String name, String kind, long startMicros,
                           long durationMicros, boolean error, Map<String, String> attributes) {
    }

    public record TraceSummary(String traceId, String rootName, long startMicros, long durationMicros, int spans, boolean error) {
    }

    private final Map<String, List<SpanView>> traces = new LinkedHashMap<>(MAX_TRACES, 0.75f, false) {
        @Override
        protected boolean removeEldestEntry(Map.Entry<String, List<SpanView>> eldest) {
            return size() > MAX_TRACES;
        }
    };

    @Override
    public synchronized CompletableResultCode export(Collection<SpanData> spans) {
        for (SpanData s : spans) {
            if (isNoise(s)) {
                // Children (e.g. SQL spans) end before their root, so drop whatever was collected for this trace.
                if (!s.getParentSpanContext().isValid()) traces.remove(s.getTraceId());
                continue;
            }
            List<SpanView> list = traces.computeIfAbsent(s.getTraceId(), k -> new ArrayList<>());
            if (list.size() >= MAX_SPANS_PER_TRACE) continue;
            Map<String, String> attrs = new LinkedHashMap<>();
            s.getAttributes().forEach((k, v) -> attrs.put(k.getKey(), String.valueOf(v)));
            list.add(new SpanView(s.getTraceId(), s.getSpanId(),
                    s.getParentSpanContext().isValid() ? s.getParentSpanId() : null,
                    s.getName(), s.getKind().name(), s.getStartEpochNanos() / 1_000,
                    (s.getEndEpochNanos() - s.getStartEpochNanos()) / 1_000,
                    s.getStatus().getStatusCode() == io.opentelemetry.api.trace.StatusCode.ERROR, attrs));
        }
        return CompletableResultCode.ofSuccess();
    }

    /** Health checks, scrapes, admin calls and scheduled jobs: operational noise, not user requests. */
    private static boolean isNoise(SpanData s) {
        String name = s.getName();
        String uri = s.getAttributes().get(AttributeKey.stringKey("uri"));
        return name.contains("/actuator") || name.contains("/admin/") || name.startsWith("task ")
                || (uri != null && (uri.startsWith("/actuator") || uri.startsWith("/api/v1/admin")));
    }

    public synchronized List<TraceSummary> recent(int limit) {
        List<TraceSummary> out = new ArrayList<>();
        traces.forEach((id, spans) -> {
            long start = spans.stream().mapToLong(SpanView::startMicros).min().orElse(0);
            long end = spans.stream().mapToLong(s -> s.startMicros() + s.durationMicros()).max().orElse(0);
            String root = spans.stream().filter(s -> s.parentSpanId() == null).map(SpanView::name).findFirst()
                    .orElse(spans.getFirst().name());
            out.add(new TraceSummary(id, root, start, end - start, spans.size(), spans.stream().anyMatch(SpanView::error)));
        });
        out.sort(Comparator.comparingLong(TraceSummary::startMicros).reversed());
        return out.stream().limit(limit).toList();
    }

    public synchronized Optional<List<SpanView>> trace(String traceId) {
        return Optional.ofNullable(traces.get(traceId)).map(spans -> spans.stream()
                .sorted(Comparator.comparingLong(SpanView::startMicros)).toList());
    }

    @Override
    public CompletableResultCode flush() {
        return CompletableResultCode.ofSuccess();
    }

    @Override
    public CompletableResultCode shutdown() {
        return CompletableResultCode.ofSuccess();
    }
}
