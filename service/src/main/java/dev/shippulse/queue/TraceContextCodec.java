package dev.shippulse.queue;

import java.util.HashMap;
import java.util.Map;

import io.micrometer.tracing.Span;
import io.micrometer.tracing.Tracer;
import io.micrometer.tracing.propagation.Propagator;
import org.springframework.stereotype.Component;
import software.amazon.awssdk.services.sqs.model.MessageAttributeValue;

/**
 * Carries W3C trace context (traceparent/tracestate) through SQS message attributes, so the worker's
 * span is a child of the API request that enqueued the event: one trace across both services.
 */
@Component
public class TraceContextCodec {

    private final Tracer tracer;
    private final Propagator propagator;

    public TraceContextCodec(Tracer tracer, Propagator propagator) {
        this.tracer = tracer;
        this.propagator = propagator;
    }

    /** Trace headers for the current span, as SQS message attributes. Empty when no span is active. */
    public Map<String, MessageAttributeValue> inject() {
        Span current = tracer.currentSpan();
        if (current == null) return Map.of();
        Map<String, String> headers = new HashMap<>();
        propagator.inject(current.context(), headers, Map::put);
        Map<String, MessageAttributeValue> attributes = new HashMap<>();
        headers.forEach((k, v) -> attributes.put(k, MessageAttributeValue.builder().dataType("String").stringValue(v).build()));
        return attributes;
    }

    /** Starts a consumer span continuing the trace carried by the message (or a new trace if none). */
    public Span startConsumerSpan(String name, Map<String, MessageAttributeValue> attributes) {
        Span.Builder builder = propagator.extract(attributes, (carrier, key) -> {
            MessageAttributeValue value = carrier.get(key);
            return value == null ? null : value.stringValue();
        });
        return builder.name(name).kind(Span.Kind.CONSUMER).start();
    }
}
