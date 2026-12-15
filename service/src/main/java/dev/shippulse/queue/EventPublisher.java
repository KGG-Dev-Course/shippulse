package dev.shippulse.queue;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import dev.shippulse.event.CarrierEvent;
import dev.shippulse.queue.QueueConfig.QueueUrls;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.tracing.Span;
import io.micrometer.tracing.Tracer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import software.amazon.awssdk.core.exception.SdkException;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.model.BatchResultErrorEntry;
import software.amazon.awssdk.services.sqs.model.MessageAttributeValue;
import software.amazon.awssdk.services.sqs.model.SendMessageBatchRequestEntry;
import software.amazon.awssdk.services.sqs.model.SendMessageBatchResponse;
import tools.jackson.databind.json.JsonMapper;

/** Sends carrier events to SQS in batches of 10 (the SQS maximum), retrying entries that fail. */
@Component
public class EventPublisher {

    private static final Logger log = LoggerFactory.getLogger(EventPublisher.class);
    private static final int SQS_BATCH = 10;
    private static final int ATTEMPTS = 3;

    private final SqsClient sqs;
    private final QueueUrls queues;
    private final JsonMapper json;
    private final TraceContextCodec traceContext;
    private final Tracer tracer;
    private final Counter published;

    public EventPublisher(SqsClient sqs, QueueUrls queues, JsonMapper json, TraceContextCodec traceContext, Tracer tracer,
                          MeterRegistry meters) {
        this.tracer = tracer;
        this.sqs = sqs;
        this.queues = queues;
        this.json = json;
        this.traceContext = traceContext;
        this.published = Counter.builder("shippulse.events.published").description("Events sent to the queue").register(meters);
    }

    public void publish(List<CarrierEvent> events) {
        // PRODUCER span: its context travels in the message attributes, so worker spans become its children.
        Span span = tracer.spanBuilder().name("send shippulse-events").kind(Span.Kind.PRODUCER)
                .tag("messaging.system", "aws_sqs").tag("messaging.batch.message_count", String.valueOf(events.size())).start();
        try (Tracer.SpanInScope ignored = tracer.withSpan(span)) {
            sendAll(events, traceContext.inject());
        } catch (RuntimeException e) {
            span.error(e);
            throw e;
        } finally {
            span.end();
        }
    }

    private void sendAll(List<CarrierEvent> events, Map<String, MessageAttributeValue> trace) {
        for (int start = 0; start < events.size(); start += SQS_BATCH) {
            List<CarrierEvent> chunk = events.subList(start, Math.min(start + SQS_BATCH, events.size()));
            List<SendMessageBatchRequestEntry> entries = new ArrayList<>();
            for (int i = 0; i < chunk.size(); i++) {
                entries.add(SendMessageBatchRequestEntry.builder()
                        .id(Integer.toString(i))
                        .messageBody(json.writeValueAsString(chunk.get(i)))
                        .messageAttributes(trace)
                        .build());
            }
            sendWithRetry(entries);
            published.increment(chunk.size());
        }
    }

    private void sendWithRetry(List<SendMessageBatchRequestEntry> entries) {
        List<SendMessageBatchRequestEntry> pending = entries;
        for (int attempt = 1; attempt <= ATTEMPTS; attempt++) {
            try {
                List<SendMessageBatchRequestEntry> toSend = pending;
                SendMessageBatchResponse response = sqs.sendMessageBatch(b -> b.queueUrl(queues.events()).entries(toSend));
                if (response.failed().isEmpty()) return;
                List<String> failedIds = response.failed().stream().map(BatchResultErrorEntry::id).toList();
                log.warn("SQS rejected {} of {} entries (attempt {}): {}", failedIds.size(), pending.size(), attempt,
                        response.failed().getFirst().message());
                pending = pending.stream().filter(e -> failedIds.contains(e.id())).toList();
            } catch (SdkException e) {
                log.warn("SQS send failed (attempt {}): {}", attempt, e.getMessage());
                if (attempt == ATTEMPTS) throw new QueueUnavailableException("Event queue unavailable", e);
            }
            sleep(100L * attempt);
        }
        throw new QueueUnavailableException("Event queue rejected %d entries after %d attempts".formatted(pending.size(), ATTEMPTS), null);
    }

    private static void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new QueueUnavailableException("Interrupted while retrying", e);
        }
    }

    public static class QueueUnavailableException extends RuntimeException {
        public QueueUnavailableException(String message, Throwable cause) {
            super(message, cause);
        }
    }
}
