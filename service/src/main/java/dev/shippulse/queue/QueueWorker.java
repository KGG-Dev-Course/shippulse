package dev.shippulse.queue;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import dev.shippulse.config.ShipPulseProperties;
import dev.shippulse.event.CarrierEvent;
import dev.shippulse.event.EventProcessor;
import dev.shippulse.event.EventProcessor.Outcome;
import dev.shippulse.queue.QueueConfig.QueueUrls;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import io.micrometer.tracing.Span;
import io.micrometer.tracing.Tracer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;
import software.amazon.awssdk.core.exception.AbortedException;
import software.amazon.awssdk.core.exception.SdkException;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.model.Message;
import software.amazon.awssdk.services.sqs.model.MessageSystemAttributeName;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.json.JsonMapper;

/**
 * Long-polls the events queue on virtual threads and applies each event.
 *
 * <p>Failure handling: a failed message is not deleted; its visibility timeout is set to an exponential
 * backoff (2s, 4s, 8s, ...), so SQS redelivers it later. After {@code max-receive-count} attempts SQS
 * moves it to the dead-letter queue (redrive policy). A message that cannot even be parsed will never
 * succeed, so it goes to the DLQ immediately instead of using up retries.
 */
@Component
public class QueueWorker implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(QueueWorker.class);

    private final SqsClient sqs;
    private final QueueUrls queues;
    private final EventProcessor processor;
    private final TraceContextCodec traceContext;
    private final Tracer tracer;
    private final JsonMapper json;
    private final ShipPulseProperties properties;
    private final MeterRegistry meters;
    private final Timer queueLag;
    private final List<Thread> pollers = new ArrayList<>();
    private volatile boolean running;

    public QueueWorker(SqsClient sqs, QueueUrls queues, EventProcessor processor, TraceContextCodec traceContext, Tracer tracer,
                       JsonMapper json, ShipPulseProperties properties, MeterRegistry meters) {
        this.sqs = sqs;
        this.queues = queues;
        this.processor = processor;
        this.traceContext = traceContext;
        this.tracer = tracer;
        this.json = json;
        this.properties = properties;
        this.meters = meters;
        this.queueLag = Timer.builder("shippulse.events.lag")
                .description("Time from enqueue to applied")
                .register(meters);
    }

    @Override
    public void start() {
        if (!properties.runsWorker()) {
            log.info("Role {}: queue worker disabled", properties.role());
            return;
        }
        running = true;
        for (int i = 0; i < properties.worker().pollers(); i++) {
            pollers.add(Thread.ofVirtual().name("sqs-poller-" + i).start(this::pollLoop));
        }
        log.info("Queue worker started with {} pollers on {}", pollers.size(), queues.events());
    }

    @Override
    public void stop() {
        running = false;
        pollers.forEach(Thread::interrupt);
        for (Thread t : pollers) {
            try {
                t.join(TimeUnit.SECONDS.toMillis(5));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        pollers.clear();
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    private void pollLoop() {
        int waitSeconds = (int) Math.min(20, properties.worker().waitTime().toSeconds());
        while (running) {
            try {
                List<Message> messages = sqs.receiveMessage(b -> b.queueUrl(queues.events())
                        .maxNumberOfMessages(10)
                        .waitTimeSeconds(waitSeconds)
                        .messageSystemAttributeNames(MessageSystemAttributeName.APPROXIMATE_RECEIVE_COUNT,
                                MessageSystemAttributeName.SENT_TIMESTAMP)
                        .messageAttributeNames("All")).messages();
                for (Message m : messages) {
                    handle(m);
                }
            } catch (AbortedException e) {
                if (!running) return;
            } catch (SdkException e) {
                if (!running) return;
                log.warn("Polling failed, retrying in 2s: {}", e.getMessage());
                sleep(Duration.ofSeconds(2));
            } catch (RuntimeException e) {
                log.error("Unexpected error in poller", e);
                sleep(Duration.ofSeconds(1));
            }
        }
    }

    void handle(Message m) {
        int attempt = Integer.parseInt(m.attributes().getOrDefault(MessageSystemAttributeName.APPROXIMATE_RECEIVE_COUNT, "1"));
        Span span = traceContext.startConsumerSpan("process carrier-event", m.messageAttributes());
        Timer.Sample sample = Timer.start(meters);
        String outcome;
        try (Tracer.SpanInScope ignored = tracer.withSpan(span)) {
            CarrierEvent event = json.readValue(m.body(), CarrierEvent.class);
            span.tag("event.id", event.eventId()).tag("tracking.number", event.trackingNumber()).tag("event.type", event.type().name());
            Outcome result = processor.apply(event);
            outcome = result.name().toLowerCase();
            span.tag("outcome", outcome);
            sqs.deleteMessage(b -> b.queueUrl(queues.events()).receiptHandle(m.receiptHandle()));
            recordLag(m);
            log.debug("Event {} for {}: {}", event.eventId(), event.trackingNumber(), result);
        } catch (JacksonException e) {
            outcome = "poison";
            span.error(e);
            log.error("Unparseable message {} sent to DLQ: {}", m.messageId(), e.getOriginalMessage());
            moveToDeadLetter(m);
        } catch (RuntimeException e) {
            outcome = "failed";
            span.error(e);
            retryLater(m, attempt, e);
        } finally {
            span.end();
        }
        sample.stop(meters.timer("shippulse.events.process", "outcome", outcome));
    }

    private void retryLater(Message m, int attempt, RuntimeException e) {
        int max = properties.queue().maxReceiveCount();
        if (attempt >= max) {
            log.error("Message {} failed {} times, SQS will move it to the DLQ: {}", m.messageId(), attempt, e.getMessage());
            return; // leave it: on its next receive SQS moves it to the DLQ (redrive policy)
        }
        Duration backoff = properties.queue().backoffFor(attempt);
        log.warn("Message {} failed (attempt {}/{}), retry in {}s: {}", m.messageId(), attempt, max, backoff.toSeconds(), e.getMessage());
        try {
            sqs.changeMessageVisibility(b -> b.queueUrl(queues.events()).receiptHandle(m.receiptHandle())
                    .visibilityTimeout((int) backoff.toSeconds()));
        } catch (SdkException ve) {
            log.warn("Could not set retry delay for {}: {}", m.messageId(), ve.getMessage());
        }
    }

    private void moveToDeadLetter(Message m) {
        sqs.sendMessage(b -> b.queueUrl(queues.deadLetter()).messageBody(m.body())
                .messageAttributes(Map.of()));
        sqs.deleteMessage(b -> b.queueUrl(queues.events()).receiptHandle(m.receiptHandle()));
    }

    private void recordLag(Message m) {
        String sent = m.attributes().get(MessageSystemAttributeName.SENT_TIMESTAMP);
        if (sent != null) {
            queueLag.record(Duration.between(Instant.ofEpochMilli(Long.parseLong(sent)), Instant.now()));
        }
    }

    private static void sleep(Duration d) {
        try {
            Thread.sleep(d);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
