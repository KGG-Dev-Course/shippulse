package dev.shippulse.admin;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import dev.shippulse.observability.RecentTraces;
import dev.shippulse.observability.RecentTraces.SpanView;
import dev.shippulse.observability.RecentTraces.TraceSummary;
import dev.shippulse.queue.QueueConfig.QueueUrls;
import dev.shippulse.web.ApiErrors.NotFoundException;
import io.micrometer.core.instrument.MeterRegistry;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.model.Message;
import software.amazon.awssdk.services.sqs.model.QueueAttributeName;

/**
 * Operations endpoints. In production these sit behind an internal load balancer or admin role;
 * authentication is out of scope for this service (see README).
 */
@Tag(name = "admin")
@RestController
@RequestMapping("/api/v1/admin")
public class AdminController {

    private final SqsClient sqs;
    private final QueueUrls queues;
    private final RecentTraces traces;
    private final JdbcClient jdbc;
    private final TransactionTemplate tx;
    private final boolean localMode;
    private final Map<String, Long> depth = new java.util.concurrent.ConcurrentHashMap<>();

    public AdminController(SqsClient sqs, QueueUrls queues, RecentTraces traces, JdbcClient jdbc, TransactionTemplate tx,
                           MeterRegistry meters, @Value("${shippulse.local.enabled:false}") boolean localMode) {
        this.sqs = sqs;
        this.queues = queues;
        this.traces = traces;
        this.jdbc = jdbc;
        this.tx = tx;
        this.localMode = localMode;
        meters.gauge("shippulse.queue.depth", List.of(io.micrometer.core.instrument.Tag.of("queue", "events")), depth,
                d -> d.getOrDefault("events", 0L));
        meters.gauge("shippulse.queue.depth", List.of(io.micrometer.core.instrument.Tag.of("queue", "dlq")), depth,
                d -> d.getOrDefault("dlq", 0L));
    }

    @Operation(summary = "Approximate message counts for the events queue and the DLQ")
    @GetMapping("/queues")
    public Map<String, Map<String, Long>> queues() {
        Map<String, Map<String, Long>> out = new LinkedHashMap<>();
        out.put("events", counts(queues.events()));
        out.put("deadLetter", counts(queues.deadLetter()));
        return out;
    }

    /** Feeds the queue-depth gauges (alarm on DLQ depth > 0). */
    @Scheduled(fixedDelayString = "PT15S", initialDelayString = "PT5S")
    public void refreshDepth() {
        try {
            depth.put("events", counts(queues.events()).get("visible"));
            depth.put("dlq", counts(queues.deadLetter()).get("visible"));
        } catch (RuntimeException ignored) {
            // the gauge keeps its last value; polling errors are visible in the worker logs
        }
    }

    @Operation(summary = "Look at messages in the dead-letter queue without removing them")
    @GetMapping("/dlq")
    public List<Map<String, String>> peekDeadLetters(@RequestParam(defaultValue = "10") @Min(1) @Max(10) int max) {
        return sqs.receiveMessage(b -> b.queueUrl(queues.deadLetter()).maxNumberOfMessages(max).visibilityTimeout(0)
                        .waitTimeSeconds(0))
                .messages().stream()
                .map(m -> Map.of("messageId", m.messageId(), "body", m.body()))
                .toList();
    }

    @Operation(summary = "Move dead-lettered messages back to the events queue (after fixing the cause)")
    @PostMapping("/dlq/redrive")
    public Map<String, Integer> redrive(@RequestParam(defaultValue = "100") @Min(1) @Max(10_000) int max) {
        int moved = 0;
        while (moved < max) {
            int batch = Math.min(10, max - moved);
            List<Message> messages = sqs.receiveMessage(b -> b.queueUrl(queues.deadLetter()).maxNumberOfMessages(batch)
                    .waitTimeSeconds(0)).messages();
            if (messages.isEmpty()) break;
            for (Message m : messages) {
                sqs.sendMessage(b -> b.queueUrl(queues.events()).messageBody(m.body()));
                sqs.deleteMessage(b -> b.queueUrl(queues.deadLetter()).receiptHandle(m.receiptHandle()));
                moved++;
            }
        }
        return Map.of("redriven", moved);
    }

    @Operation(summary = "Recent traces (built-in viewer: /traces.html)")
    @GetMapping("/traces")
    public List<TraceSummary> recentTraces(@RequestParam(defaultValue = "50") @Min(1) @Max(300) int limit) {
        return traces.recent(limit);
    }

    @GetMapping("/traces/{traceId}")
    public List<SpanView> trace(@PathVariable String traceId) {
        return traces.trace(traceId).orElseThrow(() -> new NotFoundException("Trace " + traceId + " not found"));
    }

    @Operation(summary = "Generate demo shipments and events (local mode only)")
    @PostMapping("/seed")
    public Map<String, Object> seed(@RequestParam(defaultValue = "100000") @Min(1) @Max(5_000_000) int shipments,
                                    @RequestParam(defaultValue = "2000") @Min(1) @Max(100_000) int customers) {
        if (!localMode) throw new NotFoundException("Seeding is only available in local mode");
        long started = System.nanoTime();
        Integer inserted = tx.execute(s -> DemoData.seed(jdbc, shipments, customers));
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("inserted", inserted);
        out.put("seconds", Math.round((System.nanoTime() - started) / 1e7) / 100.0);
        out.put("sampleTrackingNumbers", jdbc.sql("SELECT tracking_number FROM shipments ORDER BY created_at DESC LIMIT 5")
                .query(String.class).list());
        return out;
    }

    private Map<String, Long> counts(String url) {
        Map<QueueAttributeName, String> a = sqs.getQueueAttributes(b -> b.queueUrl(url).attributeNames(
                QueueAttributeName.APPROXIMATE_NUMBER_OF_MESSAGES,
                QueueAttributeName.APPROXIMATE_NUMBER_OF_MESSAGES_NOT_VISIBLE,
                QueueAttributeName.APPROXIMATE_NUMBER_OF_MESSAGES_DELAYED)).attributes();
        Map<String, Long> out = new LinkedHashMap<>();
        out.put("visible", Long.parseLong(a.getOrDefault(QueueAttributeName.APPROXIMATE_NUMBER_OF_MESSAGES, "0")));
        out.put("inFlight", Long.parseLong(a.getOrDefault(QueueAttributeName.APPROXIMATE_NUMBER_OF_MESSAGES_NOT_VISIBLE, "0")));
        out.put("delayed", Long.parseLong(a.getOrDefault(QueueAttributeName.APPROXIMATE_NUMBER_OF_MESSAGES_DELAYED, "0")));
        return out;
    }
}
