package dev.shippulse;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

import dev.shippulse.observability.RecentTraces;
import dev.shippulse.observability.RecentTraces.SpanView;
import dev.shippulse.queue.QueueConfig.QueueUrls;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.model.Message;
import tools.jackson.databind.JsonNode;

class EventPipelineIT extends IntegrationTest {

    @Autowired
    SqsClient sqs;
    @Autowired
    QueueUrls queues;
    @Autowired
    RecentTraces traces;

    private static Map<String, Object> event(String id, String tn, String type, Instant at) {
        return Map.of("eventId", id, "trackingNumber", tn, "type", type, "location", "Memphis Hub, TN", "occurredAt", at.toString());
    }

    private Response sendEvents(List<Map<String, Object>> events) {
        return post("/api/v1/events", Map.of("events", events));
    }

    private String statusOf(String trackingNumber) {
        return get("/api/v1/track/" + trackingNumber).body().get("status").asString();
    }

    @Test
    void out_of_order_and_duplicate_events_converge_on_the_latest_status() {
        String tn = createShipment(uniqueCustomer()).get("trackingNumber").asString();
        Instant t0 = Instant.now().minusSeconds(3_600);
        String p = UUID.randomUUID().toString();

        Response r = sendEvents(List.of(
                event(p + "-3", tn, "OUT_FOR_DELIVERY", t0.plusSeconds(300)),
                event(p + "-1", tn, "PICKED_UP", t0),
                event(p + "-2", tn, "ARRIVED_AT_HUB", t0.plusSeconds(120)),
                event(p + "-1", tn, "PICKED_UP", t0)));               // duplicate in the same batch
        assertThat(r.status()).isEqualTo(202);
        sendEvents(List.of(event(p + "-2", tn, "ARRIVED_AT_HUB", t0.plusSeconds(120))));   // redelivered later

        await().atMost(15, TimeUnit.SECONDS).untilAsserted(() -> {
            JsonNode tracking = get("/api/v1/track/" + tn).body();
            assertThat(tracking.get("events")).hasSize(3);
            assertThat(tracking.get("status").asString()).isEqualTo("OUT_FOR_DELIVERY");
        });
    }

    @Test
    void tracking_cache_is_evicted_when_the_status_changes() {
        String tn = createShipment(uniqueCustomer()).get("trackingNumber").asString();
        assertThat(statusOf(tn)).isEqualTo("CREATED");   // now cached for 60 s

        sendEvents(List.of(event(UUID.randomUUID().toString(), tn, "PICKED_UP", Instant.now().minusSeconds(10))));

        // Only an eviction (driven by PostgreSQL NOTIFY) can make this pass inside the 60 s TTL.
        await().atMost(15, TimeUnit.SECONDS).until(() -> statusOf(tn).equals("PICKED_UP"));
    }

    @Test
    void event_for_an_unknown_shipment_is_retried_then_dead_lettered_and_can_be_redriven() {
        String eventId = "orphan-" + UUID.randomUUID();
        sendEvents(List.of(event(eventId, "SP0000000000", "PICKED_UP", Instant.now().minusSeconds(60))));

        // max-receive-count=3 with 1s, 2s backoff in tests
        List<Message> dead = new ArrayList<>();
        await().atMost(40, TimeUnit.SECONDS).pollInterval(Duration.ofMillis(500)).until(() -> {
            sqs.receiveMessage(b -> b.queueUrl(queues.deadLetter()).maxNumberOfMessages(10).visibilityTimeout(0))
                    .messages().stream().filter(m -> m.body().contains(eventId)).forEach(dead::add);
            return !dead.isEmpty();
        });
        assertThat(dead.getFirst().body()).contains("SP0000000000");

        Response redrive = post("/api/v1/admin/dlq/redrive?max=50", "");
        assertThat(redrive.status()).isEqualTo(200);
        assertThat(redrive.body().get("redriven").asInt()).isGreaterThanOrEqualTo(1);
    }

    @Test
    void unparseable_message_goes_straight_to_the_dead_letter_queue() {
        String marker = "garbage-" + UUID.randomUUID();
        sqs.sendMessage(b -> b.queueUrl(queues.events()).messageBody("{not json " + marker));

        await().atMost(15, TimeUnit.SECONDS).pollInterval(Duration.ofMillis(500)).until(() ->
                sqs.receiveMessage(b -> b.queueUrl(queues.deadLetter()).maxNumberOfMessages(10).visibilityTimeout(0))
                        .messages().stream().anyMatch(m -> m.body().contains(marker)));
    }

    @Test
    void invalid_batches_are_rejected_before_queueing() {
        assertThat(post("/api/v1/events", Map.of("events", List.of())).status()).isEqualTo(400);
        assertThat(sendEvents(List.of(Map.of("eventId", "x", "trackingNumber", "SP1", "type", "TELEPORTED",
                "occurredAt", Instant.now().toString()))).status()).isEqualTo(400);
        assertThat(sendEvents(List.of(event("future-1", "SP1", "PICKED_UP", Instant.now().plusSeconds(3_600)))).status())
                .isEqualTo(400);
    }

    @Test
    void one_trace_follows_the_request_through_sqs_to_the_worker() {
        String tn = createShipment(uniqueCustomer()).get("trackingNumber").asString();
        sendEvents(List.of(event("trace-" + UUID.randomUUID(), tn, "PICKED_UP", Instant.now().minusSeconds(5))));

        await().atMost(15, TimeUnit.SECONDS).untilAsserted(() -> {
            List<SpanView> trace = traces.recent(300).stream()
                    .map(t -> traces.trace(t.traceId()).orElse(List.of()))
                    .filter(spans -> spans.stream().anyMatch(s -> tn.equals(s.attributes().get("tracking.number"))))
                    .findFirst().orElseThrow(() -> new AssertionError("no trace for " + tn + "; roots="
                            + traces.recent(15).stream().map(t -> t.rootName() + "/" + t.spans()).toList()));

            SpanView server = trace.stream().filter(s -> s.kind().equals("SERVER")).findFirst().orElseThrow();
            SpanView producer = trace.stream().filter(s -> s.kind().equals("PRODUCER")).findFirst().orElseThrow();
            SpanView consumer = trace.stream().filter(s -> s.kind().equals("CONSUMER")).findFirst().orElseThrow();
            assertThat(producer.parentSpanId()).isEqualTo(server.spanId());
            assertThat(consumer.parentSpanId()).isEqualTo(producer.spanId());
            // SQL statements run by the worker are children of the consumer span
            assertThat(trace).anyMatch(s -> consumer.spanId().equals(s.parentSpanId()) && s.name().equals("query"));
        });
    }

    @Test
    void live_stream_pushes_status_changes_for_the_subscribed_customer() throws Exception {
        String customer = uniqueCustomer();
        List<String> lines = new CopyOnWriteArrayList<>();
        HttpClient client = HttpClient.newHttpClient();
        HttpRequest request = HttpRequest.newBuilder(uri("/api/v1/stream?customerId=" + customer)).build();
        HttpResponse<java.io.InputStream> response = client.send(request, HttpResponse.BodyHandlers.ofInputStream());
        Thread reader = Thread.ofVirtual().start(() -> {
            try (BufferedReader in = new BufferedReader(new InputStreamReader(response.body(), StandardCharsets.UTF_8))) {
                String line;
                while ((line = in.readLine()) != null) lines.add(line);
            } catch (Exception ignored) {
                // stream closed
            }
        });
        try {
            await().atMost(5, TimeUnit.SECONDS).until(() -> lines.stream().anyMatch(l -> l.contains("subscribed")));
            createShipment(uniqueCustomer());                                    // another customer: filtered out
            String tn = createShipment(customer).get("trackingNumber").asString();

            await().atMost(10, TimeUnit.SECONDS).until(() -> lines.stream().anyMatch(l -> l.startsWith("data:") && l.contains(tn)));
            assertThat(lines.stream().filter(l -> l.startsWith("data:"))).allMatch(l -> l.contains(customer));
        } finally {
            reader.interrupt();
            response.body().close();
        }
    }
}
