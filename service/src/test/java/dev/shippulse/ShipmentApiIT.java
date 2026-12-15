package dev.shippulse;

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.Date;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.simple.JdbcClient;
import tools.jackson.databind.JsonNode;

class ShipmentApiIT extends IntegrationTest {

    @Autowired
    JdbcClient jdbc;

    @Test
    void create_returns_201_with_location_and_a_valid_tracking_number() {
        Response r = post("/api/v1/shipments", shipmentRequest(uniqueCustomer()), Map.of("Idempotency-Key", UUID.randomUUID().toString()));

        assertThat(r.status()).isEqualTo(201);
        assertThat(r.header("Location")).isEqualTo("/api/v1/shipments/" + r.body().get("id").asString());
        assertThat(r.header("Idempotent-Replayed")).isEqualTo("false");
        assertThat(r.body().get("status").asString()).isEqualTo("CREATED");
        assertThat(r.body().get("trackingNumber").asString()).matches("SP\\d{10}");
    }

    @Test
    void retry_with_the_same_key_replays_the_original_response() {
        Map<String, Object> body = shipmentRequest(uniqueCustomer());
        Map<String, String> key = Map.of("Idempotency-Key", "order-" + UUID.randomUUID());

        Response first = post("/api/v1/shipments", body, key);
        Response retry = post("/api/v1/shipments", body, key);

        assertThat(retry.status()).isEqualTo(201);
        assertThat(retry.header("Idempotent-Replayed")).isEqualTo("true");
        assertThat(retry.body()).isEqualTo(first.body());
        assertThat(countShipments((String) body.get("customerId"))).isEqualTo(1);
    }

    @Test
    void same_key_with_a_different_body_is_rejected() {
        String customer = uniqueCustomer();
        Map<String, String> key = Map.of("Idempotency-Key", "order-" + UUID.randomUUID());
        post("/api/v1/shipments", shipmentRequest(customer), key);

        Map<String, Object> changed = new HashMap<>(shipmentRequest(customer));
        changed.put("weightKg", 99);
        Response r = post("/api/v1/shipments", changed, key);

        assertThat(r.status()).isEqualTo(422);
        assertThat(r.body().get("title").asString()).isEqualTo("Idempotency key reused");
    }

    @Test
    void concurrent_requests_with_one_key_create_exactly_one_shipment() throws Exception {
        Map<String, Object> body = shipmentRequest(uniqueCustomer());
        Map<String, String> key = Map.of("Idempotency-Key", "race-" + UUID.randomUUID());

        List<Callable<Response>> calls = new ArrayList<>();
        for (int i = 0; i < 12; i++) calls.add(() -> post("/api/v1/shipments", body, key));
        List<Response> responses = new ArrayList<>();
        try (ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor()) {
            for (Future<Response> f : pool.invokeAll(calls)) responses.add(f.get());
        }

        assertThat(responses).allSatisfy(r -> assertThat(r.status()).isEqualTo(201));
        Set<String> ids = new HashSet<>();
        responses.forEach(r -> ids.add(r.body().get("id").asString()));
        assertThat(ids).hasSize(1);
        assertThat(responses.stream().filter(r -> "false".equals(r.header("Idempotent-Replayed")))).hasSize(1);
        assertThat(countShipments((String) body.get("customerId"))).isEqualTo(1);
    }

    @Test
    void missing_idempotency_key_and_invalid_fields_are_400() {
        Response noKey = post("/api/v1/shipments", shipmentRequest(uniqueCustomer()));
        assertThat(noKey.status()).isEqualTo(400);

        Map<String, Object> bad = new HashMap<>(shipmentRequest(uniqueCustomer()));
        bad.put("weightKg", -1);
        bad.put("serviceLevel", "TELEPORT");
        bad.put("promisedBy", LocalDate.now().minusDays(1).toString());
        Response r = post("/api/v1/shipments", bad, Map.of("Idempotency-Key", UUID.randomUUID().toString()));
        assertThat(r.status()).isEqualTo(400);
        List<String> fields = new ArrayList<>();
        r.body().get("errors").forEach(e -> fields.add(e.get("field").asString()));
        assertThat(fields).containsExactlyInAnyOrder("weightKg", "serviceLevel", "promisedBy");
    }

    @Test
    void cancel_only_before_pickup() {
        JsonNode s = createShipment(uniqueCustomer());
        String id = s.get("id").asString();

        Response cancelled = post("/api/v1/shipments/" + id + "/cancel", "");
        assertThat(cancelled.status()).isEqualTo(200);
        assertThat(cancelled.body().get("status").asString()).isEqualTo("CANCELLED");

        Response again = post("/api/v1/shipments/" + id + "/cancel", "");
        assertThat(again.status()).isEqualTo(409);
    }

    @Test
    void unknown_ids_are_404() {
        assertThat(get("/api/v1/shipments/" + UUID.randomUUID()).status()).isEqualTo(404);
        assertThat(get("/api/v1/track/SP0000000000").status()).isEqualTo(404);
        assertThat(get("/api/v1/track/SP1234567890").status()).isEqualTo(404); // invalid check digit: no DB lookup
    }

    @Test
    void keyset_pagination_walks_every_shipment_once_newest_first() {
        String customer = uniqueCustomer();
        Set<String> created = new HashSet<>();
        for (int i = 0; i < 23; i++) created.add(createShipment(customer).get("id").asString());

        List<String> seen = new ArrayList<>();
        List<String> createdAt = new ArrayList<>();
        String cursor = null;
        int pages = 0;
        do {
            Response page = get("/api/v1/shipments?customerId=" + customer + "&limit=10" + (cursor == null ? "" : "&cursor=" + cursor));
            assertThat(page.status()).isEqualTo(200);
            page.body().get("items").forEach(item -> {
                seen.add(item.get("id").asString());
                createdAt.add(item.get("createdAt").asString());
            });
            JsonNode next = page.body().get("nextCursor");
            cursor = next == null || next.isNull() ? null : next.asString();
            pages++;
        } while (cursor != null);

        assertThat(pages).isEqualTo(3);
        assertThat(seen).hasSize(23).doesNotHaveDuplicates();
        assertThat(new HashSet<>(seen)).isEqualTo(created);
        assertThat(createdAt).isSortedAccordingTo((a, b) -> b.compareTo(a));
    }

    @Test
    void bad_cursor_and_limit_are_400() {
        assertThat(get("/api/v1/shipments?customerId=X&cursor=garbage").status()).isEqualTo(400);
        assertThat(get("/api/v1/shipments?customerId=X&limit=5000").status()).isEqualTo(400);
    }

    @Test
    void late_lists_open_shipments_past_their_promise() {
        JsonNode open = createShipment(uniqueCustomer());
        JsonNode cancelled = createShipment(uniqueCustomer());
        post("/api/v1/shipments/" + cancelled.get("id").asString() + "/cancel", "");
        // The API refuses past promise dates, so backdate directly.
        for (JsonNode s : List.of(open, cancelled)) {
            jdbc.sql("UPDATE shipments SET promised_by = :d WHERE id = :id")
                    .param("d", Date.valueOf(LocalDate.of(2001, 1, 1))).param("id", UUID.fromString(s.get("id").asString())).update();
        }

        Response r = get("/api/v1/shipments/late?limit=200");
        List<String> ids = new ArrayList<>();
        r.body().forEach(s -> ids.add(s.get("id").asString()));
        assertThat(ids).contains(open.get("id").asString()).doesNotContain(cancelled.get("id").asString());
    }

    private long countShipments(String customerId) {
        return jdbc.sql("SELECT count(*) FROM shipments WHERE customer_id = :c").param("c", customerId).query(Long.class).single();
    }
}
