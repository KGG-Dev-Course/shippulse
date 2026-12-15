package dev.shippulse;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.LocalDate;
import java.util.Map;
import java.util.UUID;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * Boots the whole service in local mode: real PostgreSQL 18 and an SQS-compatible server inside the test
 * JVM, the real AWS SDK client, the real worker. One context is shared by all integration test classes;
 * tests isolate their data with unique customer ids and tracking numbers.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {
        "shippulse.local.enabled=true",
        "shippulse.queue.create-if-missing=true",
        "shippulse.queue.max-receive-count=3",
        "shippulse.queue.base-backoff=1s",
        "shippulse.worker.wait-time=1s",
        "shippulse.worker.pollers=2",
})
public abstract class IntegrationTest {

    private static final HttpClient HTTP = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();

    @Value("${local.server.port}")
    protected int port;

    @Autowired
    protected JsonMapper json;

    protected record Response(int status, HttpResponse<String> raw, JsonNode body) {
        String header(String name) {
            return raw.headers().firstValue(name).orElse(null);
        }
    }

    protected URI uri(String path) {
        return URI.create("http://localhost:" + port + path);
    }

    protected Response get(String path) {
        return send(HttpRequest.newBuilder(uri(path)).GET().build());
    }

    protected Response post(String path, Object body, Map<String, String> headers) {
        HttpRequest.Builder b = HttpRequest.newBuilder(uri(path))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body instanceof String s ? s : json.writeValueAsString(body)));
        headers.forEach(b::header);
        return send(b.build());
    }

    protected Response post(String path, Object body) {
        return post(path, body, Map.of());
    }

    private Response send(HttpRequest request) {
        try {
            HttpResponse<String> r = HTTP.send(request, HttpResponse.BodyHandlers.ofString());
            JsonNode node = r.body() == null || r.body().isBlank() ? null : json.readTree(r.body());
            return new Response(r.statusCode(), r, node);
        } catch (IOException e) {
            throw new IllegalStateException(e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    protected static Map<String, Object> shipmentRequest(String customerId) {
        return Map.of(
                "customerId", customerId,
                "reference", "PO-" + UUID.randomUUID().toString().substring(0, 8),
                "origin", "Chicago, IL",
                "destination", "Seattle, WA",
                "carrier", "NORTHLINE",
                "serviceLevel", "EXPRESS",
                "weightKg", 2.5,
                "promisedBy", LocalDate.now().plusDays(5).toString());
    }

    /** Creates a shipment and returns its JSON. */
    protected JsonNode createShipment(String customerId) {
        Response r = post("/api/v1/shipments", shipmentRequest(customerId), Map.of("Idempotency-Key", UUID.randomUUID().toString()));
        if (r.status() != 201) throw new AssertionError("create failed: " + r.raw().body());
        return r.body();
    }

    protected static String uniqueCustomer() {
        return "T-" + UUID.randomUUID().toString().substring(0, 12);
    }
}
