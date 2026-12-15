package dev.shippulse.stream;

import java.time.Instant;
import java.util.UUID;

import dev.shippulse.shipment.ShipmentStatus;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;
import tools.jackson.databind.json.JsonMapper;

/**
 * Publishes status changes with PostgreSQL NOTIFY. Called inside the transaction that changes the status,
 * so listeners hear about it only if, and when, the change commits. Every API instance LISTENs, which
 * drives the live event stream and cache invalidation across instances with no extra infrastructure.
 */
@Component
public class StatusNotifier {

    public static final String CHANNEL = "shipment_status";

    public record StatusChange(UUID shipmentId, String trackingNumber, String customerId, ShipmentStatus status, Instant at) {
    }

    private final JdbcClient jdbc;
    private final JsonMapper json;

    public StatusNotifier(JdbcClient jdbc, JsonMapper json) {
        this.jdbc = jdbc;
        this.json = json;
    }

    public void publish(StatusChange change) {
        jdbc.sql("SELECT pg_notify(:channel, :payload)")
                .param("channel", CHANNEL)
                .param("payload", json.writeValueAsString(change))
                .query((rs, n) -> null)
                .list();
    }
}
