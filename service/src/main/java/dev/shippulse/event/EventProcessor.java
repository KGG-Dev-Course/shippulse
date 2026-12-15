package dev.shippulse.event;

import java.sql.Timestamp;
import java.time.Clock;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

import dev.shippulse.stream.StatusNotifier;
import dev.shippulse.stream.StatusNotifier.StatusChange;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/**
 * Applies one carrier event. Safe under redelivery, reordering and concurrency:
 * <ul>
 *   <li>the event row is inserted with ON CONFLICT (event_id) DO NOTHING, so a redelivered message is a no-op;</li>
 *   <li>the status update is a single conditional UPDATE (only if this event is newer than the last one
 *       applied), so out-of-order events cannot move a shipment backwards and two workers racing on the
 *       same shipment serialise on the row lock;</li>
 *   <li>an event for a shipment that does not exist yet (it can arrive before the create call commits)
 *       throws, so the message is retried with backoff and lands in the DLQ if it never resolves.</li>
 * </ul>
 */
@Service
public class EventProcessor {

    public enum Outcome { APPLIED, STALE, DUPLICATE }

    public static class UnknownShipmentException extends RuntimeException {
        public UnknownShipmentException(String trackingNumber) {
            super("No shipment with tracking number " + trackingNumber);
        }
    }

    private final JdbcClient jdbc;
    private final StatusNotifier notifier;
    private final Clock clock;

    public EventProcessor(JdbcClient jdbc, StatusNotifier notifier, Clock clock) {
        this.jdbc = jdbc;
        this.notifier = notifier;
        this.clock = clock;
    }

    @Transactional
    public Outcome apply(CarrierEvent e) {
        Instant now = clock.instant();
        Optional<UUID> inserted = jdbc.sql("""
                        INSERT INTO shipment_events (event_id, shipment_id, type, location, occurred_at, received_at, note)
                        SELECT :eventId, s.id, :type, :location, :occurred, :received, :note
                          FROM shipments s
                         WHERE s.tracking_number = :tn
                        ON CONFLICT (event_id) DO NOTHING
                        RETURNING shipment_id""")
                .param("eventId", e.eventId()).param("type", e.type().name()).param("location", e.location())
                .param("occurred", Timestamp.from(e.occurredAt())).param("received", Timestamp.from(now))
                .param("note", e.note()).param("tn", e.trackingNumber())
                .query(UUID.class).optional();

        if (inserted.isEmpty()) {
            boolean seen = jdbc.sql("SELECT EXISTS (SELECT 1 FROM shipment_events WHERE event_id = :id)")
                    .param("id", e.eventId()).query(Boolean.class).single();
            if (seen) return Outcome.DUPLICATE;
            throw new UnknownShipmentException(e.trackingNumber());
        }

        UUID shipmentId = inserted.get();
        Optional<StatusChange> changed = jdbc.sql("""
                        UPDATE shipments
                           SET status = :status, last_event_at = :occurred, updated_at = :now, version = version + 1
                         WHERE id = :id
                           AND status <> 'CANCELLED'
                           AND (last_event_at IS NULL OR last_event_at < :occurred)
                        RETURNING tracking_number, customer_id""")
                .param("status", e.type().resultingStatus().name()).param("occurred", Timestamp.from(e.occurredAt()))
                .param("now", Timestamp.from(now)).param("id", shipmentId)
                .query((rs, n) -> new StatusChange(shipmentId, rs.getString("tracking_number"), rs.getString("customer_id"),
                        e.type().resultingStatus(), e.occurredAt()))
                .optional();

        if (changed.isEmpty()) return Outcome.STALE; // kept in the timeline, status unchanged
        notifier.publish(changed.get());
        return Outcome.APPLIED;
    }
}
