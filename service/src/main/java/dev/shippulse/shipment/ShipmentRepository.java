package dev.shippulse.shipment;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.LocalDate;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import dev.shippulse.event.EventType;
import dev.shippulse.shipment.ShipmentDtos.EventView;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

/**
 * All shipment SQL in one place. Each query names the index it relies on (see V2__query_indexes.sql).
 */
@Repository
public class ShipmentRepository {

    private static final String COLUMNS = """
            id, tracking_number, customer_id, reference, origin, destination, carrier, service_level, weight_kg,
            status, promised_by, last_event_at, created_at, updated_at, version""";

    private static final RowMapper<Shipment> SHIPMENT = ShipmentRepository::mapShipment;

    private final JdbcClient jdbc;

    public ShipmentRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    /** Returns false if the tracking number is taken (no exception, so the transaction stays usable). */
    public boolean insertIfTrackingNumberFree(Shipment s) {
        return jdbc.sql("""
                INSERT INTO shipments (id, tracking_number, customer_id, reference, origin, destination, carrier,
                                       service_level, weight_kg, status, promised_by, created_at, updated_at, version)
                VALUES (:id, :tn, :customer, :reference, :origin, :destination, :carrier,
                        :level, :weight, :status, :promised, :created, :updated, 0)
                ON CONFLICT (tracking_number) DO NOTHING
                """)
                .param("id", s.id()).param("tn", s.trackingNumber()).param("customer", s.customerId())
                .param("reference", s.reference()).param("origin", s.origin()).param("destination", s.destination())
                .param("carrier", s.carrier()).param("level", s.serviceLevel()).param("weight", s.weightKg())
                .param("status", s.status().name()).param("promised", s.promisedBy())
                .param("created", Timestamp.from(s.createdAt())).param("updated", Timestamp.from(s.updatedAt()))
                .update() == 1;
    }

    public Optional<Shipment> findById(UUID id) {
        return jdbc.sql("SELECT " + COLUMNS + " FROM shipments WHERE id = :id").param("id", id).query(SHIPMENT).optional();
    }

    /** Unique index on tracking_number. */
    public Optional<Shipment> findByTrackingNumber(String trackingNumber) {
        return jdbc.sql("SELECT " + COLUMNS + " FROM shipments WHERE tracking_number = :tn")
                .param("tn", trackingNumber).query(SHIPMENT).optional();
    }

    /**
     * Newest first, keyset-paginated. Uses ix_shipments_customer_created: an index range scan that stops
     * after {@code limit} rows, however deep the page.
     */
    public List<Shipment> findByCustomer(String customerId, ShipmentStatus status, PageCursor after, int limit) {
        StringBuilder sql = new StringBuilder("SELECT " + COLUMNS + " FROM shipments WHERE customer_id = :customer");
        if (status != null) sql.append(" AND status = :status");
        if (after != null) sql.append(" AND (created_at, id) < (:afterCreated, :afterId)");
        sql.append(" ORDER BY created_at DESC, id DESC LIMIT :limit");

        JdbcClient.StatementSpec spec = jdbc.sql(sql.toString()).param("customer", customerId).param("limit", limit);
        if (status != null) spec = spec.param("status", status.name());
        if (after != null) spec = spec.param("afterCreated", Timestamp.from(after.createdAt())).param("afterId", after.id());
        return spec.query(SHIPMENT).list();
    }

    /** Open shipments past their promised date, oldest promise first. Uses the partial index ix_shipments_open_promised. */
    public List<Shipment> findLate(LocalDate today, int limit) {
        return jdbc.sql("SELECT " + COLUMNS + """
                         FROM shipments
                        WHERE status NOT IN ('DELIVERED', 'RETURNED', 'CANCELLED')
                          AND promised_by < :today
                        ORDER BY promised_by
                        LIMIT :limit""")
                .param("today", today).param("limit", limit).query(SHIPMENT).list();
    }

    /** Timeline for one shipment. Uses ix_events_shipment_occurred. */
    public List<EventView> findEvents(UUID shipmentId, int limit) {
        return jdbc.sql("""
                        SELECT event_id, type, location, occurred_at, received_at, note
                          FROM shipment_events
                         WHERE shipment_id = :id
                         ORDER BY occurred_at DESC
                         LIMIT :limit""")
                .param("id", shipmentId).param("limit", limit)
                .query((rs, n) -> new EventView(rs.getString("event_id"), EventType.valueOf(rs.getString("type")),
                        rs.getString("location"), instant(rs, "occurred_at"), instant(rs, "received_at"), rs.getString("note")))
                .list();
    }

    /** Cancels only if nothing has happened yet; returns false if the shipment had already moved. */
    public boolean cancelIfCreated(UUID id, Instant now) {
        return jdbc.sql("""
                        UPDATE shipments SET status = 'CANCELLED', updated_at = :now, version = version + 1
                         WHERE id = :id AND status = 'CREATED'""")
                .param("id", id).param("now", Timestamp.from(now)).update() == 1;
    }

    private static Shipment mapShipment(ResultSet rs, int rowNum) throws SQLException {
        return new Shipment(
                rs.getObject("id", UUID.class),
                rs.getString("tracking_number"),
                rs.getString("customer_id"),
                rs.getString("reference"),
                rs.getString("origin"),
                rs.getString("destination"),
                rs.getString("carrier"),
                rs.getString("service_level"),
                rs.getBigDecimal("weight_kg"),
                ShipmentStatus.valueOf(rs.getString("status")),
                rs.getObject("promised_by", LocalDate.class),
                instant(rs, "last_event_at"),
                instant(rs, "created_at"),
                instant(rs, "updated_at"),
                rs.getInt("version"));
    }

    static Instant instant(ResultSet rs, String column) throws SQLException {
        Timestamp ts = rs.getTimestamp(column);
        return ts == null ? null : ts.toInstant();
    }
}
