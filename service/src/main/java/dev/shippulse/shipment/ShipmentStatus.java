package dev.shippulse.shipment;

import java.util.EnumSet;
import java.util.Set;

public enum ShipmentStatus {
    CREATED,
    PICKED_UP,
    IN_TRANSIT,
    OUT_FOR_DELIVERY,
    DELIVERY_FAILED,
    DELIVERED,
    RETURNED,
    CANCELLED;

    /** No further delivery activity is expected. Mirrors the partial index predicate in V2. */
    public static final Set<ShipmentStatus> CLOSED = EnumSet.of(DELIVERED, RETURNED, CANCELLED);

    public boolean isClosed() {
        return CLOSED.contains(this);
    }
}
