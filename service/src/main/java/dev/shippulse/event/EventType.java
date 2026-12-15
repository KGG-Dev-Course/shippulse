package dev.shippulse.event;

import dev.shippulse.shipment.ShipmentStatus;

/** Carrier scan events and the shipment status each one implies. */
public enum EventType {
    PICKED_UP(ShipmentStatus.PICKED_UP),
    ARRIVED_AT_HUB(ShipmentStatus.IN_TRANSIT),
    DEPARTED_HUB(ShipmentStatus.IN_TRANSIT),
    CUSTOMS_CLEARED(ShipmentStatus.IN_TRANSIT),
    OUT_FOR_DELIVERY(ShipmentStatus.OUT_FOR_DELIVERY),
    DELIVERY_ATTEMPT_FAILED(ShipmentStatus.DELIVERY_FAILED),
    DELIVERED(ShipmentStatus.DELIVERED),
    RETURNED_TO_SENDER(ShipmentStatus.RETURNED);

    private final ShipmentStatus resultingStatus;

    EventType(ShipmentStatus resultingStatus) {
        this.resultingStatus = resultingStatus;
    }

    public ShipmentStatus resultingStatus() {
        return resultingStatus;
    }
}
