package dev.shippulse.shipment;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.util.UUID;

public record Shipment(
        UUID id,
        String trackingNumber,
        String customerId,
        String reference,
        String origin,
        String destination,
        String carrier,
        String serviceLevel,
        BigDecimal weightKg,
        ShipmentStatus status,
        LocalDate promisedBy,
        Instant lastEventAt,
        Instant createdAt,
        Instant updatedAt,
        int version) {
}
