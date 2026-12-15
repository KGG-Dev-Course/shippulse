package dev.shippulse.shipment;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.util.List;
import java.util.UUID;

import dev.shippulse.event.EventType;
import jakarta.validation.constraints.DecimalMax;
import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.FutureOrPresent;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;

public final class ShipmentDtos {

    private ShipmentDtos() {
    }

    public record CreateShipmentRequest(
            @NotBlank @Size(max = 40) @Pattern(regexp = "[A-Za-z0-9_-]+") String customerId,
            @Size(max = 64) String reference,
            @NotBlank @Size(max = 80) String origin,
            @NotBlank @Size(max = 80) String destination,
            @NotBlank @Size(max = 20) String carrier,
            @NotBlank @Pattern(regexp = "STANDARD|EXPRESS|OVERNIGHT") String serviceLevel,
            @NotNull @DecimalMin("0.01") @DecimalMax("99999.99") BigDecimal weightKg,
            @NotNull @FutureOrPresent LocalDate promisedBy) {
    }

    public record ShipmentView(
            UUID id, String trackingNumber, String customerId, String reference, String origin, String destination,
            String carrier, String serviceLevel, BigDecimal weightKg, ShipmentStatus status, LocalDate promisedBy,
            Instant lastEventAt, Instant createdAt, Instant updatedAt) {

        public static ShipmentView of(Shipment s) {
            return new ShipmentView(s.id(), s.trackingNumber(), s.customerId(), s.reference(), s.origin(), s.destination(),
                    s.carrier(), s.serviceLevel(), s.weightKg(), s.status(), s.promisedBy(), s.lastEventAt(),
                    s.createdAt(), s.updatedAt());
        }
    }

    public record EventView(String eventId, EventType type, String location, Instant occurredAt, Instant receivedAt, String note) {
    }

    /** Public tracking page: no customer data. Cached, and evicted when the status changes. */
    public record TrackingView(
            String trackingNumber, ShipmentStatus status, String origin, String destination, String carrier,
            LocalDate promisedBy, boolean late, Instant lastEventAt, List<EventView> events) {
    }

    public record Page<T>(List<T> items, String nextCursor) {
    }
}
