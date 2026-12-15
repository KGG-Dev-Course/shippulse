package dev.shippulse.event;

import java.time.Instant;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;

/**
 * A scan event from a carrier. Used as the API input and as the SQS message body.
 * {@code eventId} is the carrier's own id: processing the same event twice has no effect.
 */
public record CarrierEvent(
        @NotBlank @Size(max = 64) @Pattern(regexp = "[A-Za-z0-9._:-]+") String eventId,
        @NotBlank @Size(max = 20) String trackingNumber,
        @NotNull EventType type,
        @Size(max = 80) String location,
        @NotNull Instant occurredAt,
        @Size(max = 200) String note) {
}
