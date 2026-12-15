package dev.shippulse.event;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;

import dev.shippulse.queue.EventPublisher;
import io.swagger.v3.oas.annotations.Operation;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.Size;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/v1/events")
public class EventController {

    static final Duration MAX_CLOCK_SKEW = Duration.ofMinutes(5);

    public record EventBatch(@NotEmpty @Size(max = 500) List<@Valid CarrierEvent> events) {
    }

    private final EventPublisher publisher;
    private final Clock clock;

    public EventController(EventPublisher publisher, Clock clock) {
        this.publisher = publisher;
        this.clock = clock;
    }

    @Operation(summary = "Ingest carrier scan events (asynchronous)",
            description = "Validates and queues up to 500 events, then returns 202. A worker applies them: duplicates "
                    + "(same eventId) are ignored and out-of-order events never move a shipment backwards.")
    @PostMapping
    @ResponseStatus(HttpStatus.ACCEPTED)
    public Map<String, Integer> ingest(@Valid @RequestBody EventBatch batch) {
        Instant latest = clock.instant().plus(MAX_CLOCK_SKEW);
        for (CarrierEvent e : batch.events()) {
            if (e.occurredAt().isAfter(latest)) {
                throw new IllegalArgumentException("Event %s occurredAt is in the future".formatted(e.eventId()));
            }
        }
        publisher.publish(batch.events());
        return Map.of("accepted", batch.events().size());
    }
}
