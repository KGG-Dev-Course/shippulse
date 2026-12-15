package dev.shippulse.shipment;

import java.time.Clock;
import java.time.Instant;
import java.time.LocalDate;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.UUID;

import dev.shippulse.idempotency.IdempotencyService;
import dev.shippulse.idempotency.IdempotencyService.StoredResponse;
import dev.shippulse.shipment.ShipmentDtos.CreateShipmentRequest;
import dev.shippulse.shipment.ShipmentDtos.EventView;
import dev.shippulse.shipment.ShipmentDtos.Page;
import dev.shippulse.shipment.ShipmentDtos.ShipmentView;
import dev.shippulse.shipment.ShipmentDtos.TrackingView;
import dev.shippulse.stream.StatusNotifier;
import dev.shippulse.stream.StatusNotifier.StatusChange;
import dev.shippulse.web.ApiErrors.ConflictException;
import dev.shippulse.web.ApiErrors.NotFoundException;
import org.springframework.cache.annotation.Cacheable;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.databind.json.JsonMapper;

@Service
public class ShipmentService {

    public static final int MAX_PAGE = 200;
    private static final int TRACKING_EVENTS = 20;

    private final ShipmentRepository shipments;
    private final IdempotencyService idempotency;
    private final StatusNotifier notifier;
    private final JsonMapper json;
    private final Clock clock;

    public ShipmentService(ShipmentRepository shipments, IdempotencyService idempotency, StatusNotifier notifier,
                           JsonMapper json, Clock clock) {
        this.shipments = shipments;
        this.idempotency = idempotency;
        this.notifier = notifier;
        this.json = json;
        this.clock = clock;
    }

    public StoredResponse create(String idempotencyKey, CreateShipmentRequest request) {
        return idempotency.execute(idempotencyKey, request, () -> {
            Shipment shipment = insertWithUniqueTrackingNumber(request);
            notifier.publish(new StatusChange(shipment.id(), shipment.trackingNumber(), shipment.customerId(),
                    shipment.status(), shipment.createdAt()));
            return new StoredResponse(201, json.writeValueAsString(ShipmentView.of(shipment)), shipment.id(), false);
        });
    }

    private Shipment insertWithUniqueTrackingNumber(CreateShipmentRequest r) {
        Instant now = clock.instant().truncatedTo(ChronoUnit.MICROS); // PostgreSQL timestamp precision
        for (int attempt = 0; attempt < 5; attempt++) {
            Shipment s = new Shipment(UUID.randomUUID(), TrackingNumbers.next(), r.customerId(), r.reference(), r.origin(),
                    r.destination(), r.carrier(), r.serviceLevel(), r.weightKg(), ShipmentStatus.CREATED, r.promisedBy(),
                    null, now, now, 0);
            if (shipments.insertIfTrackingNumberFree(s)) return s;
        }
        throw new DuplicateKeyException("Could not allocate a unique tracking number");
    }

    public ShipmentView get(UUID id) {
        return ShipmentView.of(find(id));
    }

    /** Public tracking. Cached; StatusStreamListener evicts the entry when the status changes. */
    @Cacheable(cacheNames = "tracking", key = "#trackingNumber")
    public TrackingView track(String trackingNumber) {
        if (!TrackingNumbers.isValid(trackingNumber)) {
            throw new NotFoundException("No shipment with tracking number " + trackingNumber);
        }
        Shipment s = shipments.findByTrackingNumber(trackingNumber)
                .orElseThrow(() -> new NotFoundException("No shipment with tracking number " + trackingNumber));
        List<EventView> events = shipments.findEvents(s.id(), TRACKING_EVENTS);
        return new TrackingView(s.trackingNumber(), s.status(), s.origin(), s.destination(), s.carrier(), s.promisedBy(),
                isLate(s), s.lastEventAt(), events);
    }

    public Page<ShipmentView> list(String customerId, ShipmentStatus status, String cursor, int limit) {
        if (limit < 1 || limit > MAX_PAGE) throw new IllegalArgumentException("limit must be between 1 and " + MAX_PAGE);
        PageCursor after = cursor == null || cursor.isBlank() ? null : PageCursor.decode(cursor);
        // Fetch one extra row to know whether there is a next page without a COUNT(*).
        List<Shipment> rows = shipments.findByCustomer(customerId, status, after, limit + 1);
        boolean more = rows.size() > limit;
        List<Shipment> page = more ? rows.subList(0, limit) : rows;
        String next = more ? new PageCursor(page.getLast().createdAt(), page.getLast().id()).encode() : null;
        return new Page<>(page.stream().map(ShipmentView::of).toList(), next);
    }

    public List<ShipmentView> late(int limit) {
        if (limit < 1 || limit > MAX_PAGE) throw new IllegalArgumentException("limit must be between 1 and " + MAX_PAGE);
        return shipments.findLate(LocalDate.now(clock), limit).stream().map(ShipmentView::of).toList();
    }

    public List<EventView> events(UUID id) {
        find(id);
        return shipments.findEvents(id, 500);
    }

    @Transactional
    public ShipmentView cancel(UUID id) {
        Shipment s = find(id);
        Instant now = clock.instant();
        if (!shipments.cancelIfCreated(id, now)) {
            throw new ConflictException("Shipment is %s; only shipments not yet picked up can be cancelled.".formatted(s.status()));
        }
        notifier.publish(new StatusChange(s.id(), s.trackingNumber(), s.customerId(), ShipmentStatus.CANCELLED, now));
        return get(id);
    }

    private Shipment find(UUID id) {
        return shipments.findById(id).orElseThrow(() -> new NotFoundException("Shipment " + id + " not found"));
    }

    private boolean isLate(Shipment s) {
        return !s.status().isClosed() && s.promisedBy().isBefore(LocalDate.now(clock));
    }
}
