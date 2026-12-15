package dev.shippulse.shipment;

import java.net.URI;
import java.util.List;
import java.util.UUID;

import dev.shippulse.idempotency.IdempotencyService.StoredResponse;
import dev.shippulse.shipment.ShipmentDtos.CreateShipmentRequest;
import dev.shippulse.shipment.ShipmentDtos.EventView;
import dev.shippulse.shipment.ShipmentDtos.Page;
import dev.shippulse.shipment.ShipmentDtos.ShipmentView;
import dev.shippulse.shipment.ShipmentDtos.TrackingView;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.Parameter;
import jakarta.validation.Valid;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/v1")
public class ShipmentController {

    private final ShipmentService service;

    public ShipmentController(ShipmentService service) {
        this.service = service;
    }

    @Operation(summary = "Create a shipment",
            description = "Requires an Idempotency-Key header. Retrying with the same key and body returns the original "
                    + "response (with Idempotent-Replayed: true); the same key with a different body returns 422.")
    @PostMapping(path = "/shipments", consumes = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<String> create(
            @RequestHeader("Idempotency-Key") @NotBlank @Size(max = 100) String idempotencyKey,
            @Valid @RequestBody CreateShipmentRequest request) {
        StoredResponse response = service.create(idempotencyKey, request);
        return ResponseEntity.status(response.status())
                .location(URI.create("/api/v1/shipments/" + response.resourceId()))
                .contentType(MediaType.APPLICATION_JSON)
                .header("Idempotent-Replayed", Boolean.toString(response.replayed()))
                .body(response.body());
    }

    @GetMapping("/shipments/{id}")
    public ShipmentView get(@PathVariable UUID id) {
        return service.get(id);
    }

    @Operation(summary = "List a customer's shipments, newest first",
            description = "Keyset pagination: pass nextCursor from the previous page as cursor.")
    @GetMapping("/shipments")
    public Page<ShipmentView> list(
            @RequestParam @NotBlank String customerId,
            @RequestParam(required = false) ShipmentStatus status,
            @RequestParam(required = false) String cursor,
            @RequestParam(defaultValue = "50") @Min(1) @Max(ShipmentService.MAX_PAGE) int limit) {
        return service.list(customerId, status, cursor, limit);
    }

    @Operation(summary = "Open shipments past their promised date")
    @GetMapping("/shipments/late")
    public List<ShipmentView> late(@RequestParam(defaultValue = "50") @Min(1) @Max(ShipmentService.MAX_PAGE) int limit) {
        return service.late(limit);
    }

    @GetMapping("/shipments/{id}/events")
    public List<EventView> events(@PathVariable UUID id) {
        return service.events(id);
    }

    @Operation(summary = "Cancel a shipment that has not been picked up")
    @PostMapping("/shipments/{id}/cancel")
    public ShipmentView cancel(@PathVariable UUID id) {
        return service.cancel(id);
    }

    @Operation(summary = "Public tracking by tracking number (cached)")
    @GetMapping("/track/{trackingNumber}")
    public TrackingView track(@Parameter(example = "SP4829173056") @PathVariable String trackingNumber) {
        return service.track(trackingNumber.trim().toUpperCase());
    }
}
