package dev.shippulse.stream;

import io.swagger.v3.oas.annotations.Operation;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

@RestController
public class StreamController {

    private final StatusStreamListener listener;

    public StreamController(StatusStreamListener listener) {
        this.listener = listener;
    }

    @Operation(summary = "Live status changes (Server-Sent Events)", description = "Optionally only for one customer.")
    @GetMapping(path = "/api/v1/stream", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public SseEmitter stream(@RequestParam(required = false) String customerId) {
        return listener.subscribe(customerId);
    }
}
