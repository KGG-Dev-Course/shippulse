package dev.shippulse.stream;

import java.io.IOException;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArraySet;

import javax.sql.DataSource;

import dev.shippulse.config.ShipPulseProperties;
import dev.shippulse.stream.StatusNotifier.StatusChange;
import io.micrometer.core.instrument.MeterRegistry;
import org.postgresql.PGConnection;
import org.postgresql.PGNotification;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.cache.Cache;
import org.springframework.cache.CacheManager;
import org.springframework.context.SmartLifecycle;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;
import tools.jackson.databind.json.JsonMapper;

/**
 * LISTENs for status changes on a dedicated connection, then (1) evicts the tracking cache entry and
 * (2) pushes the change to connected Server-Sent Events clients. Reconnects if the connection drops.
 */
@Component
public class StatusStreamListener implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(StatusStreamListener.class);

    private record Subscriber(SseEmitter emitter, String customerId) {
    }

    private final DataSource dataSource;
    private final JsonMapper json;
    private final CacheManager caches;
    private final ShipPulseProperties properties;
    private final Set<Subscriber> subscribers = new CopyOnWriteArraySet<>();
    private volatile boolean running;
    private Thread thread;

    public StatusStreamListener(DataSource dataSource, JsonMapper json, CacheManager caches, ShipPulseProperties properties,
                                MeterRegistry meters) {
        this.dataSource = dataSource;
        this.json = json;
        this.caches = caches;
        this.properties = properties;
        meters.gauge("shippulse.stream.subscribers", subscribers, Set::size);
    }

    public SseEmitter subscribe(String customerId) {
        SseEmitter emitter = new SseEmitter(Duration.ofMinutes(30).toMillis());
        Subscriber s = new Subscriber(emitter, customerId);
        subscribers.add(s);
        emitter.onCompletion(() -> subscribers.remove(s));
        emitter.onTimeout(() -> subscribers.remove(s));
        emitter.onError(e -> subscribers.remove(s));
        try {
            emitter.send(SseEmitter.event().comment("subscribed"));
        } catch (IOException e) {
            subscribers.remove(s);
        }
        return emitter;
    }

    @Override
    public void start() {
        if (!properties.servesApi()) return;
        running = true;
        thread = Thread.ofVirtual().name("pg-listen").start(this::listenLoop);
    }

    @Override
    public void stop() {
        running = false;
        if (thread != null) thread.interrupt();
        subscribers.forEach(s -> s.emitter().complete());
        subscribers.clear();
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    private void listenLoop() {
        while (running) {
            try (Connection connection = dataSource.getConnection()) {
                try (Statement st = connection.createStatement()) {
                    st.execute("LISTEN " + StatusNotifier.CHANNEL);
                }
                connection.setAutoCommit(true);
                PGConnection pg = connection.unwrap(PGConnection.class);
                log.info("Listening for status changes");
                while (running) {
                    PGNotification[] notifications = pg.getNotifications(5_000);
                    if (notifications == null) continue;
                    for (PGNotification n : notifications) dispatch(n.getParameter());
                }
            } catch (SQLException e) {
                if (!running) return;
                log.warn("Status listener connection lost, reconnecting in 2s: {}", e.getMessage());
                try {
                    Thread.sleep(2_000);
                } catch (InterruptedException ie) {
                    return;
                }
            }
        }
    }

    void dispatch(String payload) {
        StatusChange change;
        try {
            change = json.readValue(payload, StatusChange.class);
        } catch (RuntimeException e) {
            log.warn("Ignoring malformed notification: {}", payload);
            return;
        }
        Cache tracking = caches.getCache("tracking");
        if (tracking != null) tracking.evict(change.trackingNumber());

        for (Subscriber s : subscribers) {
            if (s.customerId() != null && !Objects.equals(s.customerId(), change.customerId())) continue;
            try {
                s.emitter().send(SseEmitter.event().name("status").id(change.shipmentId() + ":" + change.at().toEpochMilli())
                        .data(change, MediaType.APPLICATION_JSON));
            } catch (IOException | IllegalStateException e) {
                subscribers.remove(s);
            }
        }
    }
}
