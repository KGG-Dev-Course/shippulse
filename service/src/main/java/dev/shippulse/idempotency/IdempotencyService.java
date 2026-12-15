package dev.shippulse.idempotency;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.sql.Timestamp;
import java.time.Clock;
import java.time.Duration;
import java.util.HexFormat;
import java.util.UUID;
import java.util.function.Supplier;

import dev.shippulse.web.ApiErrors.ConflictException;
import dev.shippulse.web.ApiErrors.IdempotencyKeyReusedException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.databind.json.JsonMapper;

/**
 * Makes POST requests safe to retry. The first request with a key runs and its response is stored in the
 * same transaction as its effect; later requests with the same key and body get the stored response back.
 *
 * <p>Concurrency: two simultaneous requests with one key both try to INSERT the key. PostgreSQL makes the
 * second wait on the unique index until the first commits, then reports a conflict, so the second replays
 * the first's response instead of creating a duplicate. If the first fails, its key insert rolls back too
 * and the client can simply retry.
 */
@Service
public class IdempotencyService {

    private static final Logger log = LoggerFactory.getLogger(IdempotencyService.class);
    static final Duration RETENTION = Duration.ofHours(24);

    private final JdbcClient jdbc;
    private final TransactionTemplate tx;
    private final JsonMapper json;
    private final Clock clock;

    public IdempotencyService(JdbcClient jdbc, TransactionTemplate tx, JsonMapper json, Clock clock) {
        this.jdbc = jdbc;
        this.tx = tx;
        this.json = json;
        this.clock = clock;
    }

    public record StoredResponse(int status, String body, UUID resourceId, boolean replayed) {
    }

    public StoredResponse execute(String key, Object request, Supplier<StoredResponse> action) {
        String hash = hash(request);
        return tx.execute(status -> {
            int inserted = jdbc.sql("""
                            INSERT INTO idempotency_keys (idempotency_key, request_hash, created_at)
                            VALUES (:key, :hash, :now)
                            ON CONFLICT (idempotency_key) DO NOTHING""")
                    .param("key", key).param("hash", hash).param("now", Timestamp.from(clock.instant()))
                    .update();
            if (inserted == 1) {
                StoredResponse response = action.get();
                jdbc.sql("""
                                UPDATE idempotency_keys SET status_code = :status, response_body = :body, resource_id = :rid
                                 WHERE idempotency_key = :key""")
                        .param("status", response.status()).param("body", response.body())
                        .param("rid", response.resourceId()).param("key", key)
                        .update();
                return response;
            }
            return jdbc.sql("SELECT request_hash, status_code, response_body, resource_id FROM idempotency_keys WHERE idempotency_key = :key")
                    .param("key", key)
                    .query((rs, n) -> {
                        if (!hash.equals(rs.getString("request_hash"))) {
                            throw new IdempotencyKeyReusedException(key);
                        }
                        if (rs.getObject("status_code") == null) {
                            throw new ConflictException("A request with this Idempotency-Key is still being processed.");
                        }
                        return new StoredResponse(rs.getInt("status_code"), rs.getString("response_body"),
                                rs.getObject("resource_id", UUID.class), true);
                    })
                    .single();
        });
    }

    /** Keys only need to outlive client retries; purge daily-old ones every 10 minutes. */
    @Scheduled(fixedDelayString = "PT10M", initialDelayString = "PT1M")
    public void purgeExpired() {
        int purged = jdbc.sql("DELETE FROM idempotency_keys WHERE created_at < :cutoff")
                .param("cutoff", Timestamp.from(clock.instant().minus(RETENTION))).update();
        if (purged > 0) log.info("Purged {} expired idempotency keys", purged);
    }

    String hash(Object request) {
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256").digest(json.writeValueAsString(request).getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(digest);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }
}
