package dev.shippulse.config;

import java.net.URI;
import java.time.Duration;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

@ConfigurationProperties("shippulse")
public record ShipPulseProperties(
        @DefaultValue("all") Role role,
        @DefaultValue Queue queue,
        @DefaultValue Worker worker,
        @DefaultValue Local local) {

    public enum Role { ALL, API, WORKER }

    public boolean runsWorker() {
        return role == Role.ALL || role == Role.WORKER;
    }

    public boolean servesApi() {
        return role == Role.ALL || role == Role.API;
    }

    public record Queue(
            @DefaultValue("shippulse-events") String eventsQueue,
            @DefaultValue("shippulse-events-dlq") String deadLetterQueue,
            URI endpoint,
            @DefaultValue("us-east-1") String region,
            @DefaultValue("false") boolean createIfMissing,
            @DefaultValue("5") int maxReceiveCount,
            @DefaultValue("2s") Duration baseBackoff,
            @DefaultValue("5m") Duration maxBackoff) {

        /** Exponential backoff for the given attempt (1-based), capped. */
        public Duration backoffFor(int attempt) {
            long millis = baseBackoff.toMillis() * (1L << Math.min(Math.max(attempt - 1, 0), 20));
            return Duration.ofMillis(Math.min(millis, maxBackoff.toMillis()));
        }
    }

    public record Worker(
            @DefaultValue("4") int pollers,
            @DefaultValue("10s") Duration waitTime) {
    }

    public record Local(
            @DefaultValue("false") boolean enabled,
            @DefaultValue("0") int postgresPort,
            @DefaultValue("0") int sqsPort,
            String dataDir) {
    }
}
