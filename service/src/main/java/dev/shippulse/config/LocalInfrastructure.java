package dev.shippulse.config;

import java.io.IOException;
import java.net.ServerSocket;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;


import com.zaxxer.hikari.HikariDataSource;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import org.elasticmq.rest.sqs.SQSRestServer;
import org.elasticmq.rest.sqs.SQSRestServerBuilder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.jdbc.autoconfigure.DataSourceProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;

/**
 * Local mode: real PostgreSQL binaries and ElasticMQ (an SQS-compatible server) run inside this JVM,
 * so every code path, including the AWS SDK SQS client, runs exactly as in production, without Docker
 * or an AWS account. A second process (e.g. a worker) can connect to the same ports.
 */
@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(name = "shippulse.local.enabled", havingValue = "true")
public class LocalInfrastructure {

    private static final Logger log = LoggerFactory.getLogger(LocalInfrastructure.class);

    @Bean
    LocalServers localServers(ShipPulseProperties properties) throws IOException {
        return LocalServers.start(properties.local());
    }

    /** Points the pool at the embedded server; spring.datasource.hikari.* (pool size, timeouts) still applies. */
    @Bean
    @Primary
    @ConfigurationProperties("spring.datasource.hikari")
    HikariDataSource dataSource(LocalServers servers, DataSourceProperties dataSourceProperties) {
        HikariDataSource ds = dataSourceProperties.initializeDataSourceBuilder().type(HikariDataSource.class).build();
        ds.setJdbcUrl(servers.jdbcUrl());
        ds.setUsername("postgres");
        ds.setPassword("postgres");
        return ds;
    }

    public static final class LocalServers implements AutoCloseable {
        private final EmbeddedPostgres postgres;
        private final SQSRestServer sqs;
        private final int sqsPort;

        private LocalServers(EmbeddedPostgres postgres, SQSRestServer sqs, int sqsPort) {
            this.postgres = postgres;
            this.sqs = sqs;
            this.sqsPort = sqsPort;
        }

        static LocalServers start(ShipPulseProperties.Local config) throws IOException {
            EmbeddedPostgres.Builder pg = EmbeddedPostgres.builder()
                    .setServerConfig("max_connections", "200")
                    .setServerConfig("shared_buffers", "256MB")
                    .setServerConfig("work_mem", "16MB");
            if (config.postgresPort() > 0) pg.setPort(config.postgresPort());
            if (config.dataDir() != null && !config.dataDir().isBlank()) {
                Path dir = Path.of(config.dataDir(), "postgres").toAbsolutePath();
                Files.createDirectories(dir);
                pg.setDataDirectory(dir).setCleanDataDirectory(false);
            }
            EmbeddedPostgres postgres = pg.start();

            int port = config.sqsPort() > 0 ? config.sqsPort() : freePort();
            SQSRestServer sqs = SQSRestServerBuilder.withPort(port).withInterface("localhost").start();
            sqs.waitUntilStarted();

            log.info("Local mode: PostgreSQL on port {}, SQS-compatible server on port {}", postgres.getPort(), port);
            return new LocalServers(postgres, sqs, port);
        }

        public String jdbcUrl() {
            return postgres.getJdbcUrl("postgres", "postgres");
        }

        public URI sqsEndpoint() {
            return URI.create("http://localhost:" + sqsPort);
        }

        @Override
        public void close() throws IOException {
            sqs.stopAndWait();
            postgres.close();
        }

        private static int freePort() throws IOException {
            try (ServerSocket socket = new ServerSocket(0)) {
                return socket.getLocalPort();
            }
        }
    }
}
