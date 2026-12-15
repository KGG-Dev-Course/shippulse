package dev.shippulse;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.Function;

import javax.sql.DataSource;

import dev.shippulse.admin.DemoData;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import org.HdrHistogram.Histogram;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.SingleConnectionDataSource;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Before/after benchmark for the V2 query indexes, on a realistic volume: one million shipments and their
 * event history (~4.5M rows). Measures each hot query on the V1 schema (primary keys and unique constraints
 * only), applies V2, and measures again, then writes docs/benchmarks/sql-tuning.md with latency percentiles
 * and the EXPLAIN plans that explain the difference.
 *
 * <p>Excluded from the normal build. Run with:
 * {@code ./mvnw -pl service test -Dtest=SqlTuningBenchmark -Dtest.excludedGroups= -Dbench.shipments=1000000}
 */
@Tag("benchmark")
class SqlTuningBenchmark {

    private static final int SHIPMENTS = Integer.getInteger("bench.shipments", 1_000_000);
    private static final int CUSTOMERS = Integer.getInteger("bench.customers", 2_000);
    private static final int PAGE = 50;
    private static final int DEEP_OFFSET = 400;
    private static final long MAX_SAMPLES = 400;
    private static final long MAX_NANOS_PER_QUERY = 15_000_000_000L;

    private static final String COLUMNS = """
            id, tracking_number, customer_id, reference, origin, destination, carrier, service_level, weight_kg,
            status, promised_by, last_event_at, created_at, updated_at, version""";

    /** One benchmarked query: SQL plus a parameter generator drawing from real rows. */
    record Probe(String key, String title, String sql, Function<Samples, Map<String, Object>> params) {
    }

    record Samples(List<String> customers, List<UUID> shipmentIds, List<String> trackingNumbers,
                   Map<String, Cursor> deepCursorByCustomer) {
        <T> T pick(List<T> list) {
            return list.get(ThreadLocalRandom.current().nextInt(list.size()));
        }
    }

    record Cursor(java.sql.Timestamp createdAt, UUID id) {
    }

    record Result(long samples, double p50, double p95, double p99, double max, String plan) {
    }

    @Test
    void indexes_before_and_after() throws Exception {
        Path dataDir = Files.createTempDirectory("shippulse-bench");
        try (EmbeddedPostgres pg = EmbeddedPostgres.builder()
                .setServerConfig("shared_buffers", "256MB")
                .setServerConfig("work_mem", "16MB")
                .setServerConfig("max_parallel_workers_per_gather", "2")
                .setDataDirectory(dataDir).setCleanDataDirectory(true)
                .start()) {

            DataSource pooled = pg.getPostgresDatabase();
            migrate(pooled, "1");

            long seedStart = System.nanoTime();
            JdbcClient jdbc = JdbcClient.create(pooled);
            new TransactionTemplate(new DataSourceTransactionManager(pooled))
                    .executeWithoutResult(s -> DemoData.seed(jdbc, SHIPMENTS, CUSTOMERS));
            jdbc.sql("VACUUM ANALYZE shipments").update();
            jdbc.sql("VACUUM ANALYZE shipment_events").update();
            double seedSeconds = (System.nanoTime() - seedStart) / 1e9;

            long shipmentRows = jdbc.sql("SELECT count(*) FROM shipments").query(Long.class).single();
            long eventRows = jdbc.sql("SELECT count(*) FROM shipment_events").query(Long.class).single();
            long lateRows = jdbc.sql("SELECT count(*) FROM shipments WHERE status NOT IN ('DELIVERED','RETURNED','CANCELLED') AND promised_by < current_date")
                    .query(Long.class).single();
            Samples samples = samples(jdbc);
            List<Probe> probes = probes();

            Map<String, Result> before = new LinkedHashMap<>();
            Map<String, Result> after = new LinkedHashMap<>();
            try (SingleConnectionDataSource one = new SingleConnectionDataSource(pooled.getConnection(), true)) {
                JdbcClient c = JdbcClient.create(one);
                for (Probe p : probes) before.put(p.key(), measure(c, p, samples));
            }

            long indexStart = System.nanoTime();
            migrate(pooled, null);
            double indexSeconds = (System.nanoTime() - indexStart) / 1e9;
            jdbc.sql("ANALYZE shipments").update();
            jdbc.sql("ANALYZE shipment_events").update();

            try (SingleConnectionDataSource one = new SingleConnectionDataSource(pooled.getConnection(), true)) {
                JdbcClient c = JdbcClient.create(one);
                for (Probe p : probes) after.put(p.key(), measure(c, p, samples));
            }

            String report = report(probes, before, after, shipmentRows, eventRows, lateRows, seedSeconds, indexSeconds,
                    jdbc.sql("SHOW server_version").query(String.class).single());
            Path out = Path.of("..", "docs", "benchmarks", "sql-tuning.md");
            Files.createDirectories(out.getParent());
            Files.writeString(out, report);
            System.out.println(report);
        } finally {
            deleteQuietly(dataDir);
        }
    }

    private static void migrate(DataSource ds, String target) {
        var config = Flyway.configure().dataSource(ds).locations("classpath:db/migration")
                .configuration(Map.of("flyway.postgresql.transactional.lock", "false"));
        if (target != null) config.target(target);
        config.load().migrate();
    }

    private static List<Probe> probes() {
        String byCustomer = "SELECT " + COLUMNS + " FROM shipments WHERE customer_id = :customer";
        return List.of(
                new Probe("track", "Track by tracking number (unique index in both, control)",
                        "SELECT " + COLUMNS + " FROM shipments WHERE tracking_number = :tn",
                        s -> Map.of("tn", s.pick(s.trackingNumbers()))),
                new Probe("page1", "Customer's shipments, first page (newest 50)",
                        byCustomer + " ORDER BY created_at DESC, id DESC LIMIT " + PAGE,
                        s -> Map.of("customer", s.pick(s.customers()))),
                new Probe("offset", "Customer's shipments, page 9 with OFFSET " + DEEP_OFFSET,
                        byCustomer + " ORDER BY created_at DESC, id DESC LIMIT " + PAGE + " OFFSET " + DEEP_OFFSET,
                        s -> Map.of("customer", s.pick(s.customers()))),
                new Probe("keyset", "Customer's shipments, page 9 with a keyset cursor (what the API does)",
                        byCustomer + " AND (created_at, id) < (:afterCreated, :afterId) ORDER BY created_at DESC, id DESC LIMIT " + PAGE,
                        s -> {
                            String customer = s.pick(s.customers());
                            Cursor cursor = s.deepCursorByCustomer().get(customer);
                            return Map.of("customer", customer, "afterCreated", cursor.createdAt(), "afterId", cursor.id());
                        }),
                new Probe("timeline", "One shipment's event timeline",
                        "SELECT event_id, type, location, occurred_at, received_at, note FROM shipment_events WHERE shipment_id = :id ORDER BY occurred_at DESC LIMIT 100",
                        s -> Map.of("id", s.pick(s.shipmentIds()))),
                new Probe("late", "Late shipments (open, past promised date), oldest first",
                        "SELECT " + COLUMNS + " FROM shipments WHERE status NOT IN ('DELIVERED', 'RETURNED', 'CANCELLED') AND promised_by < :today ORDER BY promised_by LIMIT 100",
                        s -> Map.of("today", LocalDate.now(ZoneOffset.UTC))));
    }

    private static Samples samples(JdbcClient jdbc) {
        List<String> customers = jdbc.sql("SELECT DISTINCT customer_id FROM shipments ORDER BY customer_id LIMIT 300")
                .query(String.class).list();
        List<UUID> ids = new ArrayList<>();
        List<String> tns = new ArrayList<>();
        jdbc.sql("SELECT id, tracking_number FROM shipments TABLESAMPLE SYSTEM (1) LIMIT 2000")
                .query((rs, n) -> {
                    ids.add(rs.getObject(1, UUID.class));
                    tns.add(rs.getString(2));
                    return null;
                }).list();
        Map<String, Cursor> cursors = new LinkedHashMap<>();
        for (String c : customers) {
            jdbc.sql("SELECT created_at, id FROM shipments WHERE customer_id = :c ORDER BY created_at DESC, id DESC OFFSET :o LIMIT 1")
                    .param("c", c).param("o", DEEP_OFFSET - 1)
                    .query((rs, n) -> {
                        cursors.put(c, new Cursor(rs.getTimestamp(1), rs.getObject(2, UUID.class)));
                        return null;
                    }).list();
        }
        List<String> withCursor = customers.stream().filter(cursors::containsKey).toList();
        return new Samples(withCursor, ids, tns, cursors);
    }

    private static Result measure(JdbcClient c, Probe p, Samples s) {
        // Warm up: caches, plan cache, JIT. Then sample until MAX_SAMPLES or the time budget runs out.
        for (int i = 0; i < 5; i++) run(c, p, s);
        Histogram h = new Histogram(3_600_000_000L, 3);
        long budgetEnd = System.nanoTime() + MAX_NANOS_PER_QUERY;
        while (h.getTotalCount() < MAX_SAMPLES && System.nanoTime() < budgetEnd) {
            long t0 = System.nanoTime();
            run(c, p, s);
            h.recordValue((System.nanoTime() - t0) / 1_000);
        }
        String plan = String.join("\n", explain(c, p, s));
        return new Result(h.getTotalCount(), h.getValueAtPercentile(50) / 1000.0, h.getValueAtPercentile(95) / 1000.0,
                h.getValueAtPercentile(99) / 1000.0, h.getMaxValue() / 1000.0, plan);
    }

    private static void run(JdbcClient c, Probe p, Samples s) {
        var spec = c.sql(p.sql());
        for (var e : p.params().apply(s).entrySet()) spec = spec.param(e.getKey(), e.getValue());
        spec.query((rs, n) -> n).list();
    }

    private static List<String> explain(JdbcClient c, Probe p, Samples s) {
        var spec = c.sql("EXPLAIN (ANALYZE, BUFFERS, COSTS OFF, SUMMARY ON) " + p.sql());
        for (var e : p.params().apply(s).entrySet()) spec = spec.param(e.getKey(), e.getValue());
        return spec.query(String.class).list();
    }

    private static String report(List<Probe> probes, Map<String, Result> before, Map<String, Result> after,
                                 long shipments, long events, long late, double seedSeconds, double indexSeconds, String pgVersion) {
        StringBuilder md = new StringBuilder();
        md.append("# SQL tuning: before and after the V2 indexes\n\n");
        md.append("Generated by `SqlTuningBenchmark` on ").append(ZonedDateTime.now(ZoneOffset.UTC).format(DateTimeFormatter.ISO_LOCAL_DATE))
                .append(". Numbers are from one developer machine; treat the ratios, not the absolute values, as the result.\n\n");
        md.append("| Data set | |\n|---|---|\n");
        md.append("| Shipments | ").append(fmt(shipments)).append(" across ").append(fmt(CUSTOMERS)).append(" customers |\n");
        md.append("| Events | ").append(fmt(events)).append(" |\n");
        md.append("| Late shipments | ").append(fmt(late)).append(" |\n");
        md.append("| PostgreSQL | ").append(pgVersion).append(" (embedded, shared_buffers 256MB) |\n");
        md.append("| Seeding | %.0f s |\n".formatted(seedSeconds));
        md.append("| Building the V2 indexes (`CREATE INDEX CONCURRENTLY`) | %.1f s |\n\n".formatted(indexSeconds));
        md.append("Each query ran sequentially on one connection, with random parameters drawn from real rows, after a warm-up. ")
                .append("Up to ").append(MAX_SAMPLES).append(" samples per query; slow queries stop after a 15 s budget. Latency is measured at the JDBC client, in milliseconds.\n\n");

        md.append("## Results\n\n");
        md.append("| Query | Before p50 | p95 | p99 | After p50 | p95 | p99 | p95 speed-up |\n|---|---:|---:|---:|---:|---:|---:|---:|\n");
        for (Probe p : probes) {
            Result b = before.get(p.key()), a = after.get(p.key());
            md.append("| ").append(p.title()).append(" | ")
                    .append(ms(b.p50())).append(" | ").append(ms(b.p95())).append(" | ").append(ms(b.p99())).append(" | ")
                    .append(ms(a.p50())).append(" | ").append(ms(a.p95())).append(" | ").append(ms(a.p99())).append(" | ")
                    .append("%.0f×".formatted(b.p95() / Math.max(a.p95(), 0.001))).append(" |\n");
        }
        Result offsetAfter = after.get("offset"), keysetAfter = after.get("keyset"), offsetBefore = before.get("offset");
        md.append("\n**Deep pages:** with the index, OFFSET still reads and discards the first ").append(DEEP_OFFSET)
                .append(" rows (p95 ").append(ms(offsetAfter.p95())).append(" ms); the keyset cursor seeks straight to page 9 (p95 ")
                .append(ms(keysetAfter.p95())).append(" ms). Before the index both scanned the table (OFFSET p95 ")
                .append(ms(offsetBefore.p95())).append(" ms). The API only offers keyset pagination.\n\n");

        md.append("## What changed (V2__query_indexes.sql)\n\n");
        md.append("| Index | Serves |\n|---|---|\n");
        md.append("| `ix_shipments_customer_created (customer_id, created_at DESC, id DESC)` | Customer lists and keyset pages: an index range scan in sort order that stops after 50 rows, with no sort step. |\n");
        md.append("| `ix_events_shipment_occurred (shipment_id, occurred_at)` | Timelines. PostgreSQL does not index foreign keys automatically, so V1 scanned every event. |\n");
        md.append("| `ix_shipments_open_promised (promised_by) WHERE status NOT IN (closed)` | Late shipments. A partial index holds only open shipments (about 15% of rows), so it is small and already in order. |\n\n");
        md.append("All three are built with `CREATE INDEX CONCURRENTLY`, so applying them to a live table does not block writes.\n\n");

        md.append("## Query plans\n\n");
        for (Probe p : probes) {
            md.append("### ").append(p.title()).append("\n\n```sql\n").append(p.sql()).append("\n```\n\n");
            md.append("<details><summary>Before (V1)</summary>\n\n```\n").append(before.get(p.key()).plan()).append("\n```\n</details>\n\n");
            md.append("<details><summary>After (V2)</summary>\n\n```\n").append(after.get(p.key()).plan()).append("\n```\n</details>\n\n");
        }
        md.append("Reproduce: `./mvnw -pl service test -Dtest=SqlTuningBenchmark -Dtest.excludedGroups=`\n");
        return md.toString();
    }

    private static String ms(double v) {
        return v >= 100 ? "%.0f".formatted(v) : v >= 10 ? "%.1f".formatted(v) : "%.2f".formatted(v);
    }

    private static String fmt(long n) {
        return "%,d".formatted(n);
    }

    private static void deleteQuietly(Path dir) {
        try (var walk = Files.walk(dir)) {
            walk.sorted(java.util.Comparator.reverseOrder()).forEach(p -> p.toFile().delete());
        } catch (IOException ignored) {
        }
    }
}
