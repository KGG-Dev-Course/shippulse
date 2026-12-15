package dev.shippulse.loadtest;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.LockSupport;

import org.HdrHistogram.Histogram;
import org.HdrHistogram.Recorder;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

/**
 * Open-model load generator for ShipPulse.
 *
 * <p>Requests start at a constant arrival rate whether or not earlier ones have finished, as real traffic does.
 * Latency is measured from each request's <em>scheduled</em> start, so when the server falls behind the queueing
 * shows up in the percentiles instead of being hidden (no coordinated omission).
 *
 * <pre>
 * run:     java -jar shippulse-loadtest.jar run --base-url http://localhost:8200 --rate 200 --duration 60s --label after --out after.json
 * compare: java -jar shippulse-loadtest.jar compare before.json after.json --out docs/benchmarks/load-test.md
 * </pre>
 */
public final class LoadTest {

    private static final JsonMapper JSON = JsonMapper.builder().build();
    private static final long SPIN_NANOS = 20_000_000; // Windows timer slack is ~15 ms; spin through it

    /** The traffic mix: what a carrier-integration service sees on a normal day. Weights sum to 100. */
    enum Op {
        TRACK("GET /track/{trackingNumber}", 55),
        EVENTS("POST /events (batch of 1-5)", 20),
        LIST("GET /shipments?customerId= (page of 50)", 10),
        TIMELINE("GET /shipments/{id}/events", 10),
        CREATE("POST /shipments (Idempotency-Key)", 5);

        final String label;
        final int weight;

        Op(String label, int weight) {
            this.label = label;
            this.weight = weight;
        }

        static Op pick() {
            int r = ThreadLocalRandom.current().nextInt(100);
            for (Op op : values()) {
                if ((r -= op.weight) < 0) return op;
            }
            return TRACK;
        }
    }

    record Target(String id, String trackingNumber) {
    }

    public static void main(String[] args) throws Exception {
        if (args.length > 0 && args[0].equals("compare")) {
            compare(args);
        } else {
            run(args);
        }
    }

    // ---------------------------------------------------------------- run

    private static void run(String[] args) throws Exception {
        Map<String, String> opt = options(args);
        String base = opt.getOrDefault("base-url", "http://localhost:8200").replaceAll("/$", "");
        int rate = Integer.parseInt(opt.getOrDefault("rate", "200"));
        Duration duration = parseDuration(opt.getOrDefault("duration", "60s"));
        Duration warmup = parseDuration(opt.getOrDefault("warmup", "10s"));
        int customers = Integer.parseInt(opt.getOrDefault("customers", "200"));
        String label = opt.getOrDefault("label", "run");
        Path out = Path.of(opt.getOrDefault("out", label + ".json"));
        int maxInFlight = Integer.parseInt(opt.getOrDefault("max-in-flight", "4000"));

        HttpClient http = HttpClient.newBuilder()
                .executor(Executors.newVirtualThreadPerTaskExecutor())
                .connectTimeout(Duration.ofSeconds(5))
                .version(HttpClient.Version.HTTP_1_1)
                .build();

        System.out.printf("Discovering seeded shipments from %s ...%n", base);
        List<String> customerIds = new ArrayList<>();
        for (int i = 1; i <= customers; i++) customerIds.add("CUST-%05d".formatted(i));
        List<Target> all = discover(http, base, customerIds, null);
        List<Target> open = discover(http, base, customerIds.subList(0, Math.min(60, customerIds.size())), "IN_TRANSIT");
        if (all.isEmpty() || open.isEmpty()) {
            throw new IllegalStateException("No seeded shipments found. Seed first: POST " + base + "/api/v1/admin/seed");
        }
        System.out.printf("Found %,d shipments (%,d in transit). Warm-up %ds, then %d req/s for %ds.%n",
                all.size(), open.size(), warmup.toSeconds(), rate, duration.toSeconds());

        Map<String, Object> before = metrics(http, base);

        Map<Op, Recorder> recorders = new LinkedHashMap<>();
        for (Op op : Op.values()) recorders.put(op, new Recorder(3));
        Map<String, AtomicLong> statuses = new ConcurrentHashMap<>();
        AtomicLong dropped = new AtomicLong();
        AtomicLong eventsSent = new AtomicLong();
        Recorder service = new Recorder(3);
        Recorder lateness = new Recorder(3);

        Semaphore inFlight = new Semaphore(maxInFlight);
        var exec = Executors.newVirtualThreadPerTaskExecutor();
        long intervalNanos = 1_000_000_000L / rate;
        long start = System.nanoTime();
        long warmupEnd = start + warmup.toNanos();
        long end = warmupEnd + duration.toNanos();

        long n = 0;
        while (true) {
            long scheduled = start + n * intervalNanos;
            if (scheduled >= end) break;
            // Park until shortly before the slot, then spin: on Windows parkNanos alone can overshoot by
            // several milliseconds, which would be charged to the server as latency.
            long wait = scheduled - System.nanoTime();
            if (wait > SPIN_NANOS) LockSupport.parkNanos(wait - SPIN_NANOS);
            while (System.nanoTime() < scheduled) Thread.onSpinWait();
            n++;
            boolean measured = scheduled >= warmupEnd;
            if (!inFlight.tryAcquire()) {
                if (measured) dropped.incrementAndGet();
                continue;
            }
            Op op = Op.pick();
            exec.submit(() -> {
                long sent = System.nanoTime();
                String outcome;
                try {
                    outcome = String.valueOf(call(http, base, op, all, open, customerIds, eventsSent, measured));
                } catch (Exception e) {
                    outcome = e.getClass().getSimpleName();
                }
                try {
                    // Every request counts, failures and timeouts included, at the time it took to fail.
                    long done = System.nanoTime();
                    if (measured) {
                        recorders.get(op).recordValue(Math.max(1, (done - scheduled) / 1_000));
                        service.recordValue(Math.max(1, (done - sent) / 1_000));
                        lateness.recordValue(Math.max(0, (sent - scheduled) / 1_000));
                        statuses.computeIfAbsent(op.name() + " " + outcome, k -> new AtomicLong()).incrementAndGet();
                    }
                } finally {
                    inFlight.release();
                }
            });
        }
        double offeredSeconds = (end - warmupEnd) / 1e9;
        System.out.println("Schedule complete; waiting for in-flight requests ...");
        exec.shutdown();
        exec.awaitTermination(2, TimeUnit.MINUTES);

        // Let the worker drain the queue before reading its metrics.
        Thread.sleep(5_000);
        Map<String, Object> after = metrics(http, base);

        ObjectNode result = JSON.createObjectNode();
        result.put("label", label);
        result.put("baseUrl", base);
        result.put("ratePerSecond", rate);
        result.put("durationSeconds", offeredSeconds);
        result.put("startedAt", Instant.now().toString());
        result.put("dropped", dropped.get());
        result.put("eventsSent", eventsSent.get());
        Histogram total = new Histogram(3);
        ObjectNode ops = result.putObject("operations");
        for (var e : recorders.entrySet()) {
            Histogram h = e.getValue().getIntervalHistogram();
            total.add(h);
            ops.set(e.getKey().name(), summary(h, e.getKey().label));
        }
        result.set("overall", summary(total, "All requests"));
        result.set("serviceTime", summary(service.getIntervalHistogram(), "Server time (from send, excludes client scheduling)"));
        result.set("clientLateness", summary(lateness.getIntervalHistogram(), "Send delay behind schedule (generator health)"));
        ObjectNode st = result.putObject("statuses");
        statuses.entrySet().stream().sorted(Map.Entry.comparingByKey()).forEach(e -> st.put(e.getKey(), e.getValue().get()));
        ObjectNode worker = result.putObject("worker");
        worker.put("eventsProcessed", diff(after, before, "processed"));
        worker.put("lagMeanMs", lagMean(after, before));
        worker.put("lagMaxMs", ((Number) after.getOrDefault("lagMaxMs", 0)).doubleValue());

        Files.writeString(out, JSON.writerWithDefaultPrettyPrinter().writeValueAsString(result));
        System.out.println(JSON.writerWithDefaultPrettyPrinter().writeValueAsString(result.get("overall")));
        System.out.println("Wrote " + out.toAbsolutePath());
    }

    private static int call(HttpClient http, String base, Op op, List<Target> all, List<Target> open,
                            List<String> customers, AtomicLong eventsSent, boolean measured) throws Exception {
        ThreadLocalRandom rnd = ThreadLocalRandom.current();
        HttpRequest.Builder req;
        switch (op) {
            case TRACK -> req = get(base + "/api/v1/track/" + all.get(rnd.nextInt(all.size())).trackingNumber());
            case LIST -> req = get(base + "/api/v1/shipments?limit=50&customerId=" + customers.get(rnd.nextInt(customers.size())));
            case TIMELINE -> req = get(base + "/api/v1/shipments/" + all.get(rnd.nextInt(all.size())).id() + "/events");
            case CREATE -> {
                ObjectNode body = JSON.createObjectNode()
                        .put("customerId", customers.get(rnd.nextInt(customers.size())))
                        .put("reference", "LT-" + rnd.nextInt(1_000_000))
                        .put("origin", "Columbus, OH").put("destination", "Austin, TX").put("carrier", "UPS")
                        .put("serviceLevel", "EXPRESS").put("weightKg", 2.5)
                        .put("promisedBy", LocalDate.now().plusDays(3).toString());
                req = post(base + "/api/v1/shipments", body).header("Idempotency-Key", UUID.randomUUID().toString());
            }
            case EVENTS -> {
                int size = 1 + rnd.nextInt(5);
                ObjectNode body = JSON.createObjectNode();
                var events = body.putArray("events");
                String[] types = {"ARRIVED_AT_HUB", "DEPARTED_HUB", "CUSTOMS_CLEARED"};
                for (int i = 0; i < size; i++) {
                    events.addObject()
                            .put("eventId", "lt-" + UUID.randomUUID())
                            .put("trackingNumber", open.get(rnd.nextInt(open.size())).trackingNumber())
                            .put("type", types[rnd.nextInt(types.length)])
                            .put("location", "Memphis Hub, TN")
                            .put("occurredAt", Instant.now().minusSeconds(rnd.nextInt(60)).toString());
                }
                if (measured) eventsSent.addAndGet(size);
                req = post(base + "/api/v1/events", body);
            }
            default -> throw new IllegalStateException();
        }
        return http.send(req.timeout(Duration.ofSeconds(30)).build(), HttpResponse.BodyHandlers.discarding()).statusCode();
    }

    private static HttpRequest.Builder get(String url) {
        return HttpRequest.newBuilder(URI.create(url)).GET();
    }

    private static HttpRequest.Builder post(String url, JsonNode body) {
        return HttpRequest.newBuilder(URI.create(url)).header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(JSON.writeValueAsString(body)));
    }

    /** Collects shipment ids and tracking numbers through the public list endpoint. */
    private static List<Target> discover(HttpClient http, String base, List<String> customers, String status) throws Exception {
        List<Target> out = new ArrayList<>();
        for (String c : customers) {
            String url = base + "/api/v1/shipments?limit=200&customerId=" + c + (status == null ? "" : "&status=" + status);
            HttpResponse<String> r = http.send(get(url).timeout(Duration.ofSeconds(60)).build(), HttpResponse.BodyHandlers.ofString());
            if (r.statusCode() != 200) throw new IllegalStateException("GET " + url + " -> " + r.statusCode());
            for (JsonNode s : JSON.readTree(r.body()).get("items")) {
                out.add(new Target(s.get("id").asString(), s.get("trackingNumber").asString()));
            }
        }
        return out;
    }

    /** Worker counters from the actuator: events processed and queue lag (send to processed). */
    private static Map<String, Object> metrics(HttpClient http, String base) {
        Map<String, Object> m = new LinkedHashMap<>();
        try {
            JsonNode processed = actuator(http, base, "shippulse.events.process");
            JsonNode lag = actuator(http, base, "shippulse.events.lag");
            m.put("processed", stat(processed, "COUNT"));
            m.put("lagCount", stat(lag, "COUNT"));
            m.put("lagTotalMs", stat(lag, "TOTAL_TIME") * 1000);
            m.put("lagMaxMs", stat(lag, "MAX") * 1000);
        } catch (Exception e) {
            System.out.println("Worker metrics unavailable: " + e.getMessage());
        }
        return m;
    }

    private static JsonNode actuator(HttpClient http, String base, String name) throws IOException, InterruptedException {
        HttpResponse<String> r = http.send(get(base + "/actuator/metrics/" + name).build(), HttpResponse.BodyHandlers.ofString());
        if (r.statusCode() != 200) return JSON.createObjectNode();
        return JSON.readTree(r.body());
    }

    private static double stat(JsonNode metric, String statistic) {
        JsonNode measurements = metric.get("measurements");
        if (measurements == null) return 0;
        for (JsonNode m : measurements) {
            if (statistic.equals(m.get("statistic").asString())) return m.get("value").asDouble();
        }
        return 0;
    }

    private static long diff(Map<String, Object> after, Map<String, Object> before, String key) {
        return Math.round(((Number) after.getOrDefault(key, 0)).doubleValue() - ((Number) before.getOrDefault(key, 0)).doubleValue());
    }

    private static double lagMean(Map<String, Object> after, Map<String, Object> before) {
        double count = ((Number) after.getOrDefault("lagCount", 0)).doubleValue() - ((Number) before.getOrDefault("lagCount", 0)).doubleValue();
        double total = ((Number) after.getOrDefault("lagTotalMs", 0)).doubleValue() - ((Number) before.getOrDefault("lagTotalMs", 0)).doubleValue();
        return count == 0 ? 0 : total / count;
    }

    private static ObjectNode summary(Histogram h, String label) {
        ObjectNode n = JSON.createObjectNode();
        n.put("label", label);
        n.put("count", h.getTotalCount());
        n.put("p50", h.getValueAtPercentile(50) / 1000.0);
        n.put("p95", h.getValueAtPercentile(95) / 1000.0);
        n.put("p99", h.getValueAtPercentile(99) / 1000.0);
        n.put("max", h.getMaxValue() / 1000.0);
        return n;
    }

    // ---------------------------------------------------------------- compare

    private static void compare(String[] args) throws IOException {
        Map<String, String> opt = options(args);
        List<String> files = new ArrayList<>();
        for (int i = 1; i < args.length; i++) {
            if (args[i].startsWith("--")) {
                i++;
                continue;
            }
            files.add(args[i]);
        }
        if (files.size() != 2) throw new IllegalArgumentException("usage: compare before.json after.json [--out report.md]");
        JsonNode before = JSON.readTree(Files.readString(Path.of(files.get(0))));
        JsonNode after = JSON.readTree(Files.readString(Path.of(files.get(1))));

        StringBuilder md = new StringBuilder();
        md.append("# Load test: before and after tuning\n\n");
        md.append("Open model at **").append(after.get("ratePerSecond").asInt()).append(" requests/second** for ")
                .append(Math.round(after.get("durationSeconds").asDouble())).append(" s after a warm-up. ")
                .append("Latency is measured from each request's scheduled start, so queueing counts. Milliseconds.\n\n");
        md.append("| | Before (`").append(before.get("label").asString()).append("`) | | | After (`").append(after.get("label").asString()).append("`) | | | |\n");
        md.append("|---|---:|---:|---:|---:|---:|---:|---:|\n");
        md.append("| **Operation** | **p50** | **p95** | **p99** | **p50** | **p95** | **p99** | **p99 speed-up** |\n");
        List<String> keys = new ArrayList<>();
        after.get("operations").propertyNames().forEach(keys::add);
        for (String key : keys) row(md, before.get("operations").get(key), after.get("operations").get(key), false);
        row(md, before.get("overall"), after.get("overall"), true);

        md.append("\n| | Before | After |\n|---|---:|---:|\n");
        md.append("| Requests measured | ").append(fmt(before.get("overall").get("count").asLong())).append(" | ")
                .append(fmt(after.get("overall").get("count").asLong())).append(" |\n");
        md.append("| Not sent (client in-flight limit reached) | ").append(fmt(before.get("dropped").asLong())).append(" | ")
                .append(fmt(after.get("dropped").asLong())).append(" |\n");
        md.append("| Succeeded (2xx) | ").append(successRate(before)).append(" | ").append(successRate(after)).append(" |\n");
        md.append("| Failed: 503 overloaded, timeouts, other | ").append(fmt(failures(before))).append(" | ").append(fmt(failures(after))).append(" |\n");
        md.append("| Server time p99 (from send) | ").append(ms(before.get("serviceTime").get("p99").asDouble())).append(" | ")
                .append(ms(after.get("serviceTime").get("p99").asDouble())).append(" |\n");
        md.append("| Generator send delay p99 (should be ~0) | ").append(ms(before.get("clientLateness").get("p99").asDouble())).append(" | ")
                .append(ms(after.get("clientLateness").get("p99").asDouble())).append(" |\n");
        md.append("| Carrier events sent | ").append(fmt(before.get("eventsSent").asLong())).append(" | ")
                .append(fmt(after.get("eventsSent").asLong())).append(" |\n");
        md.append("| Queue lag, mean (send to applied) | ").append(ms(before.get("worker").get("lagMeanMs").asDouble())).append(" | ")
                .append(ms(after.get("worker").get("lagMeanMs").asDouble())).append(" |\n");

        String out = opt.getOrDefault("out", "load-test.md");
        Files.createDirectories(Path.of(out).toAbsolutePath().getParent());
        Files.writeString(Path.of(out), md.toString());
        System.out.println(md);
    }

    private static void row(StringBuilder md, JsonNode b, JsonNode a, boolean bold) {
        String s = bold ? "**" : "";
        md.append("| ").append(s).append(a.get("label").asString()).append(s).append(" | ")
                .append(ms(b.get("p50").asDouble())).append(" | ").append(ms(b.get("p95").asDouble())).append(" | ").append(ms(b.get("p99").asDouble())).append(" | ")
                .append(ms(a.get("p50").asDouble())).append(" | ").append(ms(a.get("p95").asDouble())).append(" | ").append(ms(a.get("p99").asDouble())).append(" | ")
                .append("%.0f×".formatted(b.get("p99").asDouble() / Math.max(a.get("p99").asDouble(), 0.001))).append(" |\n");
    }

    private static String successRate(JsonNode run) {
        long total = run.get("overall").get("count").asLong() + run.get("dropped").asLong();
        return total == 0 ? "n/a" : "%.1f%%".formatted(100.0 * (total - failures(run) - run.get("dropped").asLong()) / total);
    }

    private static long failures(JsonNode run) {
        long n = 0;
        for (var e : run.get("statuses").properties()) {
            String code = e.getKey().substring(e.getKey().indexOf(' ') + 1);
            if (!code.startsWith("2")) n += e.getValue().asLong();
        }
        return n;
    }

    // ---------------------------------------------------------------- helpers

    private static Map<String, String> options(String[] args) {
        Map<String, String> m = new LinkedHashMap<>();
        for (int i = 0; i < args.length; i++) {
            if (args[i].startsWith("--") && i + 1 < args.length) m.put(args[i].substring(2), args[++i]);
        }
        return m;
    }

    private static Duration parseDuration(String s) {
        if (s.endsWith("ms")) return Duration.ofMillis(Long.parseLong(s.substring(0, s.length() - 2)));
        if (s.endsWith("s")) return Duration.ofSeconds(Long.parseLong(s.substring(0, s.length() - 1)));
        if (s.endsWith("m")) return Duration.ofMinutes(Long.parseLong(s.substring(0, s.length() - 1)));
        return Duration.ofSeconds(Long.parseLong(s));
    }

    private static String ms(double v) {
        return v >= 100 ? "%,.0f".formatted(v) : v >= 10 ? "%.1f".formatted(v) : "%.2f".formatted(v);
    }

    private static String fmt(long n) {
        return "%,d".formatted(n);
    }
}
