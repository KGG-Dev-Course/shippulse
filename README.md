# ShipPulse: shipment and carrier-event service

ShipPulse tracks shipments. Clients create them through a REST API, carriers post scan events (picked up, at hub, out for delivery…), and an SQS worker applies those events. The service is built to stay correct when events arrive late, twice or out of order, and to stay fast at millions of rows.

Built with **Java 21, Spring Boot 4, PostgreSQL, AWS SQS (+ DLQ), OpenTelemetry, Micrometer/Prometheus**. It runs locally with no Docker and no AWS account: embedded PostgreSQL and an in-process SQS-compatible queue start with the app.

![One request traced through the API, SQS and the worker](docs/trace.png)

## What it does

| Area | Detail |
|---|---|
| **Shipments API** | Create, get, list, cancel, plus public tracking by tracking number. Tracking numbers carry a check digit, so a mistyped number is rejected before the database is queried. Errors are RFC 9457 problem details with per-field messages. OpenAPI UI at `/swagger-ui.html`. |
| **Idempotent writes** | `POST /shipments` requires an `Idempotency-Key`. The key and the shipment are written in one transaction, so a retried request returns the original response (`Idempotent-Replayed: true`). Twelve concurrent requests with one key create exactly one shipment (tested). The same key with a different body gets a 422. |
| **Event pipeline** | `POST /events` takes up to 500 carrier events and returns 202 once they are on SQS. Workers long-poll the queue. Duplicate events are ignored (unique `event_id`), and a late event never moves a shipment backwards: the status updates only if the event is newer than the last one applied. |
| **Retries and DLQ** | A failed message is retried with exponential backoff (2 s, 4 s, 8 s… via the visibility timeout). After 5 receives, SQS moves it to the dead-letter queue. Unparseable messages go to the DLQ straight away instead of burning retries. `/api/v1/admin/dlq` shows them and `/dlq/redrive` replays them after a fix. |
| **Live updates** | `GET /api/v1/stream?customerId=` is a Server-Sent Events feed of status changes. PostgreSQL `LISTEN/NOTIFY` drives it, so it works across API instances, and the same notification evicts the tracking cache entry. |
| **Fast reads** | Keyset pagination (an opaque cursor, never `OFFSET`), indexes shaped to each query, a partial index for late shipments, and a 60 s Caffeine cache on public tracking. See the measured results below. |
| **Observability** | OpenTelemetry tracing across HTTP → SQS → worker → SQL. The trace context travels in SQS message attributes. JDBC statements appear as spans. Prometheus metrics cover HTTP latency histograms, queue depth, events processed by outcome, and queue lag. JSON logs carry trace ids in the `aws` profile. `/traces.html` is a built-in trace viewer for local runs. |
| **Scaling shape** | One image, two roles: `SHIPPULSE_ROLE=api` serves HTTP; `worker` consumes SQS. Scale them separately. `all` (the default) runs both for local work. |

## Measured results

All numbers below were measured on one Windows laptop, with the app, embedded PostgreSQL and the load generator on the same machine. Treat them as before/after comparisons, not as a capacity promise for production hardware. The full reports, with methodology and `EXPLAIN` plans, are in [`docs/benchmarks/`](docs/benchmarks/).

**SQL tuning: 1,000,000 shipments, 4.5 million events.** Each hot query was run before and after migration V2 (indexes shaped to each query, plus a partial index for late shipments). p95 latency:

| Query | Before | After | Faster by |
|---|---:|---:|---:|
| A customer's shipments, page 1 | 149 ms | 0.58 ms | 258× |
| Page 20 (`OFFSET 400`, for comparison) | 147 ms | 0.50 ms | 297× |
| Page 20 via keyset cursor (what the API uses) | 147 ms | 0.22 ms | 665× |
| A shipment's event timeline | 194 ms | 0.11 ms | 1,848× |
| Late shipments | 147 ms | 0.37 ms | 401× |
| Track by tracking number (already indexed; the control) | 0.21 ms | 0.15 ms | — |

Seeding took 77 s; building the V2 indexes on the full table took 4.6 s.

**Load test: 200 requests/s for 60 s on the same 1M-row database, open model.** Latency is measured from each request's scheduled start, so time spent queueing counts:

| | Before (V1, no cache) | After (V2 + cache) |
|---|---:|---:|
| p50 / p95 / p99 | 3,004 / 6,001 / 7,393 ms | 1.41 / 3.45 / 5.26 ms |
| Successful requests | 26.9% (8,769 failed) | 100% |
| Mean queue lag (event posted → applied) | 45.4 s | 6 ms |
| Load generator's own send delay, p99 | 0.62 ms | 0.12 ms |

**Headroom: the tuned build at 5× the rate (1,000 requests/s for 60 s).** All 60,000 requests succeeded. Latency was p50 0.83 ms, p95 1.97 ms, p99 3.88 ms, max 60.5 ms. The worker applied 42,274 carrier events with a mean queue lag of 564 ms (max 5.2 s). The generator's lateness stayed under 0.13 ms at p99, so these numbers measure the server, not the load generator.

The load test also exposed two bugs, both fixed. The database pool timeout was silently 30 s: the local DataSource ignored `spring.datasource.hikari.*`. Pool exhaustion also returned 500; it now returns 503 with `Retry-After`.

## Run it

Requires Java 21. Maven comes with the wrapper.

```bash
./mvnw -pl service -am package -DskipTests
java -jar service/target/shippulse-service-1.0.0.jar --spring.profiles.active=local --server.port=8200
```

The `local` profile starts embedded PostgreSQL (data in `./data`) and an SQS-compatible queue. It creates the queue and DLQ, and runs the Flyway migrations. Then:

```bash
# a million demo shipments with event history (local profile only; about a minute)
curl -X POST "localhost:8200/api/v1/admin/seed?shipments=1000000&customers=2000"

curl -X POST localhost:8200/api/v1/shipments -H "Idempotency-Key: $(uuidgen)" -H "Content-Type: application/json" -d '{
  "customerId": "CUST-00001", "origin": "Columbus, OH", "destination": "Austin, TX",
  "carrier": "UPS", "serviceLevel": "EXPRESS", "weightKg": 2.5, "promisedBy": "2027-01-10"}'

curl -X POST localhost:8200/api/v1/events -H "Content-Type: application/json" -d '{"events": [{
  "eventId": "ups-1", "trackingNumber": "<from the response>", "type": "PICKED_UP",
  "location": "Columbus, OH", "occurredAt": "2026-12-15T09:00:00Z"}]}'

curl localhost:8200/api/v1/track/<trackingNumber>
```

| Where | What |
|---|---|
| `/swagger-ui.html` | API docs |
| `/traces.html` | Recent traces as a waterfall |
| `/actuator/prometheus` | Metrics |
| `/api/v1/admin/queues`, `/dlq` | Queue depth, dead letters |
| `POST /actuator/shutdown` | Clean stop, including embedded PostgreSQL (local profile only) |

## Tests

```bash
./mvnw verify
```

28 tests, all against real PostgreSQL and a real SQS API, nothing mocked:

- **Idempotency:** replays, key reuse with a different body (422), and twelve concurrent requests sharing one key.
- **Events:** out-of-order and duplicate events converge to the right status.
- **Failures:** an unknown shipment is retried and then lands in the DLQ; poison messages go straight to the DLQ; redrive works.
- **Pagination:** three keyset pages with no duplicates; tampered cursors are rejected.
- **Tracing:** one trace links the API span, the SQS send, the worker and its SQL.
- **Streaming:** SSE delivers changes for the subscribed customer only.
- **Validation:** problem details list each invalid field.

## Benchmarks

```bash
# SQL tuning: 1M shipments, every hot query before and after the V2 indexes, with EXPLAIN plans
./mvnw -pl service test -Dtest=SqlTuningBenchmark -Dtest.excludedGroups=

# Load test: open model, constant arrival rate, before (V1, no cache) and after (V2 + cache)
scripts/load-test.sh 200 60s 1000000
```

The load generator (`loadtest/`) schedules requests at a fixed rate and measures latency from each request's *scheduled* start. When the server falls behind, the queueing shows up in the numbers instead of being hidden. The mix is 55% tracking lookups, 20% carrier-event batches, 10% customer lists, 10% timelines and 5% creates.

## Deploying to AWS

- `Dockerfile`: a layered image built with `-Dlean` (no embedded database binaries), running as a non-root user.
- `infra/terraform/main.tf`:
  - SQS queue + DLQ with a redrive policy and an alarm when the DLQ is not empty.
  - RDS PostgreSQL (Multi-AZ, password in Secrets Manager).
  - ECS Fargate `api` (behind an ALB) and `worker` services with least-privilege IAM.
  - An ADOT collector sidecar that ships traces to X-Ray.
- The `aws` profile turns on JSON logs and OTLP export for traces and metrics.

The Terraform is a reviewed reference layout. It has **not** been applied to an AWS account.

## Layout

```
service/src/main/java/dev/shippulse/
  shipment/       REST API, repository (plain SQL via JdbcClient), keyset cursor, tracking numbers
  event/          event intake API and the idempotent, order-safe event processor
  queue/          SQS client and queues, batched publisher, polling worker, trace propagation
  idempotency/    Idempotency-Key storage and replay
  stream/         LISTEN/NOTIFY to Server-Sent Events, cache eviction
  observability/  in-memory span exporter behind /traces.html
  admin/          queue and DLQ tools, trace API, demo-data generator
service/src/main/resources/db/migration/   V1 schema, V2 query indexes (CONCURRENTLY)
loadtest/                                  open-model load generator
```
