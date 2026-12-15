# Load test: before and after tuning

Open model at **200 requests/second** for 60 s after a warm-up. Latency is measured from each request's scheduled start, so queueing counts. Milliseconds.

| | Before (`V1 schema, no cache`) | | | After (`V2 indexes + cache`) | | | |
|---|---:|---:|---:|---:|---:|---:|---:|
| **Operation** | **p50** | **p95** | **p99** | **p50** | **p95** | **p99** | **p99 speed-up** |
| GET /track/{trackingNumber} | 3,006 | 6,005 | 8,520 | 1.15 | 2.55 | 3.43 | 2483× |
| POST /events (batch of 1-5) | 8.27 | 12.1 | 16.9 | 2.17 | 4.62 | 7.21 | 2× |
| GET /shipments?customerId= (page of 50) | 3,006 | 3,783 | 4,192 | 1.26 | 2.70 | 3.93 | 1068× |
| GET /shipments/{id}/events | 3,006 | 6,005 | 8,806 | 1.19 | 2.73 | 3.52 | 2500× |
| POST /shipments (Idempotency-Key) | 3,006 | 3,011 | 3,025 | 2.50 | 4.93 | 6.10 | 496× |
| **All requests** | 3,004 | 6,001 | 7,393 | 1.41 | 3.45 | 5.26 | 1405× |

| | Before | After |
|---|---:|---:|
| Requests measured | 12,000 | 12,000 |
| Not sent (client in-flight limit reached) | 0 | 0 |
| Succeeded (2xx) | 26.9% | 100.0% |
| Failed: 503 overloaded, timeouts, other | 8,769 | 0 |
| Server time p99 (from send) | 7,393 | 5.19 |
| Generator send delay p99 (should be ~0) | 0.62 | 0.12 |
| Carrier events sent | 7,133 | 7,294 |
| Queue lag, mean (send to applied) | 45,362 | 6.05 |
