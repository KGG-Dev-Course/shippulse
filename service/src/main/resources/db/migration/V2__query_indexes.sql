-- Query tuning. Each index serves one access path; see docs/benchmarks/sql-tuning.md for the plans
-- and latencies before and after. CONCURRENTLY keeps the tables writable while the index builds,
-- which is why this script runs outside a transaction (V2__query_indexes.sql.conf).

-- Customer shipment list, newest first, with keyset pagination on (created_at, id).
CREATE INDEX CONCURRENTLY IF NOT EXISTS ix_shipments_customer_created
    ON shipments (customer_id, created_at DESC, id DESC);

-- "Late shipments": only open shipments are ever late, so a partial index stays small
-- (delivered shipments are the vast majority of the table).
CREATE INDEX CONCURRENTLY IF NOT EXISTS ix_shipments_open_promised
    ON shipments (promised_by)
    WHERE status NOT IN ('DELIVERED', 'RETURNED', 'CANCELLED');

-- Timeline for one shipment. PostgreSQL does not index foreign keys automatically; without this
-- every tracking lookup scans the whole events table.
CREATE INDEX CONCURRENTLY IF NOT EXISTS ix_events_shipment_occurred
    ON shipment_events (shipment_id, occurred_at);

-- Purging old idempotency keys.
CREATE INDEX CONCURRENTLY IF NOT EXISTS ix_idempotency_created
    ON idempotency_keys (created_at);
