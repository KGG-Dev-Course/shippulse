package dev.shippulse.admin;

import org.springframework.jdbc.core.simple.JdbcClient;

/**
 * Set-based generator for realistic volumes (a million shipments in seconds, not hours of inserts).
 * Tracking numbers carry a valid check digit, so seeded shipments are trackable through the API.
 * Mix: ~80% delivered, ~5% returned or cancelled, the rest in flight (some past their promised date).
 * Must run inside one transaction: the check-digit helper is a session-temporary function.
 */
public final class DemoData {

    private DemoData() {
    }

    public static int seed(JdbcClient jdbc, int shipments, int customers) {
        jdbc.sql("""
                CREATE OR REPLACE FUNCTION pg_temp.luhn(payload text) RETURNS int AS $$
                DECLARE s int := 0; d int; dbl boolean := true;
                BEGIN
                  FOR i IN REVERSE length(payload)..1 LOOP
                    d := substr(payload, i, 1)::int;
                    IF dbl THEN d := d * 2; IF d > 9 THEN d := d - 9; END IF; END IF;
                    s := s + d; dbl := NOT dbl;
                  END LOOP;
                  RETURN (10 - s % 10) % 10;
                END $$ LANGUAGE plpgsql IMMUTABLE""").update();

        long start = jdbc.sql("SELECT count(*) FROM shipments").query(Long.class).single() + 100_000_000L;

        int inserted = jdbc.sql("""
                WITH g AS (
                    SELECT n,
                           lpad((:start + n)::text, 9, '0') AS digits,
                           now() - (random() * interval '180 days') AS created,
                           random() AS r
                      FROM generate_series(1, :count) AS n
                ), s AS (
                    SELECT n, digits, created,
                           CASE WHEN r < 0.80 THEN 'DELIVERED'
                                WHEN r < 0.83 THEN 'RETURNED'
                                WHEN r < 0.85 THEN 'CANCELLED'
                                WHEN r < 0.88 THEN 'CREATED'
                                WHEN r < 0.91 THEN 'PICKED_UP'
                                WHEN r < 0.96 THEN 'IN_TRANSIT'
                                WHEN r < 0.98 THEN 'OUT_FOR_DELIVERY'
                                ELSE 'DELIVERY_FAILED' END AS status
                      FROM g
                )
                INSERT INTO shipments (id, tracking_number, customer_id, reference, origin, destination, carrier, service_level,
                                       weight_kg, status, promised_by, last_event_at, created_at, updated_at, version)
                SELECT gen_random_uuid(),
                       'SP' || digits || pg_temp.luhn(digits),
                       'CUST-' || lpad((n % :customers + 1)::text, 5, '0'),
                       'PO-' || (500000 + n),
                       (ARRAY['Chicago, IL','Dallas, TX','Newark, NJ','Atlanta, GA','Reno, NV','Columbus, OH'])[n % 6 + 1],
                       (ARRAY['Seattle, WA','Miami, FL','Denver, CO','Boston, MA','Phoenix, AZ','Portland, OR','Austin, TX'])[n % 7 + 1],
                       (ARRAY['NORTHLINE','SWIFTPOST','BLUEBIRD'])[n % 3 + 1],
                       (ARRAY['STANDARD','STANDARD','EXPRESS','OVERNIGHT'])[n % 4 + 1],
                       round((0.2 + random() * 30)::numeric, 2),
                       status,
                       (created + (2 + n % 5) * interval '1 day')::date,
                       CASE WHEN status IN ('CREATED','CANCELLED') THEN NULL
                            ELSE created + (CASE status WHEN 'PICKED_UP' THEN 1 WHEN 'IN_TRANSIT' THEN 3
                                                        WHEN 'OUT_FOR_DELIVERY' THEN 4 WHEN 'RETURNED' THEN 6 ELSE 5 END)
                                           * interval '14 hours' END,
                       created, created, 0
                  FROM s
                ON CONFLICT (tracking_number) DO NOTHING""")
                .param("start", start).param("count", shipments).param("customers", customers)
                .update();

        jdbc.sql("""
                INSERT INTO shipment_events (event_id, shipment_id, type, location, occurred_at, received_at, note)
                SELECT 'seed-' || s.tracking_number || '-' || k,
                       s.id,
                       CASE WHEN k = 5 AND s.status = 'DELIVERY_FAILED' THEN 'DELIVERY_ATTEMPT_FAILED'
                            ELSE (ARRAY['PICKED_UP','ARRIVED_AT_HUB','DEPARTED_HUB','OUT_FOR_DELIVERY','DELIVERED','RETURNED_TO_SENDER'])[k] END,
                       CASE WHEN k = 1 THEN s.origin WHEN k >= 4 THEN s.destination ELSE 'Memphis Hub, TN' END,
                       s.created_at + k * interval '14 hours',
                       s.created_at + k * interval '14 hours' + interval '40 seconds',
                       NULL
                  FROM shipments s
                  CROSS JOIN LATERAL generate_series(1,
                       CASE s.status WHEN 'PICKED_UP' THEN 1 WHEN 'IN_TRANSIT' THEN 3 WHEN 'OUT_FOR_DELIVERY' THEN 4
                                     WHEN 'DELIVERED' THEN 5 WHEN 'DELIVERY_FAILED' THEN 5 WHEN 'RETURNED' THEN 6 ELSE 0 END) AS k
                 WHERE s.version = 0   -- untouched seeded rows; skips shipments that already have seeded events
                   AND NOT EXISTS (SELECT 1 FROM shipment_events e WHERE e.event_id = 'seed-' || s.tracking_number || '-1')
                ON CONFLICT (event_id) DO NOTHING""").update();

        jdbc.sql("ANALYZE shipments").update();
        jdbc.sql("ANALYZE shipment_events").update();
        return inserted;
    }
}
