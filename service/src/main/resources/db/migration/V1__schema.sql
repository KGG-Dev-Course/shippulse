-- Core schema. Only primary keys and unique constraints: the query indexes live in V2 so the
-- benchmark can measure the same data before and after tuning.

CREATE TABLE shipments (
    id              uuid         PRIMARY KEY,
    tracking_number varchar(20)  NOT NULL UNIQUE,
    customer_id     varchar(40)  NOT NULL,
    reference       varchar(64),
    origin          varchar(80)  NOT NULL,
    destination     varchar(80)  NOT NULL,
    carrier         varchar(20)  NOT NULL,
    service_level   varchar(20)  NOT NULL,
    weight_kg       numeric(8,2) NOT NULL,
    status          varchar(24)  NOT NULL,
    promised_by     date         NOT NULL,
    last_event_at   timestamptz,
    created_at      timestamptz  NOT NULL,
    updated_at      timestamptz  NOT NULL,
    version         integer      NOT NULL DEFAULT 0
);

CREATE TABLE shipment_events (
    id          bigserial    PRIMARY KEY,
    event_id    varchar(64)  NOT NULL UNIQUE,   -- carrier's id: makes re-delivered messages harmless
    shipment_id uuid         NOT NULL REFERENCES shipments (id),
    type        varchar(32)  NOT NULL,
    location    varchar(80),
    occurred_at timestamptz  NOT NULL,
    received_at timestamptz  NOT NULL,
    note        varchar(200)
);

CREATE TABLE idempotency_keys (
    idempotency_key varchar(100) PRIMARY KEY,
    request_hash    char(64)     NOT NULL,
    status_code     integer,
    response_body   text,
    resource_id     uuid,
    created_at      timestamptz  NOT NULL
);
