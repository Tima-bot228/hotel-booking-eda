-- =====================================================================
-- booking_db  (owner: booking-service)
-- The booking service is the owner of the saga state for each booking.
-- =====================================================================

-- ---------------------------------------------------------------------
-- bookings: PARTITIONED BY RANGE on check_in date.
-- Queries that filter by check_in only touch the needed partitions
-- (partition pruning). Old years can be detached/archived cheaply.
-- In PostgreSQL the partition key must be part of the primary key,
-- that is why the PK is (id, check_in).
-- ---------------------------------------------------------------------
CREATE TABLE bookings (
    id              BIGSERIAL,
    guest_name      VARCHAR(100)  NOT NULL,
    room_type       VARCHAR(20)   NOT NULL,
    check_in        DATE          NOT NULL,
    check_out       DATE          NOT NULL,
    status          VARCHAR(20)   NOT NULL,
    room_number     VARCHAR(10),
    total_amount    NUMERIC(12,2),
    failure_reason  VARCHAR(255),
    version         BIGINT        NOT NULL DEFAULT 0,   -- optimistic locking (@Version)
    created_at      TIMESTAMPTZ   NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ   NOT NULL DEFAULT now(),
    PRIMARY KEY (id, check_in),
    CONSTRAINT chk_dates  CHECK (check_out > check_in),
    CONSTRAINT chk_status CHECK (status IN ('PENDING','AWAITING_PAYMENT','CONFIRMED','REJECTED','CANCELLED'))
) PARTITION BY RANGE (check_in);

CREATE TABLE bookings_2026    PARTITION OF bookings FOR VALUES FROM ('2026-01-01') TO ('2027-01-01');
CREATE TABLE bookings_2027_h1 PARTITION OF bookings FOR VALUES FROM ('2027-01-01') TO ('2027-07-01');
CREATE TABLE bookings_2027_h2 PARTITION OF bookings FOR VALUES FROM ('2027-07-01') TO ('2028-01-01');
CREATE TABLE bookings_default PARTITION OF bookings DEFAULT;

-- secondary indexes (created on every partition automatically)
CREATE INDEX idx_bookings_id     ON bookings (id);
CREATE INDEX idx_bookings_status ON bookings (status);
CREATE INDEX idx_bookings_guest  ON bookings (lower(guest_name));

-- ---------------------------------------------------------------------
-- Transactional outbox: the event is written in the SAME local
-- transaction as the business row. A relay publishes it to Kafka later.
-- ---------------------------------------------------------------------
CREATE TABLE outbox_events (
    id            UUID          PRIMARY KEY,
    aggregate_id  VARCHAR(64)   NOT NULL,      -- used as Kafka message key (bookingId)
    event_type    VARCHAR(64)   NOT NULL,
    topic         VARCHAR(100)  NOT NULL,
    payload       JSONB         NOT NULL,      -- full event envelope
    created_at    TIMESTAMPTZ   NOT NULL DEFAULT now(),
    published_at  TIMESTAMPTZ
);
CREATE INDEX idx_outbox_unpublished ON outbox_events (created_at) WHERE published_at IS NULL;

-- ---------------------------------------------------------------------
-- Idempotent consumer: ids of events that were already applied.
-- ---------------------------------------------------------------------
CREATE TABLE processed_events (
    event_id      UUID          PRIMARY KEY,
    event_type    VARCHAR(64)   NOT NULL,
    processed_at  TIMESTAMPTZ   NOT NULL DEFAULT now()
);
