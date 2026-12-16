-- =====================================================================
-- payment_db  (owner: payment-service)
-- =====================================================================
CREATE TABLE payments (
    id           BIGSERIAL     PRIMARY KEY,
    booking_id   BIGINT        NOT NULL UNIQUE,   -- at most one payment per booking
    guest_name   VARCHAR(100),
    room_number  VARCHAR(10),
    amount       NUMERIC(12,2) NOT NULL CHECK (amount >= 0),
    status       VARCHAR(20)   NOT NULL CHECK (status IN ('PENDING','COMPLETED','FAILED')),
    created_at   TIMESTAMPTZ   NOT NULL DEFAULT now(),
    updated_at   TIMESTAMPTZ   NOT NULL DEFAULT now()
);
CREATE INDEX idx_payments_status ON payments (status);

CREATE TABLE outbox_events (
    id            UUID          PRIMARY KEY,
    aggregate_id  VARCHAR(64)   NOT NULL,
    event_type    VARCHAR(64)   NOT NULL,
    topic         VARCHAR(100)  NOT NULL,
    payload       JSONB         NOT NULL,
    created_at    TIMESTAMPTZ   NOT NULL DEFAULT now(),
    published_at  TIMESTAMPTZ
);
CREATE INDEX idx_outbox_unpublished ON outbox_events (created_at) WHERE published_at IS NULL;

CREATE TABLE processed_events (
    event_id      UUID          PRIMARY KEY,
    event_type    VARCHAR(64)   NOT NULL,
    processed_at  TIMESTAMPTZ   NOT NULL DEFAULT now()
);
