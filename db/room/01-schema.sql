-- =====================================================================
-- room_db  (owner: room-service)
-- Inventory of rooms and their reservations.
-- =====================================================================
CREATE EXTENSION IF NOT EXISTS btree_gist;   -- needed for the EXCLUDE constraint below

CREATE TABLE room_types (
    code             VARCHAR(20)   PRIMARY KEY,
    title            VARCHAR(100)  NOT NULL,
    price_per_night  NUMERIC(12,2) NOT NULL CHECK (price_per_night > 0),
    capacity         INT           NOT NULL CHECK (capacity > 0)
);

CREATE TABLE rooms (
    id         BIGSERIAL     PRIMARY KEY,
    number     VARCHAR(10)   NOT NULL UNIQUE,
    room_type  VARCHAR(20)   NOT NULL REFERENCES room_types(code),
    floor      INT           NOT NULL
);
CREATE INDEX idx_rooms_type ON rooms (room_type);

CREATE TABLE room_reservations (
    id          BIGSERIAL     PRIMARY KEY,
    booking_id  BIGINT        NOT NULL UNIQUE,          -- one reservation per booking (idempotency)
    room_id     BIGINT        NOT NULL REFERENCES rooms(id),
    room_type   VARCHAR(20)   NOT NULL,
    room_number VARCHAR(10)   NOT NULL,
    check_in    DATE          NOT NULL,
    check_out   DATE          NOT NULL,
    status      VARCHAR(20)   NOT NULL CHECK (status IN ('RESERVED','RELEASED')),
    created_at  TIMESTAMPTZ   NOT NULL DEFAULT now(),
    CHECK (check_out > check_in),

    -- THE consistency guarantee against double booking:
    -- two RESERVED rows for the same room can never have overlapping date ranges.
    -- Even if two transactions race, the database rejects the second one.
    CONSTRAINT no_double_booking EXCLUDE USING gist (
        room_id WITH =,
        daterange(check_in, check_out, '[)') WITH &&
    ) WHERE (status = 'RESERVED')
);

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

-- ---------------------------------------------------------------------
-- Seed data. Few rooms on purpose, so "no free rooms" is easy to demo:
-- only ONE suite -> the second SUITE booking for the same dates is REJECTED.
-- ---------------------------------------------------------------------
INSERT INTO room_types (code, title, price_per_night, capacity) VALUES
    ('STANDARD', 'Standard room', 25000, 2),
    ('DELUXE',   'Deluxe room',   45000, 3),
    ('SUITE',    'Suite',         90000, 4);

INSERT INTO rooms (number, room_type, floor) VALUES
    ('101', 'STANDARD', 1), ('102', 'STANDARD', 1), ('103', 'STANDARD', 1),
    ('201', 'DELUXE',   2), ('202', 'DELUXE',   2),
    ('301', 'SUITE',    3);
