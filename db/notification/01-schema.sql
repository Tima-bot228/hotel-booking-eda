-- =====================================================================
-- notification_db  (owner: notification-service, consumer only)
-- =====================================================================
CREATE TABLE notifications (
    id          BIGSERIAL     PRIMARY KEY,
    booking_id  BIGINT        NOT NULL,
    type        VARCHAR(40)   NOT NULL,
    message     TEXT          NOT NULL,
    created_at  TIMESTAMPTZ   NOT NULL DEFAULT now()
);
CREATE INDEX idx_notifications_booking ON notifications (booking_id);

CREATE TABLE processed_events (
    event_id      UUID          PRIMARY KEY,
    event_type    VARCHAR(64)   NOT NULL,
    processed_at  TIMESTAMPTZ   NOT NULL DEFAULT now()
);
