package com.hotel.payment_service.messaging;

import java.time.Instant;
import java.util.UUID;

/**
 * Common wrapper (envelope) of every event that goes through Kafka. Encoded as JSON text.
 *
 * eventId       - unique id of the event; consumers use it for de-duplication (idempotency)
 * eventType     - e.g. "BookingCreated"; consumers switch on it
 * schemaVersion - version of the payload schema; lets producers evolve the schema
 *                 (new optional fields = backward/forward compatible, unknown fields are ignored)
 * occurredAt    - ISO-8601 timestamp
 * source        - name of the producing service
 * bookingId     - saga correlation id; also used as the Kafka message KEY, so all events of one
 *                 booking go to the same partition and are read in order
 * payload       - event specific data (a record on the producer side, a Map on the consumer side)
 */
public record EventEnvelope(
        UUID eventId,
        String eventType,
        Integer schemaVersion,
        String occurredAt,
        String source,
        Long bookingId,
        Object payload
) {
    public static final int CURRENT_SCHEMA_VERSION = 1;

    public static EventEnvelope of(String eventType, String source, Long bookingId, Object payload) {
        return new EventEnvelope(UUID.randomUUID(), eventType, CURRENT_SCHEMA_VERSION,
                Instant.now().toString(), source, bookingId, payload);
    }
}
