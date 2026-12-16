package com.hotel.payment_service.messaging;

import jakarta.persistence.EntityManager;
import jakarta.persistence.PersistenceContext;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

/**
 * Idempotent consumer.
 * Kafka + outbox give at-least-once delivery, so the same event can arrive twice.
 * The event id is stored in processed_events IN THE SAME TRANSACTION as the business change:
 * - first delivery: id inserted + state changed, committed together
 * - duplicate: id already there -> skip
 * - two duplicates at the same moment: the PRIMARY KEY rejects the second insert,
 *   its transaction rolls back and the retry sees the id -> skip.
 */
@Component
public class IdempotencyGuard {

    @PersistenceContext
    private EntityManager em;

    @Transactional(propagation = Propagation.MANDATORY)
    public boolean firstTime(EventEnvelope envelope) {
        if (envelope.eventId() == null) {
            throw new IllegalArgumentException("Event without eventId cannot be processed idempotently");
        }
        if (em.find(ProcessedEvent.class, envelope.eventId()) != null) {
            return false;
        }
        em.persist(new ProcessedEvent(envelope.eventId(), envelope.eventType()));
        em.flush();
        return true;
    }
}
