package com.hotel.payment_service.messaging;

import jakarta.persistence.EntityManager;
import jakarta.persistence.PersistenceContext;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.databind.ObjectMapper;

/**
 * Writes an event into the outbox table.
 * Propagation.MANDATORY: it can only be called inside the business transaction,
 * which guarantees atomicity of "change state + record event".
 */
@Component
public class OutboxService {

    @PersistenceContext
    private EntityManager em;

    private final ObjectMapper objectMapper;
    private final String source;

    public OutboxService(ObjectMapper objectMapper,
                         @Value("${spring.application.name}") String source) {
        this.objectMapper = objectMapper;
        this.source = source;
    }

    @Transactional(propagation = Propagation.MANDATORY)
    public EventEnvelope add(String topic, String eventType, Long bookingId, Object payload) {
        EventEnvelope envelope = EventEnvelope.of(eventType, source, bookingId, payload);
        String json = objectMapper.writeValueAsString(envelope);
        em.persist(new OutboxEvent(envelope.eventId(), String.valueOf(bookingId), eventType, topic, json));
        return envelope;
    }
}
