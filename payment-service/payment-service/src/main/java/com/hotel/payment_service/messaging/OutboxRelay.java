package com.hotel.payment_service.messaging;

import jakarta.persistence.EntityManager;
import jakarta.persistence.PersistenceContext;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * Outbox relay (polling publisher).
 * Every 500 ms it takes unpublished rows, sends them to Kafka and marks them as published.
 *
 * - FOR UPDATE SKIP LOCKED: several instances of the service can run the relay in parallel
 *   without sending the same row twice at the same time.
 * - If Kafka is down, the send fails, the transaction rolls back, the rows stay unpublished
 *   and are retried on the next tick -> no event is lost.
 * - If the service crashes after sending but before commit, the event is sent again
 *   -> delivery is AT-LEAST-ONCE, that is why every consumer is idempotent.
 */
@Component
public class OutboxRelay {

    private static final Logger log = LoggerFactory.getLogger(OutboxRelay.class);

    private static final String SELECT_BATCH = """
            SELECT * FROM outbox_events
            WHERE published_at IS NULL
            ORDER BY created_at
            LIMIT 50
            FOR UPDATE SKIP LOCKED
            """;

    @PersistenceContext
    private EntityManager em;

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final TransactionTemplate tx;

    public OutboxRelay(KafkaTemplate<String, String> kafkaTemplate, PlatformTransactionManager tm) {
        this.kafkaTemplate = kafkaTemplate;
        this.tx = new TransactionTemplate(tm);
    }

    @Scheduled(fixedDelayString = "${app.outbox.poll-ms:500}")
    public void publishPending() {
        try {
            Integer sent = tx.execute(status -> {
                @SuppressWarnings("unchecked")
                List<OutboxEvent> batch = em.createNativeQuery(SELECT_BATCH, OutboxEvent.class).getResultList();
                for (OutboxEvent event : batch) {
                    sendAndWait(event);
                    event.markPublished();
                }
                return batch.size();
            });
            if (sent != null && sent > 0) {
                log.info("[outbox] published {} event(s) to Kafka", sent);
            }
        } catch (RuntimeException e) {
            log.warn("[outbox] Kafka not available, events stay in outbox and will be retried: {}", e.getMessage());
        }
    }

    private void sendAndWait(OutboxEvent event) {
        try {
            var result = kafkaTemplate
                    .send(event.getTopic(), event.getAggregateId(), event.getPayload())
                    .get(10, TimeUnit.SECONDS);
            log.info("[outbox] -> {} {} key={} partition={} offset={}",
                    event.getTopic(), event.getEventType(), event.getAggregateId(),
                    result.getRecordMetadata().partition(), result.getRecordMetadata().offset());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while sending " + event.getId(), e);
        } catch (Exception e) {
            throw new IllegalStateException("Failed to send " + event.getEventType() + " " + event.getId(), e);
        }
    }
}
