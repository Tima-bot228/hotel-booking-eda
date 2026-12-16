package com.hotel.payment_service.messaging;

import org.apache.kafka.common.TopicPartition;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;
import tools.jackson.core.JacksonException;

/**
 * Failure handling for all @KafkaListener methods of the service:
 * - a failed message is retried 3 times with 1 s pause (transient errors: DB down,
 *   optimistic lock conflict, double-booking race, ...)
 * - after that it is moved to "<topic>.DLT" (dead letter topic) so one bad message
 *   does not block the whole partition ("poison pill")
 * - messages that can never succeed (broken JSON, invalid data) go to the DLT immediately.
 * The offset is committed only after successful processing (ack-mode=record),
 * so a crash in the middle means the message is read again.
 */
@Configuration
public class KafkaErrorHandlingConfig {

    @Bean
    public DefaultErrorHandler kafkaErrorHandler(KafkaTemplate<String, String> kafkaTemplate) {
        DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(kafkaTemplate,
                (record, ex) -> new TopicPartition(record.topic() + ".DLT", -1));
        DefaultErrorHandler handler = new DefaultErrorHandler(recoverer, new FixedBackOff(1000L, 3L));
        handler.addNotRetryableExceptions(JacksonException.class, IllegalArgumentException.class);
        return handler;
    }
}
