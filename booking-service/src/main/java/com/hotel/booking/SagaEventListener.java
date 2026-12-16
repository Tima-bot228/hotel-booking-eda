package com.hotel.booking;

import com.hotel.booking.messaging.EventEnvelope;
import com.hotel.booking.messaging.Topics;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;

/** Consumer group "booking-service": 3 consumer threads, one per partition. */
@Component
public class SagaEventListener {

    private static final Logger log = LoggerFactory.getLogger(SagaEventListener.class);

    private final BookingSaga saga;
    private final ObjectMapper objectMapper;

    public SagaEventListener(BookingSaga saga, ObjectMapper objectMapper) {
        this.saga = saga;
        this.objectMapper = objectMapper;
    }

    @KafkaListener(topics = {Topics.ROOM, Topics.PAYMENT})
    public void onEvent(ConsumerRecord<String, String> record) {
        EventEnvelope event = objectMapper.readValue(record.value(), EventEnvelope.class);
        log.info("<- {} {} key={} partition={} offset={}", record.topic(), event.eventType(),
                record.key(), record.partition(), record.offset());
        saga.handle(event);
    }
}
