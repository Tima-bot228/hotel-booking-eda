package com.hotel.payment_service;

import com.hotel.payment_service.messaging.EventEnvelope;
import com.hotel.payment_service.messaging.Topics;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;

@Component
public class RoomEventListener {

    private static final Logger log = LoggerFactory.getLogger(RoomEventListener.class);

    private final PaymentService paymentService;
    private final ObjectMapper objectMapper;

    public RoomEventListener(PaymentService paymentService, ObjectMapper objectMapper) {
        this.paymentService = paymentService;
        this.objectMapper = objectMapper;
    }

    @KafkaListener(topics = Topics.ROOM)
    public void onRoomEvent(ConsumerRecord<String, String> record) {
        EventEnvelope event = objectMapper.readValue(record.value(), EventEnvelope.class);
        log.info("<- {} {} key={} partition={} offset={}", record.topic(), event.eventType(),
                record.key(), record.partition(), record.offset());
        paymentService.handle(event);
    }
}
