package com.hotel.notification;

import com.hotel.notification.messaging.EventEnvelope;
import com.hotel.notification.messaging.Topics;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;

@Component
public class BookingEventListener {

    private static final Logger log = LoggerFactory.getLogger(BookingEventListener.class);

    private final NotificationService notificationService;
    private final ObjectMapper objectMapper;

    public BookingEventListener(NotificationService notificationService, ObjectMapper objectMapper) {
        this.notificationService = notificationService;
        this.objectMapper = objectMapper;
    }

    @KafkaListener(topics = Topics.BOOKING)
    public void onBookingEvent(ConsumerRecord<String, String> record) {
        EventEnvelope event = objectMapper.readValue(record.value(), EventEnvelope.class);
        log.info("<- {} {} key={} partition={} offset={}", record.topic(), event.eventType(),
                record.key(), record.partition(), record.offset());
        notificationService.handle(event);
    }
}
