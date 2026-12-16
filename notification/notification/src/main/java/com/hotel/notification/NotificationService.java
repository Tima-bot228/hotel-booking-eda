package com.hotel.notification;

import com.hotel.notification.messaging.EventEnvelope;
import com.hotel.notification.messaging.IdempotencyGuard;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.databind.ObjectMapper;

@Service
public class NotificationService {

    private static final Logger log = LoggerFactory.getLogger(NotificationService.class);

    private final NotificationRepository repository;
    private final IdempotencyGuard idempotency;
    private final ObjectMapper objectMapper;

    public NotificationService(NotificationRepository repository, IdempotencyGuard idempotency,
                               ObjectMapper objectMapper) {
        this.repository = repository;
        this.idempotency = idempotency;
        this.objectMapper = objectMapper;
    }

    /** processed_events insert + notification insert in one transaction -> each guest gets a message exactly once. */
    @Transactional
    public void handle(EventEnvelope event) {
        if (!idempotency.firstTime(event)) {
            log.info("Duplicate event {} {} ignored", event.eventType(), event.eventId());
            return;
        }
        BookingStatusPayload p = objectMapper.convertValue(event.payload(), BookingStatusPayload.class);
        String message = switch (event.eventType()) {
            case "BookingCreated" -> "Dear " + p.guestName() + ", we received your booking #" + p.bookingId()
                    + " (" + p.roomType() + ", " + p.checkIn() + " - " + p.checkOut() + "). Checking availability...";
            case "BookingConfirmed" -> "Dear " + p.guestName() + ", booking #" + p.bookingId()
                    + " is CONFIRMED. Room " + p.roomNumber() + ", paid " + p.totalAmount() + " KZT.";
            case "BookingRejected" -> "Dear " + p.guestName() + ", sorry, booking #" + p.bookingId()
                    + " was rejected: " + p.reason();
            case "BookingCancelled" -> "Dear " + p.guestName() + ", booking #" + p.bookingId()
                    + " was cancelled: " + p.reason();
            default -> null;
        };
        if (message == null) {
            return;
        }
        repository.save(new Notification(event.bookingId(), event.eventType(), message));
        log.info("Notification for booking {}: {}", event.bookingId(), message);
    }
}
