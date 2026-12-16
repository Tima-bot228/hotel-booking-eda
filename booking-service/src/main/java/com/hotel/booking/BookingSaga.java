package com.hotel.booking;

import com.hotel.booking.events.*;
import com.hotel.booking.messaging.EventEnvelope;
import com.hotel.booking.messaging.IdempotencyGuard;
import com.hotel.booking.messaging.OutboxService;
import com.hotel.booking.messaging.Topics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.databind.ObjectMapper;

/**
 * Booking side of the choreography saga. Reacts to events of room-service and payment-service.
 * Every call is one local transaction:
 *   processed_events insert (idempotency) + bookings update + outbox insert (next event)
 */
@Service
public class BookingSaga {

    private static final Logger log = LoggerFactory.getLogger(BookingSaga.class);

    private final BookingRepository repository;
    private final IdempotencyGuard idempotency;
    private final OutboxService outbox;
    private final ObjectMapper objectMapper;

    public BookingSaga(BookingRepository repository, IdempotencyGuard idempotency,
                       OutboxService outbox, ObjectMapper objectMapper) {
        this.repository = repository;
        this.idempotency = idempotency;
        this.outbox = outbox;
        this.objectMapper = objectMapper;
    }

    @Transactional
    public void handle(EventEnvelope event) {
        if (!idempotency.firstTime(event)) {
            log.info("Duplicate event {} {} ignored", event.eventType(), event.eventId());
            return;
        }

        Booking booking = repository.findById(event.bookingId())
                .orElseThrow(() -> new IllegalStateException("Booking " + event.bookingId() + " not found"));

        switch (event.eventType()) {
            case "RoomReserved" -> {
                RoomReservedPayload p = payload(event, RoomReservedPayload.class);
                apply(booking, event, booking.roomReserved(p.roomNumber(), p.totalAmount()));
            }
            case "RoomReservationFailed" -> {
                RoomReservationFailedPayload p = payload(event, RoomReservationFailedPayload.class);
                if (apply(booking, event, booking.reject(p.reason()))) {
                    publishStatus(booking, "BookingRejected");
                }
            }
            case "PaymentCompleted" -> {
                PaymentCompletedPayload p = payload(event, PaymentCompletedPayload.class);
                if (apply(booking, event, booking.confirm(p.roomNumber(), p.amount()))) {
                    publishStatus(booking, "BookingConfirmed");
                }
            }
            case "PaymentFailed" -> {
                PaymentFailedPayload p = payload(event, PaymentFailedPayload.class);
                if (apply(booking, event, booking.cancel("Payment failed: " + p.reason()))) {
                    // compensation: room-service listens to BookingCancelled and releases the room
                    publishStatus(booking, "BookingCancelled");
                }
            }
            default -> log.debug("Event {} is not relevant for booking-service", event.eventType());
        }
    }

    private boolean apply(Booking booking, EventEnvelope event, boolean changed) {
        if (changed) {
            log.info("Booking {} -> {} (by {})", booking.getId(), booking.getStatus(), event.eventType());
        } else {
            log.info("Booking {} is {}, event {} ignored", booking.getId(), booking.getStatus(), event.eventType());
        }
        return changed;
    }

    private void publishStatus(Booking b, String eventType) {
        outbox.add(Topics.BOOKING, eventType, b.getId(),
                new BookingStatusPayload(b.getId(), b.getGuestName(), b.getStatus().name(), b.getRoomType(),
                        b.getRoomNumber(), b.getTotalAmount(), b.getCheckIn(), b.getCheckOut(),
                        b.getFailureReason()));
    }

    private <T> T payload(EventEnvelope event, Class<T> type) {
        return objectMapper.convertValue(event.payload(), type);
    }
}
