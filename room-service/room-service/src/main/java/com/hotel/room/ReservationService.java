package com.hotel.room;

import com.hotel.room.events.*;
import com.hotel.room.messaging.EventEnvelope;
import com.hotel.room.messaging.IdempotencyGuard;
import com.hotel.room.messaging.OutboxService;
import com.hotel.room.messaging.Topics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.databind.ObjectMapper;

import java.math.BigDecimal;
import java.time.temporal.ChronoUnit;
import java.util.Optional;

@Service
public class ReservationService {

    private static final Logger log = LoggerFactory.getLogger(ReservationService.class);

    private final RoomRepository rooms;
    private final RoomTypeRepository roomTypes;
    private final RoomReservationRepository reservations;
    private final IdempotencyGuard idempotency;
    private final OutboxService outbox;
    private final ObjectMapper objectMapper;

    public ReservationService(RoomRepository rooms, RoomTypeRepository roomTypes,
                              RoomReservationRepository reservations, IdempotencyGuard idempotency,
                              OutboxService outbox, ObjectMapper objectMapper) {
        this.rooms = rooms;
        this.roomTypes = roomTypes;
        this.reservations = reservations;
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
        switch (event.eventType()) {
            case "BookingCreated" -> reserve(objectMapper.convertValue(event.payload(), BookingCreatedPayload.class));
            case "BookingCancelled" -> release(objectMapper.convertValue(event.payload(), BookingStatusPayload.class));
            default -> log.debug("Event {} is not relevant for room-service", event.eventType());
        }
    }

    /**
     * One transaction: lock a free room, insert reservation, insert RoomReserved into outbox.
     * If a parallel transaction reserved the same room, the EXCLUDE constraint throws,
     * everything rolls back and the Kafka error handler retries the message -> next free room.
     */
    private void reserve(BookingCreatedPayload p) {
        if (reservations.findByBookingId(p.bookingId()).isPresent()) {
            log.info("Booking {} already has a reservation", p.bookingId());
            return;
        }
        Optional<Room> free = rooms.findFreeRoomForUpdate(p.roomType(), p.checkIn(), p.checkOut());
        if (free.isEmpty()) {
            String reason = "No free " + p.roomType() + " rooms for " + p.checkIn() + " - " + p.checkOut();
            log.info("Booking {}: {}", p.bookingId(), reason);
            outbox.add(Topics.ROOM, "RoomReservationFailed", p.bookingId(),
                    new RoomReservationFailedPayload(p.bookingId(), reason));
            return;
        }

        Room room = free.get();
        RoomType type = roomTypes.findById(room.getRoomType())
                .orElseThrow(() -> new IllegalStateException("Unknown room type " + room.getRoomType()));
        int nights = (int) ChronoUnit.DAYS.between(p.checkIn(), p.checkOut());
        BigDecimal total = type.getPricePerNight().multiply(BigDecimal.valueOf(nights));

        reservations.saveAndFlush(new RoomReservation(p.bookingId(), room, p.checkIn(), p.checkOut()));
        log.info("Booking {}: room {} reserved, {} nights, total {}", p.bookingId(), room.getNumber(), nights, total);

        outbox.add(Topics.ROOM, "RoomReserved", p.bookingId(),
                new RoomReservedPayload(p.bookingId(), p.guestName(), room.getRoomType(), room.getNumber(),
                        nights, total));
    }

    /** Compensating action of the saga: the booking was cancelled -> free the room. */
    private void release(BookingStatusPayload p) {
        reservations.findByBookingId(p.bookingId())
                .filter(r -> "RESERVED".equals(r.getStatus()))
                .ifPresent(r -> {
                    r.release();
                    log.info("Booking {}: room {} released", p.bookingId(), r.getRoomNumber());
                    outbox.add(Topics.ROOM, "RoomReleased", p.bookingId(),
                            new RoomReleasedPayload(p.bookingId(), r.getRoomNumber(), p.reason()));
                });
    }
}
