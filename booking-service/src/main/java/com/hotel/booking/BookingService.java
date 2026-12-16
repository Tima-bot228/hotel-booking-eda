package com.hotel.booking;

import com.hotel.booking.events.BookingCreatedPayload;
import com.hotel.booking.messaging.OutboxService;
import com.hotel.booking.messaging.Topics;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.Set;

@Service
public class BookingService {

    public static final Set<String> ROOM_TYPES = Set.of("STANDARD", "DELUXE", "SUITE");

    private final BookingRepository repository;
    private final OutboxService outbox;

    public BookingService(BookingRepository repository, OutboxService outbox) {
        this.repository = repository;
        this.outbox = outbox;
    }

    /**
     * ONE local ACID transaction:
     *   INSERT INTO bookings ...        (status PENDING)
     *   INSERT INTO outbox_events ...   (BookingCreated)
     * The event reaches Kafka later through OutboxRelay. If anything fails, both inserts roll back.
     */
    @Transactional
    public Booking create(BookingRequest request) {
        Booking booking = repository.save(new Booking(request.guestName().trim(), request.roomType(),
                request.checkIn(), request.checkOut()));

        outbox.add(Topics.BOOKING, "BookingCreated", booking.getId(),
                new BookingCreatedPayload(booking.getId(), booking.getGuestName(), booking.getRoomType(),
                        booking.getCheckIn(), booking.getCheckOut()));
        return booking;
    }
}
