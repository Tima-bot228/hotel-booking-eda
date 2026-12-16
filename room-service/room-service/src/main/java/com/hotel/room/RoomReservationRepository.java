package com.hotel.room;

import org.springframework.data.jpa.repository.JpaRepository;

import java.util.Optional;

public interface RoomReservationRepository extends JpaRepository<RoomReservation, Long> {
    Optional<RoomReservation> findByBookingId(Long bookingId);
}
