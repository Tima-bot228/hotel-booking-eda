package com.hotel.booking.events;

/** room.events / RoomReservationFailed (v1) */
public record RoomReservationFailedPayload(Long bookingId, String reason) {}
