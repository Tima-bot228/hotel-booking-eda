package com.hotel.booking;

/**
 * Saga states of a booking.
 *
 *   PENDING ──RoomReserved──────────> AWAITING_PAYMENT ──PaymentCompleted──> CONFIRMED
 *      │                                     │
 *      └──RoomReservationFailed──> REJECTED  └──PaymentFailed──> CANCELLED (room is released)
 */
public enum BookingStatus {
    PENDING, AWAITING_PAYMENT, CONFIRMED, REJECTED, CANCELLED
}
