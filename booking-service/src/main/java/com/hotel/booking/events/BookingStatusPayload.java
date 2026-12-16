package com.hotel.booking.events;

import java.math.BigDecimal;
import java.time.LocalDate;

/** booking.events / BookingConfirmed, BookingRejected, BookingCancelled (v1) */
public record BookingStatusPayload(Long bookingId, String guestName, String status, String roomType,
                                   String roomNumber, BigDecimal totalAmount,
                                   LocalDate checkIn, LocalDate checkOut, String reason) {}
