package com.hotel.notification;

import java.math.BigDecimal;
import java.time.LocalDate;

/** booking.events / BookingCreated, BookingConfirmed, BookingRejected, BookingCancelled (v1).
 *  Fields that an event does not have stay null (Jackson ignores missing and unknown fields). */
public record BookingStatusPayload(Long bookingId, String guestName, String status, String roomType,
                                   String roomNumber, BigDecimal totalAmount,
                                   LocalDate checkIn, LocalDate checkOut, String reason) {}
