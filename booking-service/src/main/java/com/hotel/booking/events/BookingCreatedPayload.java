package com.hotel.booking.events;

import java.time.LocalDate;

/** booking.events / BookingCreated (v1) */
public record BookingCreatedPayload(Long bookingId, String guestName, String roomType,
                                    LocalDate checkIn, LocalDate checkOut) {}
