package com.hotel.booking;

import java.time.LocalDate;

public record BookingRequest(
        String guestName,
        String roomType,
        LocalDate checkIn,
        LocalDate checkOut
) {}
