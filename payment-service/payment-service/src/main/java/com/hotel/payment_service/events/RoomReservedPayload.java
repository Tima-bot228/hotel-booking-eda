package com.hotel.payment_service.events;

import java.math.BigDecimal;

/** room.events / RoomReserved (v1) */
public record RoomReservedPayload(Long bookingId, String guestName, String roomType, String roomNumber,
                                  Integer nights, BigDecimal totalAmount) {}
