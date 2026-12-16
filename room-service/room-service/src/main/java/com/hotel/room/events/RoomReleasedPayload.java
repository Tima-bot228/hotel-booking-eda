package com.hotel.room.events;

/** room.events / RoomReleased (v1) */
public record RoomReleasedPayload(Long bookingId, String roomNumber, String reason) {}
