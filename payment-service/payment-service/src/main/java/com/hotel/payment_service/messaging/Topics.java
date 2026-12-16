package com.hotel.payment_service.messaging;

/** Kafka topics. Each topic has 3 partitions, replication factor 3, key = bookingId. */
public final class Topics {
    public static final String BOOKING = "booking.events";
    public static final String ROOM = "room.events";
    public static final String PAYMENT = "payment.events";

    private Topics() {}
}
