package com.hotel.booking.events;

/** payment.events / PaymentFailed (v1) */
public record PaymentFailedPayload(Long bookingId, Long paymentId, String reason) {}
