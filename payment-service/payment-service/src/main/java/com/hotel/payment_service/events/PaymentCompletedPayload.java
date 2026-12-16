package com.hotel.payment_service.events;

import java.math.BigDecimal;

/** payment.events / PaymentCompleted (v1) */
public record PaymentCompletedPayload(Long bookingId, Long paymentId, BigDecimal amount, String roomNumber) {}
