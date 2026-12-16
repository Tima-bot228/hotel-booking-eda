package com.hotel.payment_service;

import com.hotel.payment_service.events.PaymentCompletedPayload;
import com.hotel.payment_service.events.PaymentFailedPayload;
import com.hotel.payment_service.events.RoomReservedPayload;
import com.hotel.payment_service.messaging.EventEnvelope;
import com.hotel.payment_service.messaging.IdempotencyGuard;
import com.hotel.payment_service.messaging.OutboxService;
import com.hotel.payment_service.messaging.Topics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.server.ResponseStatusException;
import tools.jackson.databind.ObjectMapper;

@Service
public class PaymentService {

    private static final Logger log = LoggerFactory.getLogger(PaymentService.class);

    private final PaymentRepository repository;
    private final IdempotencyGuard idempotency;
    private final OutboxService outbox;
    private final ObjectMapper objectMapper;

    public PaymentService(PaymentRepository repository, IdempotencyGuard idempotency,
                          OutboxService outbox, ObjectMapper objectMapper) {
        this.repository = repository;
        this.idempotency = idempotency;
        this.outbox = outbox;
        this.objectMapper = objectMapper;
    }

    /** A payment is opened only after a room was really reserved. */
    @Transactional
    public void handle(EventEnvelope event) {
        if (!idempotency.firstTime(event)) {
            log.info("Duplicate event {} {} ignored", event.eventType(), event.eventId());
            return;
        }
        if (!"RoomReserved".equals(event.eventType())) {
            return;
        }
        RoomReservedPayload p = objectMapper.convertValue(event.payload(), RoomReservedPayload.class);
        if (repository.existsByBookingId(p.bookingId())) {
            return;
        }
        repository.save(new Payment(p.bookingId(), p.guestName(), p.roomNumber(), p.totalAmount()));
        log.info("Payment for booking {} is waiting, amount {}", p.bookingId(), p.totalAmount());
    }

    /** Lock row -> check state -> change state -> outbox event. All in one transaction. */
    @Transactional
    public Payment pay(Long paymentId) {
        Payment payment = lockPending(paymentId);
        payment.complete();
        outbox.add(Topics.PAYMENT, "PaymentCompleted", payment.getBookingId(),
                new PaymentCompletedPayload(payment.getBookingId(), payment.getId(), payment.getAmount(),
                        payment.getRoomNumber()));
        log.info("Payment {} completed for booking {}", payment.getId(), payment.getBookingId());
        return payment;
    }

    /** Simulates a declined card -> starts the compensation branch of the saga. */
    @Transactional
    public Payment fail(Long paymentId, String reason) {
        Payment payment = lockPending(paymentId);
        payment.fail();
        outbox.add(Topics.PAYMENT, "PaymentFailed", payment.getBookingId(),
                new PaymentFailedPayload(payment.getBookingId(), payment.getId(), reason));
        log.info("Payment {} failed for booking {}: {}", payment.getId(), payment.getBookingId(), reason);
        return payment;
    }

    private Payment lockPending(Long paymentId) {
        Payment payment = repository.findByIdForUpdate(paymentId)
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Платёж не найден"));
        if (!"PENDING".equals(payment.getStatus())) {
            throw new ResponseStatusException(HttpStatus.CONFLICT, "Платёж уже обработан: " + payment.getStatus());
        }
        return payment;
    }
}
