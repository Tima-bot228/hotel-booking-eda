package com.hotel.booking;

import jakarta.persistence.*;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;

/**
 * Booking aggregate. Table "bookings" is partitioned by check_in (see db/booking/02-schema.sql).
 * State changes go only through the methods below; each method checks the current state,
 * so duplicated or out-of-order events cannot move the booking into a wrong state.
 */
@Entity
@Table(name = "bookings")
public class Booking {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    private String guestName;
    private String roomType;
    private LocalDate checkIn;
    private LocalDate checkOut;

    @Enumerated(EnumType.STRING)
    private BookingStatus status;

    private String roomNumber;
    private BigDecimal totalAmount;
    private String failureReason;

    /** Optimistic locking: UPDATE ... WHERE id=? AND version=? ; a concurrent change -> exception -> retry. */
    @Version
    private Long version;

    private Instant createdAt;
    private Instant updatedAt;

    protected Booking() {}

    public Booking(String guestName, String roomType, LocalDate checkIn, LocalDate checkOut) {
        this.guestName = guestName;
        this.roomType = roomType;
        this.checkIn = checkIn;
        this.checkOut = checkOut;
        this.status = BookingStatus.PENDING;
    }

    @PrePersist
    void onCreate() {
        createdAt = Instant.now();
        updatedAt = createdAt;
    }

    @PreUpdate
    void onUpdate() {
        updatedAt = Instant.now();
    }

    // ---------------------------------------------------------------- state machine

    public boolean roomReserved(String roomNumber, BigDecimal amount) {
        if (status != BookingStatus.PENDING) return false;
        this.roomNumber = roomNumber;
        this.totalAmount = amount;
        this.status = BookingStatus.AWAITING_PAYMENT;
        return true;
    }

    public boolean reject(String reason) {
        if (status != BookingStatus.PENDING) return false;
        this.failureReason = reason;
        this.status = BookingStatus.REJECTED;
        return true;
    }

    /** Accepted from PENDING too: room.events and payment.events are different topics,
     *  so the payment event may be read before the room event (no ordering across topics). */
    public boolean confirm(String roomNumber, BigDecimal amount) {
        if (status != BookingStatus.PENDING && status != BookingStatus.AWAITING_PAYMENT) return false;
        if (roomNumber != null) this.roomNumber = roomNumber;
        if (amount != null) this.totalAmount = amount;
        this.status = BookingStatus.CONFIRMED;
        return true;
    }

    public boolean cancel(String reason) {
        if (status != BookingStatus.PENDING && status != BookingStatus.AWAITING_PAYMENT) return false;
        this.failureReason = reason;
        this.status = BookingStatus.CANCELLED;
        return true;
    }

    // ---------------------------------------------------------------- getters

    public Long getId() { return id; }
    public String getGuestName() { return guestName; }
    public String getRoomType() { return roomType; }
    public LocalDate getCheckIn() { return checkIn; }
    public LocalDate getCheckOut() { return checkOut; }
    public BookingStatus getStatus() { return status; }
    public String getRoomNumber() { return roomNumber; }
    public BigDecimal getTotalAmount() { return totalAmount; }
    public String getFailureReason() { return failureReason; }
    public Long getVersion() { return version; }
    public Instant getCreatedAt() { return createdAt; }
    public Instant getUpdatedAt() { return updatedAt; }
}
