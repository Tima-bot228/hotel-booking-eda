package com.hotel.payment_service;

import jakarta.persistence.*;

import java.math.BigDecimal;
import java.time.Instant;

@Entity
@Table(name = "payments")
public class Payment {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    private Long bookingId;
    private String guestName;
    private String roomNumber;
    private BigDecimal amount;
    private String status;
    private Instant createdAt;
    private Instant updatedAt;

    protected Payment() {}

    public Payment(Long bookingId, String guestName, String roomNumber, BigDecimal amount) {
        this.bookingId = bookingId;
        this.guestName = guestName;
        this.roomNumber = roomNumber;
        this.amount = amount;
        this.status = "PENDING";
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

    public void complete() { this.status = "COMPLETED"; }
    public void fail() { this.status = "FAILED"; }

    public Long getId() { return id; }
    public Long getBookingId() { return bookingId; }
    public String getGuestName() { return guestName; }
    public String getRoomNumber() { return roomNumber; }
    public BigDecimal getAmount() { return amount; }
    public String getStatus() { return status; }
    public Instant getCreatedAt() { return createdAt; }
    public Instant getUpdatedAt() { return updatedAt; }
}
