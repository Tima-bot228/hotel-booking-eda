package com.hotel.room;

import jakarta.persistence.*;

import java.time.Instant;
import java.time.LocalDate;

@Entity
@Table(name = "room_reservations")
public class RoomReservation {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    private Long bookingId;
    private Long roomId;
    private String roomType;
    private String roomNumber;
    private LocalDate checkIn;
    private LocalDate checkOut;
    private String status;
    private Instant createdAt;

    protected RoomReservation() {}

    public RoomReservation(Long bookingId, Room room, LocalDate checkIn, LocalDate checkOut) {
        this.bookingId = bookingId;
        this.roomId = room.getId();
        this.roomType = room.getRoomType();
        this.roomNumber = room.getNumber();
        this.checkIn = checkIn;
        this.checkOut = checkOut;
        this.status = "RESERVED";
        this.createdAt = Instant.now();
    }

    public void release() { this.status = "RELEASED"; }

    public Long getId() { return id; }
    public Long getBookingId() { return bookingId; }
    public Long getRoomId() { return roomId; }
    public String getRoomType() { return roomType; }
    public String getRoomNumber() { return roomNumber; }
    public LocalDate getCheckIn() { return checkIn; }
    public LocalDate getCheckOut() { return checkOut; }
    public String getStatus() { return status; }
    public Instant getCreatedAt() { return createdAt; }
}
