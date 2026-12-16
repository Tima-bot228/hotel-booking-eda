package com.hotel.room;

import jakarta.persistence.*;

@Entity
@Table(name = "rooms")
public class Room {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;
    private String number;
    private String roomType;
    private int floor;

    protected Room() {}

    public Long getId() { return id; }
    public String getNumber() { return number; }
    public String getRoomType() { return roomType; }
    public int getFloor() { return floor; }
}
