package com.hotel.room;

import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

import java.math.BigDecimal;

@Entity
@Table(name = "room_types")
public class RoomType {

    @Id
    private String code;
    private String title;
    private BigDecimal pricePerNight;
    private int capacity;

    protected RoomType() {}

    public String getCode() { return code; }
    public String getTitle() { return title; }
    public BigDecimal getPricePerNight() { return pricePerNight; }
    public int getCapacity() { return capacity; }
}
