package com.hotel.room;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.time.LocalDate;
import java.util.Optional;

public interface RoomRepository extends JpaRepository<Room, Long> {

    /**
     * First free room of the type for the dates.
     * FOR UPDATE SKIP LOCKED: the room row is locked until commit; a parallel transaction
     * skips it and takes the next free room instead of waiting.
     * The final guarantee is still the EXCLUDE constraint "no_double_booking" in the table.
     */
    @Query(value = """
            SELECT r.* FROM rooms r
            WHERE r.room_type = :roomType
              AND NOT EXISTS (
                    SELECT 1 FROM room_reservations rr
                    WHERE rr.room_id = r.id
                      AND rr.status = 'RESERVED'
                      AND daterange(rr.check_in, rr.check_out, '[)')
                          && daterange(CAST(:checkIn AS date), CAST(:checkOut AS date), '[)'))
            ORDER BY r.number
            LIMIT 1
            FOR UPDATE SKIP LOCKED
            """, nativeQuery = true)
    Optional<Room> findFreeRoomForUpdate(@Param("roomType") String roomType,
                                         @Param("checkIn") LocalDate checkIn,
                                         @Param("checkOut") LocalDate checkOut);
}
