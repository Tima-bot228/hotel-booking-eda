package com.hotel.room;

import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.web.bind.annotation.*;

import java.time.LocalDate;
import java.util.List;
import java.util.Map;

@CrossOrigin(origins = "*")
@RestController
@RequestMapping("/api")
public class RoomController {

    private final RoomReservationRepository reservations;
    private final JdbcTemplate jdbc;

    public RoomController(RoomReservationRepository reservations, JdbcTemplate jdbc) {
        this.reservations = reservations;
        this.jdbc = jdbc;
    }

    @GetMapping("/reservations")
    public List<RoomReservation> getAll() {
        return reservations.findAll();
    }

    /** Free rooms per type for a date range: JOIN + GROUP BY + FILTER + range overlap. */
    @GetMapping("/rooms/availability")
    public ResponseEntity<?> availability(@RequestParam LocalDate checkIn, @RequestParam LocalDate checkOut) {
        if (!checkOut.isAfter(checkIn)) {
            return ResponseEntity.badRequest().body(Map.of("error", "checkOut должен быть позже checkIn"));
        }
        return ResponseEntity.ok(jdbc.queryForList("""
                SELECT t.code AS "roomType", t.title, t.price_per_night AS "pricePerNight",
                       COUNT(r.id) AS "totalRooms",
                       COUNT(r.id) FILTER (WHERE NOT EXISTS (
                           SELECT 1 FROM room_reservations rr
                           WHERE rr.room_id = r.id AND rr.status = 'RESERVED'
                             AND daterange(rr.check_in, rr.check_out, '[)') && daterange(CAST(? AS date), CAST(? AS date), '[)')
                       )) AS "freeRooms"
                FROM room_types t
                LEFT JOIN rooms r ON r.room_type = t.code
                GROUP BY t.code, t.title, t.price_per_night
                ORDER BY t.price_per_night
                """, checkIn, checkOut));
    }
}
