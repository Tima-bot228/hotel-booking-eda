package com.hotel.booking;

import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.time.LocalDate;
import java.util.List;
import java.util.Map;

@CrossOrigin(origins = "*", exposedHeaders = "X-Data-Source")
@RestController
@RequestMapping("/api/bookings")
public class BookingController {

    private static final String LIST_SQL = """
            SELECT id, guest_name AS "guestName", room_type AS "roomType",
                   check_in::text AS "checkIn", check_out::text AS "checkOut", status,
                   room_number AS "roomNumber", total_amount AS "totalAmount",
                   failure_reason AS "failureReason", tableoid::regclass::text AS "partition",
                   created_at::text AS "createdAt"
            FROM bookings
            """;

    private final BookingService bookingService;
    private final BookingRepository repository;
    private final ReadRouting reads;

    public BookingController(BookingService bookingService, BookingRepository repository, ReadRouting reads) {
        this.bookingService = bookingService;
        this.repository = repository;
        this.reads = reads;
    }

    /** Write -> primary. Returns 201 at once; the rest of the saga runs asynchronously. */
    @PostMapping
    public ResponseEntity<?> create(@RequestBody BookingRequest request) {
        if (request.guestName() == null || request.guestName().isBlank()
                || request.checkIn() == null || request.checkOut() == null) {
            return ResponseEntity.badRequest()
                    .body(Map.of("error", "guestName, checkIn и checkOut обязательны"));
        }
        if (request.roomType() == null || !BookingService.ROOM_TYPES.contains(request.roomType())) {
            return ResponseEntity.badRequest()
                    .body(Map.of("error", "roomType должен быть одним из " + BookingService.ROOM_TYPES));
        }
        if (!request.checkOut().isAfter(request.checkIn())) {
            return ResponseEntity.badRequest()
                    .body(Map.of("error", "checkOut должен быть позже checkIn"));
        }
        return ResponseEntity.status(HttpStatus.CREATED).body(bookingService.create(request));
    }

    /** List -> replica (may lag a little behind the primary). */
    @GetMapping
    public ResponseEntity<List<Map<String, Object>>> getAll() {
        ReadRouting.Result<List<Map<String, Object>>> r =
                reads.read(db -> db.queryForList(LIST_SQL + " ORDER BY id DESC LIMIT 200"));
        return ResponseEntity.ok().header("X-Data-Source", r.source()).body(r.data());
    }

    /** Single booking -> PRIMARY: read-your-writes consistency right after POST. */
    @GetMapping("/{id}")
    public ResponseEntity<Booking> getById(@PathVariable Long id) {
        return repository.findById(id)
                .map(b -> ResponseEntity.ok().header("X-Data-Source", "primary").body(b))
                .orElse(ResponseEntity.notFound().build());
    }

    /** Aggregation query (GROUP BY) -> replica. */
    @GetMapping("/stats")
    public ResponseEntity<List<Map<String, Object>>> stats() {
        ReadRouting.Result<List<Map<String, Object>>> r = reads.read(db -> db.queryForList("""
                SELECT room_type AS "roomType", status, COUNT(*) AS "count",
                       COALESCE(SUM(total_amount), 0) AS "amount"
                FROM bookings
                GROUP BY room_type, status
                ORDER BY room_type, status
                """));
        return ResponseEntity.ok().header("X-Data-Source", r.source()).body(r.data());
    }

    /**
     * Range query on the partition key -> only the matching partitions are scanned.
     * Example: /api/bookings/search?from=2027-01-01&to=2027-03-01&explain=true
     */
    @GetMapping("/search")
    public ResponseEntity<?> search(@RequestParam LocalDate from, @RequestParam LocalDate to,
                                    @RequestParam(defaultValue = "false") boolean explain) {
        if (explain) {
            // dates are already parsed as LocalDate, so inlining them is safe
            String sql = "EXPLAIN SELECT * FROM bookings WHERE check_in >= DATE '" + from
                    + "' AND check_in < DATE '" + to + "'";
            ReadRouting.Result<List<String>> plan = reads.read(db -> db.queryForList(sql, String.class));
            return ResponseEntity.ok().header("X-Data-Source", plan.source())
                    .body(Map.of("sql", sql, "plan", plan.data()));
        }
        ReadRouting.Result<List<Map<String, Object>>> r = reads.read(db -> db.queryForList(
                LIST_SQL + " WHERE check_in >= ? AND check_in < ? ORDER BY check_in", from, to));
        return ResponseEntity.ok().header("X-Data-Source", r.source()).body(r.data());
    }
}
