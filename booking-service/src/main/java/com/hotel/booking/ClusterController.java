package com.hotel.booking;

import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.web.bind.annotation.CrossOrigin;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.LinkedHashMap;
import java.util.Map;

/** Shows the state of PostgreSQL streaming replication (for the demo). */
@CrossOrigin(origins = "*")
@RestController
public class ClusterController {

    private final ReadRouting reads;

    public ClusterController(ReadRouting reads) {
        this.reads = reads;
    }

    @GetMapping("/api/cluster/replication")
    public Map<String, Object> replication() {
        Map<String, Object> result = new LinkedHashMap<>();

        JdbcTemplate primary = reads.primary();
        try {
            result.put("primaryWalLsn", primary.queryForObject("SELECT pg_current_wal_lsn()::text", String.class));
            result.put("primaryBookings", primary.queryForObject("SELECT count(*) FROM bookings", Long.class));
            result.put("replicas", primary.queryForList("""
                    SELECT application_name AS "name", client_addr::text AS "clientAddr", state,
                           sync_state AS "syncState", sent_lsn::text AS "sentLsn", replay_lsn::text AS "replayLsn",
                           COALESCE(EXTRACT(EPOCH FROM replay_lag), 0)::float8 AS "replayLagSeconds"
                    FROM pg_stat_replication
                    """));
        } catch (DataAccessException e) {
            result.put("primaryError", e.getMostSpecificCause().getMessage());
        }

        JdbcTemplate replica = reads.replica();
        try {
            result.put("replicaInRecovery", replica.queryForObject("SELECT pg_is_in_recovery()", Boolean.class));
            result.put("replicaReplayLsn", replica.queryForObject("SELECT pg_last_wal_replay_lsn()::text", String.class));
            result.put("replicaBookings", replica.queryForObject("SELECT count(*) FROM bookings", Long.class));
        } catch (DataAccessException e) {
            result.put("replicaError", e.getMostSpecificCause().getMessage());
        }
        return result;
    }
}
