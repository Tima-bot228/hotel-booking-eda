package com.hotel.booking;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

import javax.sql.DataSource;
import java.util.function.Function;

/**
 * Read/write splitting for booking_db.
 *  - writes and "read-your-writes" reads -> PRIMARY (spring.datasource.*, used by JPA)
 *  - list / statistics / search          -> REPLICA (app.replica.*), a hot standby that
 *                                           receives WAL from the primary asynchronously
 * Replication is asynchronous, so the replica can be slightly behind (eventual consistency).
 * If the replica is down, reads fall back to the primary (availability over load-balancing).
 */
@Component
public class ReadRouting {

    private static final Logger log = LoggerFactory.getLogger(ReadRouting.class);

    public record Result<T>(T data, String source) {}

    private final JdbcTemplate primary;
    private final JdbcTemplate replica;
    private final HikariDataSource replicaDataSource;

    public ReadRouting(DataSource primaryDataSource,
                       @Value("${app.replica.url}") String url,
                       @Value("${app.replica.username}") String username,
                       @Value("${app.replica.password}") String password) {
        this.primary = new JdbcTemplate(primaryDataSource);

        HikariConfig config = new HikariConfig();
        config.setPoolName("replica-pool");
        config.setJdbcUrl(url);
        config.setUsername(username);
        config.setPassword(password);
        config.setReadOnly(true);
        config.setMaximumPoolSize(5);
        config.setConnectionTimeout(2000);
        config.setInitializationFailTimeout(-1); // the service starts even if the replica is down
        this.replicaDataSource = new HikariDataSource(config);
        this.replica = new JdbcTemplate(replicaDataSource);
    }

    public <T> Result<T> read(Function<JdbcTemplate, T> query) {
        try {
            return new Result<>(query.apply(replica), "replica");
        } catch (DataAccessException e) {
            log.warn("Replica unavailable, reading from primary: {}", e.getMostSpecificCause().getMessage());
            return new Result<>(query.apply(primary), "primary-fallback");
        }
    }

    public JdbcTemplate primary() { return primary; }
    public JdbcTemplate replica() { return replica; }

    @PreDestroy
    void close() {
        replicaDataSource.close();
    }
}
