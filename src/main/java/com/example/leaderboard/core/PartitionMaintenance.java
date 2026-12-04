package com.example.leaderboard.core;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.jdbc.core.ConnectionCallback;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Duration;

/**
 * Keeps monthly match_results partitions ahead of time (current month + 3), on startup and daily, so new
 * matches never pile up in the DEFAULT partition. ensure_match_partitions() (V1__schema.sql) is idempotent
 * and takes an advisory lock, so several instances can run this at once.
 */
@Component
public class PartitionMaintenance {
    private static final Logger log = LoggerFactory.getLogger(PartitionMaintenance.class);

    private final JdbcTemplate jdbc;
    private final TransactionTemplate tx;

    public PartitionMaintenance(JdbcTemplate jdbc, PlatformTransactionManager tm) {
        this.jdbc = jdbc;
        this.tx = new TransactionTemplate(tm);
    }

    @EventListener(ApplicationReadyEvent.class)
    @Scheduled(cron = "0 17 3 * * *", zone = "UTC")
    public void ensurePartitions() {
        try {
            Integer created = tx.execute(st -> {
                // moving rows out of DEFAULT can take longer than the API statement timeout
                jdbc.execute("SET LOCAL statement_timeout = '10min'");
                // and past the client socket timeout (socketTimeout=30s); Hikari resets it when the connection is returned
                jdbc.execute((ConnectionCallback<Void>) c -> {
                    c.setNetworkTimeout(Runnable::run, (int) Duration.ofMinutes(11).toMillis());
                    return null;
                });
                return jdbc.queryForObject("SELECT ensure_match_partitions((now() AT TIME ZONE 'UTC')::date, "
                        + "((now() AT TIME ZONE 'UTC') + interval '3 months')::date)", Integer.class);
            });
            if (created != null && created > 0) log.info("created {} match_results partitions", created);
        } catch (RuntimeException e) {
            log.error("match_results partition maintenance failed; new rows go to the DEFAULT partition", e);
        }
    }
}
