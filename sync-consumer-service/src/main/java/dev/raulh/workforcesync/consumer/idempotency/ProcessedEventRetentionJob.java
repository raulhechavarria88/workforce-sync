package dev.raulh.workforcesync.consumer.idempotency;

import dev.raulh.workforcesync.consumer.config.ConsumerProperties;
import java.sql.Timestamp;
import java.time.Clock;
import java.time.Instant;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/** Keeps the dedup table bounded. The window must stay longer than any replay we would run. */
@Component
public class ProcessedEventRetentionJob {

    private static final Logger log = LoggerFactory.getLogger(ProcessedEventRetentionJob.class);

    private final JdbcClient jdbc;
    private final ConsumerProperties properties;
    private final Clock clock;

    @Autowired
    public ProcessedEventRetentionJob(JdbcClient jdbc, ConsumerProperties properties) {
        this(jdbc, properties, Clock.systemUTC());
    }

    ProcessedEventRetentionJob(JdbcClient jdbc, ConsumerProperties properties, Clock clock) {
        this.jdbc = jdbc;
        this.properties = properties;
        this.clock = clock;
    }

    @Scheduled(cron = "${workforce-sync.retention.cron:0 15 3 * * *}")
    public int purgeExpired() {
        Instant cutoff = clock.instant().minus(properties.retention().processedEvents());
        int deleted = jdbc.sql("DELETE FROM processed_event WHERE processed_at < :cutoff")
                .param("cutoff", Timestamp.from(cutoff))
                .update();
        log.info("Purged {} processed-event rows older than {}", deleted, cutoff);
        return deleted;
    }
}
