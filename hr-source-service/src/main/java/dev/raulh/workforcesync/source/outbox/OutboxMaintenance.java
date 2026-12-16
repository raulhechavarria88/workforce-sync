package dev.raulh.workforcesync.source.outbox;

import dev.raulh.workforcesync.source.config.SourceProperties;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Clock;
import java.time.Instant;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

/**
 * Keeps the outbox small and visible: published rows are deleted after the retention window, and
 * the unpublished backlog is exported as a gauge (alert on it: a growing backlog means Kafka is
 * unreachable or the relay is stuck).
 */
@Component
public class OutboxMaintenance {

    private static final Logger log = LoggerFactory.getLogger(OutboxMaintenance.class);

    private final OutboxRepository outbox;
    private final SourceProperties.Outbox config;
    private final Clock clock;

    @Autowired
    public OutboxMaintenance(OutboxRepository outbox, SourceProperties properties, MeterRegistry meters) {
        this(outbox, properties, meters, Clock.systemUTC());
    }

    OutboxMaintenance(OutboxRepository outbox, SourceProperties properties, MeterRegistry meters, Clock clock) {
        this.outbox = outbox;
        this.config = properties.outbox();
        this.clock = clock;
        Gauge.builder("workforce_sync.outbox.pending", outbox, OutboxRepository::countByPublishedAtIsNull)
                .description("Outbox rows not yet published to Kafka")
                .register(meters);
    }

    @Scheduled(cron = "${workforce-sync.outbox.retention-cron:0 30 3 * * *}")
    @Transactional
    public int purgePublished() {
        Instant cutoff = clock.instant().minus(config.retention());
        int deleted = outbox.deletePublishedBefore(cutoff);
        log.info("Purged {} published outbox rows older than {}", deleted, cutoff);
        return deleted;
    }
}
