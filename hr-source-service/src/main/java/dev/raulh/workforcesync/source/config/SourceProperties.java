package dev.raulh.workforcesync.source.config;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

@ConfigurationProperties("workforce-sync")
public record SourceProperties(@DefaultValue Topic topics, @DefaultValue Outbox outbox) {

    /** Partition count caps consumer parallelism; per-employee ordering holds for any count. */
    public record Topic(@DefaultValue("6") int partitions, @DefaultValue("1") short replicationFactor) {}

    public record Outbox(@DefaultValue("200") int batchSize,
                         @DefaultValue("500ms") Duration pollInterval,
                         @DefaultValue("10s") Duration sendTimeout,
                         @DefaultValue("30s") Duration maxBackoff,
                         @DefaultValue("7d") Duration retention) {}
}
