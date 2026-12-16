package dev.raulh.workforcesync.consumer.config;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

@ConfigurationProperties("workforce-sync")
public record ConsumerProperties(
        @DefaultValue Topic topics,
        @DefaultValue Retry retry,
        @DefaultValue Retention retention) {

    /** Dead-letter topics must have at least as many partitions as the topics they back. */
    public record Topic(@DefaultValue("6") int partitions, @DefaultValue("1") short replicationFactor) {}

    public record Retry(@DefaultValue("500ms") Duration initialInterval,
                        @DefaultValue("2.0") double multiplier,
                        @DefaultValue("30s") Duration maxElapsed) {}

    /** Must outlive the longest replay window, or a replayed duplicate would be applied twice. */
    public record Retention(@DefaultValue("30d") Duration processedEvents) {}
}
