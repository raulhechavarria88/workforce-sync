package dev.raulh.workforcesync.consumer.dlt;

import dev.raulh.workforcesync.contract.Topics;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/**
 * Exports how many dead letters wait for replay, per topic. Refreshed on a schedule rather than per
 * scrape, because each reading opens a Kafka consumer. Alert on any value above zero.
 */
@Component
public class DeadLetterMetrics {

    private static final Logger log = LoggerFactory.getLogger(DeadLetterMetrics.class);

    private final DeadLetterReplayService deadLetters;
    private final Map<String, AtomicLong> pending;

    public DeadLetterMetrics(DeadLetterReplayService deadLetters, MeterRegistry meters) {
        this.deadLetters = deadLetters;
        this.pending = Topics.ALL.stream().collect(Collectors.toUnmodifiableMap(Function.identity(), t -> new AtomicLong()));
        pending.forEach((topic, value) -> Gauge.builder("workforce_sync.dlt.pending", value, AtomicLong::get)
                .description("Dead letters waiting for replay")
                .tag("topic", topic)
                .register(meters));
    }

    @Scheduled(initialDelayString = "${workforce-sync.dlt.metrics-initial-delay:5s}",
               fixedDelayString = "${workforce-sync.dlt.metrics-interval:30s}")
    public void refresh() {
        pending.forEach((topic, value) -> {
            try {
                value.set(deadLetters.status(topic).pending());
            } catch (RuntimeException e) {
                log.warn("Could not read dead-letter depth for {}", topic, e);
            }
        });
    }
}
