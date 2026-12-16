package dev.raulh.workforcesync.source.outbox;

import dev.raulh.workforcesync.contract.EventHeaders;
import dev.raulh.workforcesync.source.config.SourceProperties;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Polls the outbox and publishes to Kafka. Delivery is at-least-once: if the app dies after the
 * send but before the commit, the rows are sent again, which is why consumers deduplicate on event-id.
 *
 * <p>A batch is sent without waiting record by record (the idempotent producer keeps per-partition
 * order), then acknowledged in outbox order. Rows are marked published only up to the first failure;
 * everything after it is retried on the next poll, so no event is skipped.
 *
 * <p>ASSUMPTION: a polling relay keeps the demo to Postgres + Kafka. Debezium CDC on the outbox
 * table is the production alternative, discussed in docs/adr/0002-outbox-relay.md.
 */
@Component
@ConditionalOnProperty(name = "workforce-sync.outbox.relay", havingValue = "polling", matchIfMissing = true)
public class OutboxRelay {

    private static final Logger log = LoggerFactory.getLogger(OutboxRelay.class);

    private final OutboxRepository outbox;
    private final KafkaTemplate<String, String> kafka;
    private final SourceProperties.Outbox config;
    private final TransactionTemplate transaction;
    private final Counter publishedEvents;
    private final Counter failedBatches;

    public OutboxRelay(OutboxRepository outbox, KafkaTemplate<String, String> kafka, SourceProperties properties,
                       PlatformTransactionManager transactionManager, MeterRegistry meters) {
        this.outbox = outbox;
        this.kafka = kafka;
        this.config = properties.outbox();
        this.transaction = new TransactionTemplate(transactionManager);
        this.publishedEvents = Counter.builder("workforce_sync.outbox.published")
                .description("Outbox rows confirmed by Kafka").register(meters);
        this.failedBatches = Counter.builder("workforce_sync.outbox.failed_batches")
                .description("Relay batches that stopped at a publish failure").register(meters);
    }

    private int consecutiveFailures;
    private long nextAttemptNanos = System.nanoTime();

    @Scheduled(fixedDelayString = "${workforce-sync.outbox.poll-interval:500ms}")
    public void scheduledPublish() {
        if (System.nanoTime() - nextAttemptNanos < 0) {
            return; // backing off after a failure: resending now would only pile duplicates into the producer buffer
        }
        BatchResult result;
        try {
            do {
                result = publishBatch();
            } while (result.complete() && result.published() == config.batchSize()); // drain a backlog quickly
        } catch (RuntimeException e) {
            log.warn("Outbox relay could not read or update the outbox", e);
            result = BatchResult.FAILED;
        }

        if (result.complete()) {
            consecutiveFailures = 0;
        } else {
            failedBatches.increment();
            consecutiveFailures++;
            Duration delay = backoff(consecutiveFailures, config.pollInterval(), config.maxBackoff());
            nextAttemptNanos = System.nanoTime() + delay.toNanos();
            log.warn("Outbox relay backing off for {} after {} consecutive failed batches", delay, consecutiveFailures);
        }
    }

    /** Doubles from the poll interval per consecutive failure, capped at {@code max}. */
    static Duration backoff(int consecutiveFailures, Duration base, Duration max) {
        int exponent = Math.min(Math.max(consecutiveFailures - 1, 0), 20);
        Duration delay = base.multipliedBy(1L << exponent);
        return delay.compareTo(max) > 0 ? max : delay;
    }

    /** How many rows a batch locked and how many of them were confirmed by Kafka. */
    public record BatchResult(int locked, int published) {
        static final BatchResult FAILED = new BatchResult(1, 0);

        public boolean complete() {
            return published == locked;
        }
    }

    /**
     * Locks, sends and marks one batch inside one transaction, so the row locks are held until the
     * published marks commit.
     *
     */
    public BatchResult publishBatch() {
        BatchResult result = transaction.execute(status -> sendLockedBatch());
        return result == null ? new BatchResult(0, 0) : result;
    }

    private BatchResult sendLockedBatch() {
        List<OutboxEvent> batch = outbox.lockNextBatch(config.batchSize());
        if (batch.isEmpty()) {
            return new BatchResult(0, 0);
        }
        List<CompletableFuture<SendResult<String, String>>> sends = new ArrayList<>(batch.size());
        for (OutboxEvent event : batch) {
            try {
                sends.add(kafka.send(toRecord(event)));
            } catch (RuntimeException e) {
                // send() itself failed (e.g. no broker metadata within max.block.ms): stop queueing more.
                sends.add(CompletableFuture.failedFuture(e));
                break;
            }
        }

        long deadline = System.nanoTime() + config.sendTimeout().toNanos();
        int published = 0;
        for (int i = 0; i < sends.size(); i++) {
            OutboxEvent event = batch.get(i);
            try {
                sends.get(i).get(Math.max(0, deadline - System.nanoTime()), TimeUnit.NANOSECONDS);
                event.markPublished();
                published++;
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                event.recordFailedAttempt();
                break;
            } catch (ExecutionException | TimeoutException e) {
                event.recordFailedAttempt();
                log.warn("Outbox publish failed for event {} (attempt {}); {} later rows will be retried",
                        event.getEventId(), event.getAttempts(), batch.size() - i - 1, e);
                break;
            }
        }
        publishedEvents.increment(published);
        return new BatchResult(batch.size(), published);
    }

    static ProducerRecord<String, String> toRecord(OutboxEvent event) {
        var record = new ProducerRecord<String, String>(event.getTopic(), event.getAggregateId(), event.getPayload());
        record.headers()
                .add(EventHeaders.EVENT_ID, bytes(event.getEventId().toString()))
                .add(EventHeaders.EVENT_TYPE, bytes(event.getEventType()))
                .add(EventHeaders.AGGREGATE_VERSION, bytes(Long.toString(event.getAggregateVersion())));
        return record;
    }

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }
}
