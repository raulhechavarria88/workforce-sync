package dev.raulh.workforcesync.source.outbox;

import dev.raulh.workforcesync.contract.EventHeaders;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

/**
 * Polls the outbox and publishes to Kafka. Delivery is at-least-once: if the app dies after the
 * send but before the commit, the row is sent again, which is why consumers deduplicate on event-id.
 *
 * <p>ASSUMPTION: a polling relay keeps the demo to Postgres + Kafka. Debezium CDC on the outbox
 * table is the production alternative and is discussed in docs/adr/0002-outbox-relay.md.
 */
@Component
public class OutboxRelay {

    private static final Logger log = LoggerFactory.getLogger(OutboxRelay.class);

    private final OutboxRepository outbox;
    private final KafkaTemplate<String, String> kafka;
    private final int batchSize;

    public OutboxRelay(OutboxRepository outbox, KafkaTemplate<String, String> kafka,
                       @Value("${workforce-sync.outbox.batch-size:100}") int batchSize) {
        this.outbox = outbox;
        this.kafka = kafka;
        this.batchSize = batchSize;
    }

    @Scheduled(fixedDelayString = "${workforce-sync.outbox.poll-interval:500ms}")
    @Transactional
    public void publishPending() {
        for (OutboxEvent event : outbox.lockNextBatch(batchSize)) {
            try {
                kafka.send(toRecord(event)).get(10, TimeUnit.SECONDS);
                event.markPublished();
            } catch (Exception e) {
                event.recordFailedAttempt();
                log.warn("Outbox publish failed for event {} (attempt {}); stopping batch to keep order",
                        event.getEventId(), event.getAttempts(), e);
                // Stop here: publishing later rows for the same employee would break per-key ordering.
                return;
            }
        }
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
