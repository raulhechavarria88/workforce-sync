package dev.raulh.workforcesync.consumer.dlt;

import static dev.raulh.workforcesync.consumer.dlt.KafkaErrorHandlingConfig.deadLetterTopicFor;

import dev.raulh.workforcesync.contract.Topics;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.locks.ReentrantLock;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Header;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.stereotype.Service;

/**
 * Moves records from a dead-letter topic back onto the topic they came from, once whatever made
 * them fail has been fixed. Progress is tracked by a dedicated consumer group, so each dead letter
 * is replayed once; replaying is still safe to repeat because consumers deduplicate on event-id.
 */
@Service
public class DeadLetterReplayService {

    static final String REPLAY_GROUP = "sync-consumer-dlt-replay";
    static final String REPLAYED_AT_HEADER = "replayed-at";
    private static final Duration POLL_TIMEOUT = Duration.ofMillis(500);
    private static final Duration MAX_RUN_TIME = Duration.ofMinutes(2);
    private static final Logger log = LoggerFactory.getLogger(DeadLetterReplayService.class);

    private final ConsumerFactory<String, String> consumerFactory;
    private final KafkaTemplate<String, String> kafka;
    private final ReentrantLock replayLock = new ReentrantLock();

    public DeadLetterReplayService(ConsumerFactory<String, String> consumerFactory, KafkaTemplate<String, String> kafka) {
        this.consumerFactory = consumerFactory;
        this.kafka = kafka;
    }

    public record DeadLetterStatus(String topic, String deadLetterTopic, long pending) {}

    public record ReplayResult(String topic, int replayed, long remaining) {}

    public DeadLetterStatus status(String topic) {
        requireKnownTopic(topic);
        try (Consumer<String, String> consumer = newConsumer()) {
            List<TopicPartition> partitions = assignAll(consumer, deadLetterTopicFor(topic));
            return new DeadLetterStatus(topic, deadLetterTopicFor(topic), pending(consumer, partitions));
        }
    }

    /** Replays up to {@code limit} dead letters, oldest first per partition. One replay runs at a time. */
    public ReplayResult replay(String topic, int limit) {
        requireKnownTopic(topic);
        if (limit < 1) {
            throw new IllegalArgumentException("limit must be at least 1");
        }
        if (!replayLock.tryLock()) {
            throw new IllegalStateException("A dead-letter replay is already running");
        }
        try (Consumer<String, String> consumer = newConsumer()) {
            List<TopicPartition> partitions = assignAll(consumer, deadLetterTopicFor(topic));
            Map<TopicPartition, Long> endOffsets = consumer.endOffsets(partitions);
            Instant deadline = Instant.now().plus(MAX_RUN_TIME);
            int replayed = 0;

            while (replayed < limit && !caughtUp(consumer, endOffsets) && Instant.now().isBefore(deadline)) {
                Map<TopicPartition, OffsetAndMetadata> progress = new HashMap<>();
                for (ConsumerRecord<String, String> record : consumer.poll(POLL_TIMEOUT)) {
                    var partition = new TopicPartition(record.topic(), record.partition());
                    if (replayed >= limit || record.offset() >= endOffsets.get(partition)) {
                        continue; // past the limit or newer than this run: leave for the next replay
                    }
                    republish(topic, record);
                    progress.put(partition, new OffsetAndMetadata(record.offset() + 1));
                    replayed++;
                }
                if (!progress.isEmpty()) {
                    consumer.commitSync(progress);
                }
            }
            long remaining = pending(consumer, partitions);
            log.info("Replayed {} dead letters from {}; {} remaining", replayed, deadLetterTopicFor(topic), remaining);
            return new ReplayResult(topic, replayed, remaining);
        } finally {
            replayLock.unlock();
        }
    }

    private void republish(String fallbackTopic, ConsumerRecord<String, String> deadLetter) {
        var record = new ProducerRecord<String, String>(originalTopic(deadLetter, fallbackTopic), deadLetter.key(),
                deadLetter.value());
        for (Header header : deadLetter.headers()) {
            // Keep the contract headers, drop the failure diagnostics the recoverer added.
            if (!header.key().startsWith(KafkaHeaders.PREFIX)) {
                record.headers().add(header);
            }
        }
        record.headers().remove(REPLAYED_AT_HEADER);
        record.headers().add(REPLAYED_AT_HEADER, Instant.now().toString().getBytes(StandardCharsets.UTF_8));
        try {
            kafka.send(record).get(10, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while replaying a dead letter", e);
        } catch (ExecutionException | TimeoutException e) {
            throw new IllegalStateException("Could not republish dead letter at offset " + deadLetter.offset(), e);
        }
    }

    private static String originalTopic(ConsumerRecord<String, String> deadLetter, String fallback) {
        Header header = deadLetter.headers().lastHeader(KafkaHeaders.DLT_ORIGINAL_TOPIC);
        return header == null ? fallback : new String(header.value(), StandardCharsets.UTF_8);
    }

    private Consumer<String, String> newConsumer() {
        return consumerFactory.createConsumer(REPLAY_GROUP, "-replay");
    }

    private static List<TopicPartition> assignAll(Consumer<String, String> consumer, String topic) {
        var infos = consumer.partitionsFor(topic, Duration.ofSeconds(10));
        if (infos == null || infos.isEmpty()) {
            throw new IllegalStateException("Dead-letter topic " + topic + " does not exist");
        }
        List<TopicPartition> partitions = infos.stream().map(p -> new TopicPartition(p.topic(), p.partition())).toList();
        consumer.assign(partitions);
        Map<TopicPartition, OffsetAndMetadata> committed = consumer.committed(Set.copyOf(partitions));
        Map<TopicPartition, Long> beginning = consumer.beginningOffsets(partitions);
        for (TopicPartition partition : partitions) {
            OffsetAndMetadata offset = committed.get(partition);
            consumer.seek(partition, offset == null ? beginning.get(partition)
                    : Math.max(offset.offset(), beginning.get(partition)));
        }
        return partitions;
    }

    private static long pending(Consumer<String, String> consumer, List<TopicPartition> partitions) {
        Map<TopicPartition, OffsetAndMetadata> committed = consumer.committed(Set.copyOf(partitions));
        Map<TopicPartition, Long> beginning = consumer.beginningOffsets(partitions);
        Map<TopicPartition, Long> end = consumer.endOffsets(partitions);
        long pending = 0;
        for (TopicPartition partition : partitions) {
            OffsetAndMetadata offset = committed.get(partition);
            long from = offset == null ? beginning.get(partition) : Math.max(offset.offset(), beginning.get(partition));
            pending += Math.max(0, end.get(partition) - from);
        }
        return pending;
    }

    private static boolean caughtUp(Consumer<String, String> consumer, Map<TopicPartition, Long> endOffsets) {
        return endOffsets.entrySet().stream().allMatch(e -> consumer.position(e.getKey()) >= e.getValue());
    }

    private static void requireKnownTopic(String topic) {
        if (!Topics.ALL.contains(topic)) {
            throw new IllegalArgumentException("Unknown topic " + topic + "; expected one of " + Topics.ALL);
        }
    }
}
