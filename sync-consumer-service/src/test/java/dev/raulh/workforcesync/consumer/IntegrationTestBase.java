package dev.raulh.workforcesync.consumer;

import dev.raulh.workforcesync.contract.EventHeaders;
import dev.raulh.workforcesync.contract.EventTypes;
import dev.raulh.workforcesync.contract.WorkforceEvent;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Tag;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.ActiveProfiles;
import tools.jackson.databind.json.JsonMapper;

/**
 * Shared setup: one Spring context (and one pair of containers) for every consumer integration
 * test. Events are published exactly as the source service publishes them: JSON payload from the
 * shared contract, keyed by employee, with the contract headers.
 */
@Tag("integration")
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = "spring.config.name=" + SyncConsumerApplication.CONFIG_NAME)
@ActiveProfiles("test")
@Import(TestcontainersConfig.class)
public abstract class IntegrationTestBase {

    protected static final Duration TIMEOUT = Duration.ofSeconds(20);

    @Autowired protected KafkaTemplate<String, String> kafka;
    @Autowired protected JsonMapper json;
    @Autowired protected JdbcClient jdbc;
    @Autowired private KafkaAdmin kafkaAdmin;

    protected UUID publish(WorkforceEvent event, long version) {
        UUID eventId = UUID.randomUUID();
        publish(event, version, eventId);
        return eventId;
    }

    protected void publish(WorkforceEvent event, long version, UUID eventId) {
        publishRaw(event.topic(), event.aggregateId(), json.writeValueAsString(event), Map.of(
                EventHeaders.EVENT_ID, eventId.toString(),
                EventHeaders.EVENT_TYPE, EventTypes.nameOf(event),
                EventHeaders.AGGREGATE_VERSION, Long.toString(version)));
    }

    protected void publishRaw(String topic, String key, String payload, Map<String, String> headers) {
        var record = new ProducerRecord<String, String>(topic, key, payload);
        headers.forEach((name, value) -> record.headers().add(name, value.getBytes(StandardCharsets.UTF_8)));
        try {
            kafka.send(record).get(10, TimeUnit.SECONDS);
        } catch (Exception e) {
            throw new IllegalStateException("Test publish failed", e);
        }
    }

    /** Reads every record currently on a topic, from the beginning, with a throwaway group. */
    protected List<ConsumerRecord<String, String>> readAll(String topic) {
        Map<String, Object> config = Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers(),
                ConsumerConfig.GROUP_ID_CONFIG, "test-reader-" + UUID.randomUUID(),
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        List<ConsumerRecord<String, String>> records = new ArrayList<>();
        try (var consumer = new KafkaConsumer<String, String>(config)) {
            consumer.subscribe(List.of(topic));
            int emptyPolls = 0;
            while (emptyPolls < 3) {
                var batch = consumer.poll(Duration.ofMillis(500));
                if (batch.isEmpty()) {
                    emptyPolls++;
                }
                batch.forEach(records::add);
            }
        }
        return records;
    }

    protected void awaitProcessed(UUID eventId) {
        org.awaitility.Awaitility.await().atMost(TIMEOUT).until(() -> jdbc
                .sql("SELECT count(*) FROM processed_event WHERE event_id = :id").param("id", eventId)
                .query(Integer.class).single() == 1);
    }

    protected String bootstrapServers() {
        return String.valueOf(kafkaAdmin.getConfigurationProperties().get("bootstrap.servers"))
                .replace("[", "").replace("]", "");
    }
}
