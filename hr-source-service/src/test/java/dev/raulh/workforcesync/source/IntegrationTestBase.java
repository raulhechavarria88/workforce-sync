package dev.raulh.workforcesync.source;

import dev.raulh.workforcesync.contract.EventHeaders;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Tag;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Import;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.web.client.RestClient;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * One Spring context and one pair of containers shared by every source integration test. Tests
 * drive the real HTTP API and then read what actually landed on Kafka.
 */
@Tag("integration")
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = "spring.config.name=" + HrSourceApplication.CONFIG_NAME)
@ActiveProfiles("test")
@Import(TestcontainersConfig.class)
public abstract class IntegrationTestBase {

    protected static final Duration TIMEOUT = Duration.ofSeconds(20);

    @LocalServerPort int port;
    @Autowired protected JsonMapper json;
    @Autowired protected JdbcClient jdbc;
    @Autowired private KafkaAdmin kafkaAdmin;

    /** A published event as consumers see it. */
    public record Published(String key, String eventId, String type, long version, JsonNode payload) {}

    protected ResponseEntity<JsonNode> post(String path, Object body) {
        return exchange(client().post().uri(path).contentType(MediaType.APPLICATION_JSON).body(json.writeValueAsString(body)));
    }

    protected ResponseEntity<JsonNode> put(String path, Object body) {
        return exchange(client().put().uri(path).contentType(MediaType.APPLICATION_JSON).body(json.writeValueAsString(body)));
    }

    protected ResponseEntity<JsonNode> get(String path) {
        return exchange(client().get().uri(path));
    }

    /** Raw body of a GET, for non-JSON endpoints such as the Prometheus scrape. */
    protected <T> T get(String path, Class<T> type) {
        return client().get().uri(path).retrieve().body(type);
    }

    /** All events on a topic for one key, in partition (= delivery) order. */
    protected List<Published> eventsFor(String topic, String key) {
        List<Published> events = new ArrayList<>();
        for (ConsumerRecord<String, String> r : readAll(topic)) {
            if (key.equals(r.key())) {
                events.add(new Published(r.key(), header(r, EventHeaders.EVENT_ID), header(r, EventHeaders.EVENT_TYPE),
                        Long.parseLong(header(r, EventHeaders.AGGREGATE_VERSION)), json.readTree(r.value())));
            }
        }
        return events;
    }

    protected static String newId(String prefix) {
        return prefix + UUID.randomUUID().toString().substring(0, 8);
    }

    private List<ConsumerRecord<String, String>> readAll(String topic) {
        Map<String, Object> config = Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaAdmin.getConfigurationProperties().get("bootstrap.servers"),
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

    private static String header(ConsumerRecord<String, String> record, String name) {
        return new String(record.headers().lastHeader(name).value(), StandardCharsets.UTF_8);
    }

    private RestClient client() {
        return RestClient.builder().baseUrl("http://localhost:" + port).build();
    }

    private ResponseEntity<JsonNode> exchange(RestClient.RequestHeadersSpec<?> request) {
        return request.exchange((req, res) -> {
            String body = new String(res.getBody().readAllBytes(), StandardCharsets.UTF_8);
            JsonNode node = body.isBlank() ? null : json.readTree(body);
            return ResponseEntity.status(res.getStatusCode()).body(node);
        });
    }
}
