package dev.raulh.workforcesync.e2e;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import dev.raulh.workforcesync.consumer.SyncConsumerApplication;
import dev.raulh.workforcesync.contract.EventHeaders;
import dev.raulh.workforcesync.contract.Topics;
import dev.raulh.workforcesync.source.HrSourceApplication;
import dev.raulh.workforcesync.source.outbox.OutboxRelay;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.boot.jdbc.DataSourceBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.web.client.RestClient;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.images.builder.ImageFromDockerfile;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;
import tools.jackson.databind.json.JsonMapper;

/**
 * The same pipeline with the polling relay switched off and Debezium streaming the outbox table
 * from the Postgres write-ahead log. Proves the CDC path produces records the consumer accepts
 * unchanged: same topics, keys and contract headers.
 */
@Tag("integration")
class CdcRelayIT {

    private static final JsonMapper JSON = JsonMapper.builder().build();
    private static final Network network = Network.newNetwork();
    private static PostgreSQLContainer postgres;
    private static KafkaContainer kafka;
    private static GenericContainer<?> connect;
    private static ConfigurableApplicationContext source;
    private static ConfigurableApplicationContext consumer;
    private static JdbcClient consumerDb;

    @BeforeAll
    static void start() throws Exception {
        postgres = new PostgreSQLContainer("postgres:17-alpine")
                .withNetwork(network).withNetworkAliases("postgres")
                .withDatabaseName("hr_source").withUsername("workforce").withPassword("workforce")
                .withInitScript("create-consumer-database.sql")
                .withCommand("postgres", "-c", "wal_level=logical");
        kafka = new KafkaContainer("apache/kafka-native:4.1.0")
                .withNetwork(network).withListener("kafka:19092");
        postgres.start();
        kafka.start();

        // Services first: Flyway creates the outbox table and the source creates the topics.
        source = HrSourceApplication.application().run(WorkforceSyncStack.args(props("hr_source", Map.of(
                "workforce-sync.outbox.relay", "cdc"))));
        consumer = SyncConsumerApplication.application().run(WorkforceSyncStack.args(props("sync_consumer", Map.of())));
        consumerDb = JdbcClient.create(DataSourceBuilder.create().url(jdbcUrl("sync_consumer"))
                .username("workforce").password("workforce").build());

        Path infra = Path.of(System.getProperty("infra.dir", "../infra"));
        connect = new GenericContainer<>(new ImageFromDockerfile("workforce-sync/connect", false)
                .withFileFromPath(".", infra.resolve("debezium")))
                .withNetwork(network)
                .withEnv("BOOTSTRAP_SERVERS", "kafka:19092")
                .withExposedPorts(8083)
                .waitingFor(Wait.forHttp("/connectors").forPort(8083).withStartupTimeout(Duration.ofMinutes(3)));
        connect.start();

        String config = Files.readString(infra.resolve("debezium/outbox-connector.json"));
        String connectUrl = "http://" + connect.getHost() + ":" + connect.getMappedPort(8083);
        RestClient.create().put().uri(connectUrl + "/connectors/workforce-outbox/config")
                .contentType(MediaType.APPLICATION_JSON).body(config).retrieve().toBodilessEntity();
        await().atMost(Duration.ofMinutes(2)).until(() -> RestClient.create().get()
                .uri(connectUrl + "/connectors/workforce-outbox/status").retrieve().body(String.class)
                .matches("(?s).*\"tasks\":\\[\\{\"id\":0,\"state\":\"RUNNING\".*"));
    }

    @AfterAll
    static void stop() {
        if (consumer != null) consumer.close();
        if (source != null) source.close();
        if (connect != null) connect.stop();
        if (kafka != null) kafka.stop();
        if (postgres != null) postgres.stop();
        network.close();
    }

    @Test
    void pollingRelayIsSwitchedOff() {
        assertThat(source.getBeansOfType(OutboxRelay.class)).isEmpty();
    }

    @Test
    void employeeLifecycleFlowsThroughDebeziumToTheProjection() {
        String id = "E" + UUID.randomUUID().toString().substring(0, 8);
        post("/api/employees", Map.of("employeeId", id, "firstName", "Ana", "lastName", "Diaz",
                "departmentCode", "OPS", "jobCode", "AGT", "hireDate", "2026-03-01"));
        put("/api/employees/" + id, Map.of("firstName", "Ana", "lastName", "Diaz", "departmentCode", "FIN", "jobCode", "MGR"));
        post("/api/employees/" + id + "/termination", Map.of("terminationDate", "2026-09-30", "reasonCode", "RESIGNED"));

        await().atMost(Duration.ofMinutes(2)).untilAsserted(() -> assertThat(consumerDb
                .sql("SELECT status || ':' || department_code || ':' || source_version FROM employee_projection WHERE employee_id = :id")
                .param("id", id).query(String.class).optional()).contains("TERMINATED:FIN:2"));

        List<ConsumerRecord<String, String>> records = recordsFor(Topics.EMPLOYEE, id);
        assertThat(records).extracting(r -> header(r, EventHeaders.EVENT_TYPE))
                .containsExactly("EmployeeHired", "EmployeeUpdated", "EmployeeTerminated");
        assertThat(records).extracting(r -> header(r, EventHeaders.AGGREGATE_VERSION)).containsExactly("0", "1", "2");
        assertThat(records).allSatisfy(r -> assertThat(UUID.fromString(header(r, EventHeaders.EVENT_ID))).isNotNull());
        assertThat(JSON.readTree(records.get(1).value()).get("departmentCode").asString()).isEqualTo("FIN");
    }

    private static Map<String, Object> props(String database, Map<String, Object> extra) {
        Map<String, Object> props = new HashMap<>(extra);
        props.put("spring.datasource.url", jdbcUrl(database));
        props.put("spring.datasource.username", "workforce");
        props.put("spring.datasource.password", "workforce");
        props.put("spring.kafka.bootstrap-servers", kafka.getBootstrapServers());
        props.put("server.port", "0");
        return props;
    }

    private static String jdbcUrl(String database) {
        return "jdbc:postgresql://" + postgres.getHost() + ":" + postgres.getMappedPort(5432) + "/" + database;
    }

    private static void post(String path, Object body) {
        send(RestClient.create().post().uri(sourceUrl() + path), body);
    }

    private static void put(String path, Object body) {
        send(RestClient.create().put().uri(sourceUrl() + path), body);
    }

    private static void send(RestClient.RequestBodySpec request, Object body) {
        request.contentType(MediaType.APPLICATION_JSON).body(JSON.writeValueAsString(body)).retrieve().toBodilessEntity();
    }

    private static String sourceUrl() {
        return "http://localhost:" + source.getEnvironment().getProperty("local.server.port");
    }

    private static List<ConsumerRecord<String, String>> recordsFor(String topic, String key) {
        Map<String, Object> config = Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers(),
                ConsumerConfig.GROUP_ID_CONFIG, "cdc-test-" + UUID.randomUUID(),
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        List<ConsumerRecord<String, String>> records = new ArrayList<>();
        try (var reader = new KafkaConsumer<String, String>(config)) {
            reader.subscribe(List.of(topic));
            int empty = 0;
            while (empty < 3) {
                var batch = reader.poll(Duration.ofMillis(500));
                if (batch.isEmpty()) {
                    empty++;
                }
                batch.forEach(r -> {
                    if (key.equals(r.key())) {
                        records.add(r);
                    }
                });
            }
        }
        return records;
    }

    private static String header(ConsumerRecord<String, String> record, String name) {
        var header = record.headers().lastHeader(name);
        return header == null ? null : new String(header.value(), StandardCharsets.UTF_8);
    }
}
