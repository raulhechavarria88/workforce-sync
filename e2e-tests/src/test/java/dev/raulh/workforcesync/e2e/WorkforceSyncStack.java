package dev.raulh.workforcesync.e2e;

import dev.raulh.workforcesync.consumer.SyncConsumerApplication;
import dev.raulh.workforcesync.source.HrSourceApplication;
import java.util.HashMap;
import java.util.Map;
import javax.sql.DataSource;
import org.springframework.boot.jdbc.DataSourceBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * Both services running in this JVM against one Postgres (a database each) and one Kafka broker,
 * started once and shared by every end-to-end test class. Exposes the levers the chaos tests pull:
 * pausing a container and restarting the consumer.
 */
public final class WorkforceSyncStack {

    private static WorkforceSyncStack instance;

    private final PostgreSQLContainer postgres;
    private final KafkaContainer kafka;
    private final ConfigurableApplicationContext source;
    private ConfigurableApplicationContext consumer;
    private final JdbcClient sourceDb;
    private final JdbcClient consumerDb;

    public static synchronized WorkforceSyncStack get() {
        if (instance == null) {
            instance = new WorkforceSyncStack();
            Runtime.getRuntime().addShutdownHook(new Thread(instance::stop));
        }
        return instance;
    }

    private WorkforceSyncStack() {
        postgres = new PostgreSQLContainer("postgres:17-alpine")
                .withDatabaseName("hr_source")
                .withInitScript("create-consumer-database.sql");
        kafka = new KafkaContainer("apache/kafka-native:4.1.0");
        postgres.start();
        kafka.start();

        source = HrSourceApplication.application().run(args(common("hr_source")));
        consumer = startConsumer();
        sourceDb = JdbcClient.create(dataSource("hr_source"));
        consumerDb = JdbcClient.create(dataSource("sync_consumer"));
    }

    private ConfigurableApplicationContext startConsumer() {
        return SyncConsumerApplication.application().run(args(common("sync_consumer")));
    }

    /** Command-line arguments outrank each service's own YAML, unlike builder default properties. */
    private static String[] args(Map<String, Object> props) {
        return props.entrySet().stream().map(e -> "--" + e.getKey() + "=" + e.getValue()).toArray(String[]::new);
    }

    private Map<String, Object> common(String database) {
        Map<String, Object> props = new HashMap<>();
        props.put("spring.datasource.url", jdbcUrl(database));
        props.put("spring.datasource.username", postgres.getUsername());
        props.put("spring.datasource.password", postgres.getPassword());
        props.put("spring.kafka.bootstrap-servers", kafka.getBootstrapServers());
        props.put("server.port", "0");
        props.put("workforce-sync.topics.partitions", "6");
        props.put("workforce-sync.outbox.poll-interval", "100ms");
        props.put("workforce-sync.outbox.send-timeout", "3s");
        props.put("workforce-sync.outbox.max-backoff", "5s");
        // Long enough to ride out a short database pause without dead-lettering anything.
        props.put("workforce-sync.retry.max-elapsed", "60s");
        props.put("spring.datasource.hikari.connection-timeout", "5000");
        return props;
    }

    public String sourceUrl() {
        return "http://localhost:" + source.getEnvironment().getProperty("local.server.port");
    }

    public String consumerUrl() {
        return "http://localhost:" + consumer.getEnvironment().getProperty("local.server.port");
    }

    public JdbcClient sourceDb() {
        return sourceDb;
    }

    public JdbcClient consumerDb() {
        return consumerDb;
    }

    public <T> T sourceBean(Class<T> type) {
        return source.getBean(type);
    }

    public <T> T consumerBean(Class<T> type) {
        return consumer.getBean(type);
    }

    /** Stops the consumer (offsets not yet committed are redelivered) and starts a fresh one. */
    public synchronized void restartConsumer() {
        consumer.close();
        consumer = startConsumer();
    }

    public synchronized void stopConsumer() {
        consumer.close();
    }

    public synchronized void startConsumerAgain() {
        consumer = startConsumer();
    }

    /** Freezes the container's processes: connections stay open but nothing answers, like a network partition. */
    public void pause(GenericContainer<?> container) {
        container.getDockerClient().pauseContainerCmd(container.getContainerId()).exec();
    }

    public void unpause(GenericContainer<?> container) {
        container.getDockerClient().unpauseContainerCmd(container.getContainerId()).exec();
    }

    public PostgreSQLContainer postgres() {
        return postgres;
    }

    public KafkaContainer kafka() {
        return kafka;
    }

    private String jdbcUrl(String database) {
        // socketTimeout turns a frozen database into errors (which the services retry) instead of hung threads.
        return "jdbc:postgresql://" + postgres.getHost() + ":" + postgres.getMappedPort(5432) + "/" + database
                + "?socketTimeout=3";
    }

    private DataSource dataSource(String database) {
        return DataSourceBuilder.create().url(jdbcUrl(database))
                .username(postgres.getUsername()).password(postgres.getPassword()).build();
    }

    private void stop() {
        consumer.close();
        source.close();
        kafka.stop();
        postgres.stop();
    }
}
