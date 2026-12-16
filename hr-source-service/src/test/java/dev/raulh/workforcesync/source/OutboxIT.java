package dev.raulh.workforcesync.source;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import dev.raulh.workforcesync.contract.EmployeeTerminated;
import dev.raulh.workforcesync.source.outbox.OutboxMaintenance;
import dev.raulh.workforcesync.source.outbox.OutboxWriter;
import io.micrometer.core.instrument.MeterRegistry;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.transaction.IllegalTransactionStateException;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

class OutboxIT extends IntegrationTestBase {

    @Autowired OutboxWriter writer;
    @Autowired OutboxMaintenance maintenance;
    @Autowired PlatformTransactionManager transactionManager;
    @Autowired MeterRegistry meters;

    @Test
    void outboxRowRollsBackWithTheBusinessTransaction() {
        String employee = newId("E");
        var tx = new TransactionTemplate(transactionManager);

        assertThatThrownBy(() -> tx.executeWithoutResult(status -> {
            writer.append(new EmployeeTerminated(employee, LocalDate.of(2026, 9, 30), "X"), 1);
            throw new IllegalStateException("business rule failed after the event was written");
        })).isInstanceOf(IllegalStateException.class);

        assertThat(outboxRows(employee)).isZero();
    }

    @Test
    void writerRefusesToRunOutsideATransaction() {
        assertThatThrownBy(() -> writer.append(new EmployeeTerminated(newId("E"), LocalDate.of(2026, 9, 30), "X"), 1))
                .isInstanceOf(IllegalTransactionStateException.class);
    }

    @Test
    void everyCommittedRowIsEventuallyMarkedPublished() {
        String id = newId("E");
        post("/api/employees", EmployeeApiIT.hire(id));

        await().atMost(TIMEOUT).until(() -> jdbc.sql(
                        "SELECT count(*) FROM outbox_event WHERE aggregate_id = :id AND published_at IS NOT NULL")
                .param("id", id).query(Integer.class).single() == 1);
        await().atMost(TIMEOUT).until(() -> meters.get("workforce_sync.outbox.pending").gauge().value() == 0.0);
    }

    @Test
    void prometheusEndpointExposesOutboxAndKafkaProducerMetrics() {
        post("/api/employees", EmployeeApiIT.hire(newId("E")));

        await().atMost(TIMEOUT).untilAsserted(() -> {
            String metrics = get("/actuator/prometheus", String.class);
            assertThat(metrics).contains("workforce_sync_outbox_pending{application=\"hr-source-service\"")
                    .contains("workforce_sync_outbox_published_total{application=\"hr-source-service\"")
                    .contains("kafka_producer_record_send_total");
        });
    }

    @Test
    void kubernetesProbesAreUp() {
        assertThat(get("/actuator/health/liveness", String.class)).contains("\"UP\"");
        assertThat(get("/actuator/health/readiness", String.class)).contains("\"UP\"");
    }

    @Test
    void retentionDeletesOnlyOldPublishedRows() {
        UUID oldPublished = insertRow(Instant.now().minus(Duration.ofDays(8)));
        UUID recentPublished = insertRow(Instant.now().minus(Duration.ofDays(6)));

        assertThat(maintenance.purgePublished()).isGreaterThanOrEqualTo(1);

        assertThat(exists(oldPublished)).isFalse();
        assertThat(exists(recentPublished)).isTrue();
    }

    private UUID insertRow(Instant publishedAt) {
        UUID id = UUID.randomUUID();
        jdbc.sql("""
                        INSERT INTO outbox_event (event_id, topic, aggregate_id, aggregate_version, event_type, payload,
                                                  created_at, published_at)
                        VALUES (:id, 'workforce.employee.v1', 'E-retention', 0, 'EmployeeHired', '{}'::jsonb, :at, :at)
                        """)
                .param("id", id).param("at", Timestamp.from(publishedAt)).update();
        return id;
    }

    private boolean exists(UUID id) {
        return jdbc.sql("SELECT count(*) FROM outbox_event WHERE event_id = :id").param("id", id)
                .query(Integer.class).single() == 1;
    }

    private int outboxRows(String aggregateId) {
        return jdbc.sql("SELECT count(*) FROM outbox_event WHERE aggregate_id = :id").param("id", aggregateId)
                .query(Integer.class).single();
    }
}
