package dev.raulh.workforcesync.e2e;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import dev.raulh.workforcesync.consumer.dlt.DeadLetterReplayService;
import dev.raulh.workforcesync.contract.EmployeeHired;
import dev.raulh.workforcesync.contract.EventHeaders;
import dev.raulh.workforcesync.contract.EventTypes;
import dev.raulh.workforcesync.contract.Topics;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.KafkaTemplate;

/**
 * Failure drills. Each one breaks something in the middle of real traffic, then checks that the
 * downstream projection ends in exactly the state a clean run would produce: nothing lost,
 * nothing applied twice, nothing dead-lettered.
 */
class ChaosIT extends E2eTestBase {

    private static final Duration RECOVERY = Duration.ofMinutes(2);

    @Test
    void kafkaOutageDelaysEventsButLosesNone() throws InterruptedException {
        long deadLettersBefore = employeeDeadLetters();
        List<String> ids = new ArrayList<>();

        stack.pause(stack.kafka());
        try {
            for (int i = 0; i < 20; i++) {
                ids.add(hire(newId("E"))); // the API keeps working: events wait in the outbox
            }
            Thread.sleep(5_000); // let the relay fail at least once and back off
            assertThat(unpublished(ids)).isEqualTo(ids.size());
        } finally {
            stack.unpause(stack.kafka());
        }

        await().atMost(RECOVERY).untilAsserted(() -> {
            assertThat(unpublished(ids)).isZero();
            assertThat(projected(ids)).isEqualTo(ids.size());
        });
        assertThat(employeeDeadLetters()).isEqualTo(deadLettersBefore);
    }

    @Test
    void databasePauseIsRiddenOutByRetriesWithoutDeadLetters() {
        long deadLettersBefore = employeeDeadLetters();
        @SuppressWarnings("unchecked")
        KafkaTemplate<String, String> kafka = stack.sourceBean(KafkaTemplate.class);
        List<String> ids = new ArrayList<>();

        stack.pause(stack.postgres());
        try {
            // Published straight to Kafka (the source can't write while its database is frozen),
            // so the consumer receives events it cannot store yet.
            for (int i = 0; i < 20; i++) {
                String id = newId("E");
                ids.add(id);
                send(kafka, new EmployeeHired(id, "Ana", "Diaz", null, "OPS", "AGT", LocalDate.of(2026, 3, 1)));
            }
            await().pollDelay(Duration.ofSeconds(8)).atMost(Duration.ofSeconds(9)).until(() -> true);
        } finally {
            stack.unpause(stack.postgres());
        }

        await().atMost(RECOVERY).untilAsserted(() -> assertThat(projected(ids)).isEqualTo(ids.size()));
        assertThat(employeeDeadLetters()).isEqualTo(deadLettersBefore);
    }

    @Test
    void consumerRestartMidStreamLosesNothingAndAppliesNothingTwice() {
        String employee = hire(newId("E"));
        int punches = 300;

        stack.stopConsumer();
        try {
            for (int i = 0; i < punches; i++) {
                var response = post("/api/punches", Map.of("punchId", employee + "-" + i, "employeeId", employee,
                        "punchedAt", "2026-12-01T13:00:00Z", "type", i % 2 == 0 ? "IN" : "OUT"));
                assertThat(response.status()).isEqualTo(201);
            }
        } finally {
            stack.startConsumerAgain();
        }
        await().atMost(RECOVERY).until(() -> punchCount(employee) >= 50);
        stack.restartConsumer();

        await().atMost(RECOVERY).untilAsserted(() -> assertThat(punchCount(employee)).isEqualTo(punches));
        List<UUID> eventIds = stack.sourceDb()
                .sql("SELECT event_id FROM outbox_event WHERE aggregate_id = :id AND event_type = 'PunchRecorded'")
                .param("id", employee).query(UUID.class).list();
        assertThat(stack.consumerDb().sql("SELECT count(*) FROM processed_event WHERE event_id IN (:ids)")
                .param("ids", eventIds).query(Integer.class).single())
                .as("every punch event is recorded as processed, once").isEqualTo(punches);
    }

    private void send(KafkaTemplate<String, String> kafka, EmployeeHired event) {
        var record = new ProducerRecord<String, String>(Topics.EMPLOYEE, event.aggregateId(), JSON.writeValueAsString(event));
        record.headers().add(EventHeaders.EVENT_ID, bytes(UUID.randomUUID().toString()));
        record.headers().add(EventHeaders.EVENT_TYPE, bytes(EventTypes.nameOf(event)));
        record.headers().add(EventHeaders.AGGREGATE_VERSION, bytes("0"));
        try {
            kafka.send(record).get(10, TimeUnit.SECONDS);
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    private long employeeDeadLetters() {
        return stack.consumerBean(DeadLetterReplayService.class).status(Topics.EMPLOYEE).pending();
    }

    private int unpublished(List<String> ids) {
        return stack.sourceDb().sql("SELECT count(*) FROM outbox_event WHERE published_at IS NULL AND aggregate_id IN (:ids)")
                .param("ids", ids).query(Integer.class).single();
    }

    private int projected(List<String> ids) {
        return stack.consumerDb().sql("SELECT count(*) FROM employee_projection WHERE employee_id IN (:ids)")
                .param("ids", ids).query(Integer.class).single();
    }

    private int punchCount(String employee) {
        return consumerCount("SELECT count(*) FROM punch_record WHERE employee_id = :id", Map.of("id", employee));
    }

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }
}
