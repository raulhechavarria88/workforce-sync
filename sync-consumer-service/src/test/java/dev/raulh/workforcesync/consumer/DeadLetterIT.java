package dev.raulh.workforcesync.consumer;

import static dev.raulh.workforcesync.consumer.dlt.KafkaErrorHandlingConfig.deadLetterTopicFor;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import dev.raulh.workforcesync.consumer.dlt.DeadLetterReplayService;
import dev.raulh.workforcesync.contract.EmployeeHired;
import dev.raulh.workforcesync.contract.EventHeaders;
import dev.raulh.workforcesync.contract.PunchRecorded;
import dev.raulh.workforcesync.contract.PunchRecorded.PunchType;
import dev.raulh.workforcesync.contract.Topics;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.LocalDate;
import java.util.Map;
import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.springframework.beans.factory.annotation.Autowired;

/**
 * Poison tests use the employee topic; the replay test uses the punch topic, so its dead-letter
 * count is not disturbed by the poison records (which would fail again on replay, by design).
 */
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class DeadLetterIT extends IntegrationTestBase {

    @Autowired DeadLetterReplayService replay;

    @Test
    @Order(1)
    void poisonRecordsAreParkedAndTheRestOfThePartitionKeepsFlowing() {
        String key = "E-poison-" + UUID.randomUUID().toString().substring(0, 6);
        String unknownType = UUID.randomUUID().toString();
        publishRaw(Topics.EMPLOYEE, key, "{}", Map.of(
                EventHeaders.EVENT_ID, unknownType,
                EventHeaders.EVENT_TYPE, "EmployeePromoted",
                EventHeaders.AGGREGATE_VERSION, "1"));
        String badJson = UUID.randomUUID().toString();
        publishRaw(Topics.EMPLOYEE, key, "{not json", Map.of(
                EventHeaders.EVENT_ID, badJson,
                EventHeaders.EVENT_TYPE, "EmployeeHired",
                EventHeaders.AGGREGATE_VERSION, "0"));
        publishRaw(Topics.EMPLOYEE, key, "{}", Map.of(EventHeaders.EVENT_TYPE, "EmployeeHired"));
        UUID good = publish(new EmployeeHired(key, "Ana", "Diaz", null, "OPS", "AGT", LocalDate.of(2026, 1, 5)), 0);

        awaitProcessed(good);
        await().atMost(TIMEOUT).untilAsserted(() -> assertThat(readAll(deadLetterTopicFor(Topics.EMPLOYEE)))
                .filteredOn(r -> key.equals(r.key()))
                .extracting(r -> header(r, EventHeaders.EVENT_ID))
                .containsExactly(unknownType, badJson, null));
    }

    @Test
    @Order(2)
    void deadLetterKeepsTheFailureReasonForOperators() {
        var parked = readAll(deadLetterTopicFor(Topics.EMPLOYEE)).stream()
                .filter(r -> "EmployeePromoted".equals(header(r, EventHeaders.EVENT_TYPE)))
                .findFirst().orElseThrow();

        assertThat(header(parked, "kafka_dlt-exception-message")).contains("Unknown event type EmployeePromoted");
        assertThat(header(parked, "kafka_dlt-original-topic")).isEqualTo(Topics.EMPLOYEE);
    }

    @Test
    @Order(3)
    void transientFailureIsRetriedThenParkedThenReplayedOnceFixed() {
        String employee = "E-fix-" + UUID.randomUUID().toString().substring(0, 6);
        String punchId = "P-fix-" + UUID.randomUUID().toString().substring(0, 6);
        // device_id is VARCHAR(32): this insert fails on every retry until the column is widened.
        var punch = new PunchRecorded(punchId, employee, Instant.parse("2026-12-01T13:00:00Z"), PunchType.IN,
                "KIOSK-WITH-A-DEVICE-ID-LONGER-THAN-32");
        try {
            UUID eventId = publish(punch, 0);
            await().atMost(TIMEOUT).until(() -> replay.status(Topics.PUNCH).pending() == 1);
            assertThat(punchExists(punchId)).isFalse();

            jdbc.sql("ALTER TABLE punch_record ALTER COLUMN device_id TYPE VARCHAR(64)").update();
            var result = replay.replay(Topics.PUNCH, 100);

            assertThat(result.replayed()).isEqualTo(1);
            assertThat(result.remaining()).isZero();
            awaitProcessed(eventId);
            assertThat(punchExists(punchId)).isTrue();
            assertThat(replay.replay(Topics.PUNCH, 100).replayed()).as("a second replay finds nothing new").isZero();
        } finally {
            jdbc.sql("DELETE FROM punch_record WHERE punch_id = :id").param("id", punchId).update();
            jdbc.sql("ALTER TABLE punch_record ALTER COLUMN device_id TYPE VARCHAR(32)").update();
        }
    }

    @Test
    @Order(4)
    void replayRejectsUnknownTopicsAndBadLimits() {
        assertThatThrownBy(() -> replay.replay("workforce.payroll.v1", 10)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> replay.replay(Topics.EMPLOYEE, 0)).isInstanceOf(IllegalArgumentException.class);
    }

    private boolean punchExists(String id) {
        return jdbc.sql("SELECT count(*) FROM punch_record WHERE punch_id = :id").param("id", id)
                .query(Integer.class).single() == 1;
    }

    private static String header(ConsumerRecord<String, String> record, String name) {
        var header = record.headers().lastHeader(name);
        return header == null ? null : new String(header.value(), StandardCharsets.UTF_8);
    }
}
