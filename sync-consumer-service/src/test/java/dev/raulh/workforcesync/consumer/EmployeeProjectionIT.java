package dev.raulh.workforcesync.consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import dev.raulh.workforcesync.contract.EmployeeHired;
import dev.raulh.workforcesync.contract.EmployeeTerminated;
import dev.raulh.workforcesync.contract.EmployeeUpdated;
import java.time.LocalDate;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class EmployeeProjectionIT extends IntegrationTestBase {

    private static final LocalDate HIRE_DATE = LocalDate.of(2026, 3, 1);

    @Test
    void hireUpdateAndTerminateReachTheProjection() {
        String id = newEmployeeId();
        publish(hired(id, "Ana"), 0);
        publish(new EmployeeUpdated(id, "Ana", "Diaz", "ana@example.com", "FIN", "MGR"), 1);
        publish(new EmployeeTerminated(id, LocalDate.of(2026, 9, 30), "RESIGNED"), 2);

        await().atMost(TIMEOUT).untilAsserted(() -> assertThat(row(id)).hasValueSatisfying(row -> {
            assertThat(row).containsEntry("department_code", "FIN")
                    .containsEntry("job_code", "MGR")
                    .containsEntry("status", "TERMINATED")
                    .containsEntry("source_version", 2L);
        }));
    }

    @Test
    void redeliveredEventIsAppliedOnlyOnce() {
        String id = newEmployeeId();
        publish(hired(id, "Ana"), 0);
        UUID updateId = UUID.randomUUID();
        publish(new EmployeeUpdated(id, "Ana", "Diaz", "ana@example.com", "FIN", "MGR"), 1, updateId);
        // Same event id again, with a payload that would be visible if it were applied.
        publish(new EmployeeUpdated(id, "Changed", "Diaz", "ana@example.com", "HR", "DIR"), 5, updateId);
        // Same key, same partition: once this one is processed, the duplicate before it has been too.
        UUID last = publish(new EmployeeTerminated(id, LocalDate.of(2026, 9, 30), "RESIGNED"), 2);

        awaitProcessed(last);
        assertThat(processedCount(updateId)).isEqualTo(1);
        assertThat(row(id)).hasValueSatisfying(row -> assertThat(row)
                .containsEntry("first_name", "Ana")
                .containsEntry("department_code", "FIN")
                .containsEntry("status", "TERMINATED")
                .containsEntry("source_version", 2L));
    }

    @Test
    void olderVersionArrivingLateDoesNotOverwriteNewerData() {
        String id = newEmployeeId();
        publish(hired(id, "Ana"), 0);
        publish(new EmployeeUpdated(id, "Ana", "Diaz", "ana@example.com", "FIN", "MGR"), 3);
        publish(new EmployeeUpdated(id, "Ana", "Diaz", "ana@example.com", "OLD", "OLD"), 2);
        UUID last = publish(new EmployeeTerminated(id, LocalDate.of(2026, 9, 30), "RESIGNED"), 1);

        awaitProcessed(last);
        assertThat(row(id)).hasValueSatisfying(row -> assertThat(row)
                .containsEntry("department_code", "FIN")
                .containsEntry("status", "ACTIVE")
                .containsEntry("source_version", 3L));
    }

    @Test
    void fieldsAddedByANewerProducerAreIgnoredNotRejected() {
        String id = newEmployeeId();
        UUID eventId = UUID.randomUUID();
        publishRaw(dev.raulh.workforcesync.contract.Topics.EMPLOYEE, id, """
                {"employeeId":"%s","firstName":"Ana","lastName":"Diaz","departmentCode":"OPS","jobCode":"AGT",
                 "hireDate":"2026-03-01","preferredName":"Annie","costCenter":{"code":"CC-12"}}
                """.formatted(id), Map.of(
                dev.raulh.workforcesync.contract.EventHeaders.EVENT_ID, eventId.toString(),
                dev.raulh.workforcesync.contract.EventHeaders.EVENT_TYPE, "EmployeeHired",
                dev.raulh.workforcesync.contract.EventHeaders.AGGREGATE_VERSION, "0"));

        awaitProcessed(eventId);
        assertThat(row(id)).hasValueSatisfying(row -> assertThat(row).containsEntry("first_name", "Ana"));
    }

    private static EmployeeHired hired(String id, String firstName) {
        return new EmployeeHired(id, firstName, "Diaz", "ana@example.com", "OPS", "AGT", HIRE_DATE);
    }

    private static String newEmployeeId() {
        return "E" + UUID.randomUUID().toString().substring(0, 8);
    }

    private Optional<Map<String, Object>> row(String id) {
        return jdbc.sql("SELECT * FROM employee_projection WHERE employee_id = :id").param("id", id)
                .query().listOfRows().stream().findFirst();
    }

    private int processedCount(UUID eventId) {
        return jdbc.sql("SELECT count(*) FROM processed_event WHERE event_id = :id").param("id", eventId)
                .query(Integer.class).single();
    }
}
