package dev.raulh.workforcesync.e2e;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.util.Map;
import org.junit.jupiter.api.Test;

/** The full path: HTTP command, source DB and outbox, Kafka, consumer projection. */
class EndToEndIT extends E2eTestBase {

    @Test
    void employeeChangesReachTheDownstreamProjection() {
        String id = hire(newId("E"));
        put("/api/employees/" + id, updateBody("FIN"));

        await().atMost(TIMEOUT).untilAsserted(() -> assertThat(stack.consumerDb()
                .sql("SELECT department_code FROM employee_projection WHERE employee_id = :id").param("id", id)
                .query(String.class).optional()).contains("FIN"));
    }

    @Test
    void terminationCascadesToShiftsDownstream() {
        String id = hire(newId("E"));
        String shift = newId("S");
        post("/api/shifts", Map.of("shiftId", shift, "employeeId", id, "start", "2026-10-02T13:00:00Z",
                "end", "2026-10-02T21:00:00Z", "locationCode", "MIA"));
        post("/api/punches", Map.of("punchId", newId("P"), "employeeId", id, "punchedAt", "2026-09-30T13:00:00Z",
                "type", "IN", "deviceId", "KIOSK-7"));
        post("/api/employees/" + id + "/termination", Map.of("terminationDate", "2026-09-30", "reasonCode", "RESIGNED"));

        await().atMost(TIMEOUT).untilAsserted(() -> {
            assertThat(stack.consumerDb().sql("SELECT status FROM employee_projection WHERE employee_id = :id")
                    .param("id", id).query(String.class).optional()).contains("TERMINATED");
            assertThat(stack.consumerDb().sql("SELECT status FROM shift_projection WHERE shift_id = :id")
                    .param("id", shift).query(String.class).optional()).contains("CANCELLED");
            assertThat(consumerCount("SELECT count(*) FROM punch_record WHERE employee_id = :id", Map.of("id", id)))
                    .isEqualTo(1);
        });
    }
}
