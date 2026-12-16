package dev.raulh.workforcesync.source;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import dev.raulh.workforcesync.contract.Topics;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Map;
import org.junit.jupiter.api.Test;

class PunchApiIT extends IntegrationTestBase {

    @Test
    void deviceRetryReturnsTheOriginalPunchAndPublishesOnce() {
        String employee = hiredEmployee();
        var punch = punch(newId("P"), employee, "2026-12-01T13:00:00Z");

        assertThat(post("/api/punches", punch).getStatusCode().value()).isEqualTo(201);
        assertThat(post("/api/punches", punch).getStatusCode().value()).isEqualTo(200);

        await().atMost(TIMEOUT).untilAsserted(() -> {
            var events = eventsFor(Topics.PUNCH, employee);
            assertThat(events).hasSize(1);
            assertThat(events.getFirst().payload().get("type").asString()).isEqualTo("IN");
        });
    }

    @Test
    void reusedPunchIdForAnotherEmployeeIsAConflict() {
        String punchId = newId("P");
        post("/api/punches", punch(punchId, hiredEmployee(), "2026-12-01T13:00:00Z"));

        assertThat(post("/api/punches", punch(punchId, hiredEmployee(), "2026-12-01T13:00:00Z"))
                .getStatusCode().value()).isEqualTo(409);
    }

    @Test
    void punchFromTheFutureIsRejected() {
        String future = Instant.now().plus(1, ChronoUnit.HOURS).toString();
        assertThat(post("/api/punches", punch(newId("P"), hiredEmployee(), future)).getStatusCode().value()).isEqualTo(400);
    }

    @Test
    void terminatedOrUnknownEmployeesCannotPunch() {
        String employee = hiredEmployee();
        post("/api/employees/" + employee + "/termination", Map.of("terminationDate", "2026-09-30", "reasonCode", "RESIGNED"));

        assertThat(post("/api/punches", punch(newId("P"), employee, "2026-12-01T13:00:00Z")).getStatusCode().value())
                .isEqualTo(409);
        assertThat(post("/api/punches", punch(newId("P"), "NOPE", "2026-12-01T13:00:00Z")).getStatusCode().value())
                .isEqualTo(404);
    }

    @Test
    void unknownPunchTypeIs400() {
        var body = Map.of("punchId", newId("P"), "employeeId", hiredEmployee(), "punchedAt", "2026-12-01T13:00:00Z",
                "type", "LUNCH");
        assertThat(post("/api/punches", body).getStatusCode().value()).isEqualTo(400);
    }

    private String hiredEmployee() {
        String id = newId("E");
        assertThat(post("/api/employees", EmployeeApiIT.hire(id)).getStatusCode().value()).isEqualTo(201);
        return id;
    }

    private static Map<String, Object> punch(String punchId, String employeeId, String at) {
        return Map.of("punchId", punchId, "employeeId", employeeId, "punchedAt", at, "type", "IN", "deviceId", "KIOSK-7");
    }
}
