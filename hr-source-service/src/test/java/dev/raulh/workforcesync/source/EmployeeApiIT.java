package dev.raulh.workforcesync.source;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import dev.raulh.workforcesync.contract.Topics;
import java.util.Map;
import org.junit.jupiter.api.Test;

class EmployeeApiIT extends IntegrationTestBase {

    @Test
    void lifecycleIsPublishedInOrderWithIncreasingVersions() {
        String id = newId("E");
        assertThat(post("/api/employees", hire(id)).getStatusCode().value()).isEqualTo(201);
        assertThat(put("/api/employees/" + id, update("FIN")).getStatusCode().value()).isEqualTo(200);
        var terminated = post("/api/employees/" + id + "/termination", Map.of("terminationDate", "2026-09-30", "reasonCode", "RESIGNED"));
        assertThat(terminated.getStatusCode().value()).isEqualTo(200);
        assertThat(terminated.getBody().get("version").asLong()).isEqualTo(2);

        await().atMost(TIMEOUT).untilAsserted(() -> {
            var events = eventsFor(Topics.EMPLOYEE, id);
            assertThat(events).extracting(Published::type)
                    .containsExactly("EmployeeHired", "EmployeeUpdated", "EmployeeTerminated");
            assertThat(events).extracting(Published::version).containsExactly(0L, 1L, 2L);
            assertThat(events).extracting(Published::eventId).doesNotHaveDuplicates();
            assertThat(events.get(1).payload().get("departmentCode").asString()).isEqualTo("FIN");
            assertThat(events.get(2).payload().get("terminationDate").asString()).isEqualTo("2026-09-30");
        });
    }

    @Test
    void duplicateHireIsRejectedAndPublishesNothingExtra() {
        String id = newId("E");
        post("/api/employees", hire(id));

        assertThat(post("/api/employees", hire(id)).getStatusCode().value()).isEqualTo(409);
        await().atMost(TIMEOUT).untilAsserted(() -> assertThat(eventsFor(Topics.EMPLOYEE, id)).hasSize(1));
    }

    @Test
    void terminatedEmployeeCannotBeUpdatedOrTerminatedAgain() {
        String id = newId("E");
        post("/api/employees", hire(id));
        post("/api/employees/" + id + "/termination", Map.of("terminationDate", "2026-09-30", "reasonCode", "RESIGNED"));

        assertThat(put("/api/employees/" + id, update("FIN")).getStatusCode().value()).isEqualTo(409);
        assertThat(post("/api/employees/" + id + "/termination", Map.of("reasonCode", "RESIGNED"))
                .getStatusCode().value()).isEqualTo(409);
    }

    @Test
    void terminationBeforeHireDateIsRejected() {
        String id = newId("E");
        post("/api/employees", hire(id));

        var response = post("/api/employees/" + id + "/termination", Map.of("terminationDate", "2025-01-01", "reasonCode", "X"));
        assertThat(response.getStatusCode().value()).isEqualTo(400);
        assertThat(get("/api/employees/" + id).getBody().get("terminationDate").isNull()).isTrue();
    }

    @Test
    void unknownEmployeeIs404AndInvalidBodyIs400() {
        assertThat(put("/api/employees/NOPE", update("FIN")).getStatusCode().value()).isEqualTo(404);
        assertThat(get("/api/employees/NOPE").getStatusCode().value()).isEqualTo(404);
        assertThat(post("/api/employees", Map.of("employeeId", newId("E"))).getStatusCode().value()).isEqualTo(400);
    }

    static Map<String, Object> hire(String id) {
        return Map.of("employeeId", id, "firstName", "Ana", "lastName", "Diaz", "email", "ana@example.com",
                "departmentCode", "OPS", "jobCode", "AGT", "hireDate", "2026-03-01");
    }

    private static Map<String, Object> update(String department) {
        return Map.of("firstName", "Ana", "lastName", "Diaz", "email", "ana@example.com",
                "departmentCode", department, "jobCode", "MGR");
    }
}
