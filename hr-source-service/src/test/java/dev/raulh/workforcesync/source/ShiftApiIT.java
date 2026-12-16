package dev.raulh.workforcesync.source;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import dev.raulh.workforcesync.contract.Topics;
import java.util.Map;
import org.junit.jupiter.api.Test;

class ShiftApiIT extends IntegrationTestBase {

    @Test
    void scheduleRescheduleAndCancelArePublishedForTheEmployee() {
        String employee = hiredEmployee();
        String shift = newId("S");
        assertThat(post("/api/shifts", shift(shift, employee, "2026-12-01T13:00:00Z", "2026-12-01T21:00:00Z"))
                .getStatusCode().value()).isEqualTo(201);
        assertThat(put("/api/shifts/" + shift, Map.of("start", "2026-12-01T14:00:00Z", "end", "2026-12-01T22:00:00Z",
                "locationCode", "FLL")).getStatusCode().value()).isEqualTo(200);
        assertThat(post("/api/shifts/" + shift + "/cancellation", Map.of("reasonCode", "WEATHER"))
                .getStatusCode().value()).isEqualTo(200);

        await().atMost(TIMEOUT).untilAsserted(() -> {
            var events = eventsFor(Topics.SCHEDULE, employee);
            assertThat(events).extracting(Published::type)
                    .containsExactly("ShiftScheduled", "ShiftScheduled", "ShiftCancelled");
            assertThat(events).extracting(Published::version).containsExactly(0L, 1L, 2L);
            assertThat(events.get(1).payload().get("locationCode").asString()).isEqualTo("FLL");
        });
    }

    @Test
    void invalidWindowsAreRejected() {
        String employee = hiredEmployee();
        assertThat(post("/api/shifts", shift(newId("S"), employee, "2026-12-01T13:00:00Z", "2026-12-01T13:00:00Z"))
                .getStatusCode().value()).as("zero length").isEqualTo(400);
        assertThat(post("/api/shifts", shift(newId("S"), employee, "2026-12-01T13:00:00Z", "2026-12-02T06:00:00Z"))
                .getStatusCode().value()).as("over 16 hours").isEqualTo(400);
    }

    @Test
    void overlappingShiftIsRejectedButBackToBackIsAllowed() {
        String employee = hiredEmployee();
        post("/api/shifts", shift(newId("S"), employee, "2026-12-01T13:00:00Z", "2026-12-01T21:00:00Z"));

        assertThat(post("/api/shifts", shift(newId("S"), employee, "2026-12-01T20:00:00Z", "2026-12-02T02:00:00Z"))
                .getStatusCode().value()).isEqualTo(409);
        assertThat(post("/api/shifts", shift(newId("S"), employee, "2026-12-01T21:00:00Z", "2026-12-02T02:00:00Z"))
                .getStatusCode().value()).isEqualTo(201);
    }

    @Test
    void cancelledShiftCannotBeRescheduledOrCancelledAgain() {
        String employee = hiredEmployee();
        String shift = newId("S");
        post("/api/shifts", shift(shift, employee, "2026-12-01T13:00:00Z", "2026-12-01T21:00:00Z"));
        post("/api/shifts/" + shift + "/cancellation", Map.of("reasonCode", "WEATHER"));

        assertThat(post("/api/shifts/" + shift + "/cancellation", Map.of("reasonCode", "WEATHER"))
                .getStatusCode().value()).isEqualTo(409);
        assertThat(put("/api/shifts/" + shift, Map.of("start", "2026-12-01T14:00:00Z", "end", "2026-12-01T22:00:00Z",
                "locationCode", "FLL")).getStatusCode().value()).isEqualTo(409);
    }

    @Test
    void terminationCancelsOnlyShiftsAfterTheLastDayInTheSameTransaction() {
        String employee = hiredEmployee();
        String lastDayShift = newId("S");
        String futureShift = newId("S");
        post("/api/shifts", shift(lastDayShift, employee, "2026-09-30T13:00:00Z", "2026-09-30T21:00:00Z"));
        post("/api/shifts", shift(futureShift, employee, "2026-10-02T13:00:00Z", "2026-10-02T21:00:00Z"));

        post("/api/employees/" + employee + "/termination", Map.of("terminationDate", "2026-09-30", "reasonCode", "RESIGNED"));

        assertThat(get("/api/shifts/" + lastDayShift).getBody().get("status").asString()).isEqualTo("SCHEDULED");
        var cancelled = get("/api/shifts/" + futureShift).getBody();
        assertThat(cancelled.get("status").asString()).isEqualTo("CANCELLED");
        assertThat(cancelled.get("cancelReason").asString()).isEqualTo("EMPLOYEE_TERMINATED");
        await().atMost(TIMEOUT).untilAsserted(() -> assertThat(eventsFor(Topics.SCHEDULE, employee))
                .extracting(Published::type).containsExactly("ShiftScheduled", "ShiftScheduled", "ShiftCancelled"));
        assertThat(post("/api/shifts", shift(newId("S"), employee, "2026-10-05T13:00:00Z", "2026-10-05T21:00:00Z"))
                .getStatusCode().value()).as("no new shifts for a terminated employee").isEqualTo(409);
    }

    @Test
    void shiftForUnknownEmployeeIs404() {
        assertThat(post("/api/shifts", shift(newId("S"), "NOPE", "2026-12-01T13:00:00Z", "2026-12-01T21:00:00Z"))
                .getStatusCode().value()).isEqualTo(404);
    }

    private String hiredEmployee() {
        String id = newId("E");
        assertThat(post("/api/employees", EmployeeApiIT.hire(id)).getStatusCode().value()).isEqualTo(201);
        return id;
    }

    private static Map<String, Object> shift(String shiftId, String employeeId, String start, String end) {
        return Map.of("shiftId", shiftId, "employeeId", employeeId, "start", start, "end", end, "locationCode", "MIA");
    }
}
