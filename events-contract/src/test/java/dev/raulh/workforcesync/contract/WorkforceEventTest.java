package dev.raulh.workforcesync.contract;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.time.Instant;
import java.time.LocalDate;
import org.junit.jupiter.api.Test;

class WorkforceEventTest {

    @Test
    void routesEventsToTheirTopicAndKeysThemByEmployee() {
        WorkforceEvent hired = new EmployeeHired("E1", "Ana", "Diaz", "ana@example.com", "OPS", "AGT", LocalDate.of(2026, 1, 5));
        WorkforceEvent punch = new PunchRecorded("P1", "E1", Instant.EPOCH, PunchRecorded.PunchType.IN, "KIOSK-7");

        assertEquals(Topics.EMPLOYEE, hired.topic());
        assertEquals(Topics.PUNCH, punch.topic());
        assertEquals("E1", hired.aggregateId());
        assertEquals("E1", punch.aggregateId());
    }
}
