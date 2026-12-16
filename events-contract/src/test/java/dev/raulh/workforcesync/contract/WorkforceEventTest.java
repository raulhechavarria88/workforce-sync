package dev.raulh.workforcesync.contract;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Instant;
import java.time.LocalDate;
import org.junit.jupiter.api.Test;

class WorkforceEventTest {

    @Test
    void routesEventsToTheirTopicAndKeysThemByEmployee() {
        WorkforceEvent hired = new EmployeeHired("E1", "Ana", "Diaz", "ana@example.com", "OPS", "AGT", LocalDate.of(2026, 1, 5));
        WorkforceEvent shift = new ShiftScheduled("S1", "E1", Instant.EPOCH, Instant.EPOCH.plusSeconds(3600), "MIA");
        WorkforceEvent cancel = new ShiftCancelled("S1", "E1", "SICK");
        WorkforceEvent punch = new PunchRecorded("P1", "E1", Instant.EPOCH, PunchRecorded.PunchType.IN, "KIOSK-7");

        assertEquals(Topics.EMPLOYEE, hired.topic());
        assertEquals(Topics.SCHEDULE, shift.topic());
        assertEquals(Topics.SCHEDULE, cancel.topic());
        assertEquals(Topics.PUNCH, punch.topic());
        for (WorkforceEvent event : new WorkforceEvent[] {hired, shift, cancel, punch}) {
            assertEquals("E1", event.aggregateId());
        }
    }

    @Test
    void everyPermittedEventTypeResolvesByItsName() {
        for (Class<?> type : WorkforceEvent.class.getPermittedSubclasses()) {
            assertEquals(type, EventTypes.classFor(type.getSimpleName()).orElseThrow());
        }
    }

    @Test
    void unknownOrMissingTypeNamesResolveToEmpty() {
        assertTrue(EventTypes.classFor("EmployeePromoted").isEmpty());
        assertTrue(EventTypes.classFor(null).isEmpty());
    }

    @Test
    void nameOfMatchesTheHeaderValueConsumersExpect() {
        assertEquals("ShiftCancelled", EventTypes.nameOf(new ShiftCancelled("S1", "E1", "SICK")));
    }

    @Test
    void allListsEachTopicOnce() {
        assertEquals(java.util.Set.of(Topics.EMPLOYEE, Topics.SCHEDULE, Topics.PUNCH), java.util.Set.copyOf(Topics.ALL));
        assertEquals(3, Topics.ALL.size());
    }
}
