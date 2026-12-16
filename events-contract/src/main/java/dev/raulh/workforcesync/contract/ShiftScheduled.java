package dev.raulh.workforcesync.contract;

import java.time.Instant;

/** A shift was created or rescheduled. Keyed by employee so a person's shifts stay ordered. */
public record ShiftScheduled(String shiftId, String employeeId, Instant start, Instant end, String locationCode)
        implements WorkforceEvent {

    @Override public String aggregateId() { return employeeId; }
}
