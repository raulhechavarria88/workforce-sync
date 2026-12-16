package dev.raulh.workforcesync.contract;

import java.time.Instant;

/** A time-clock punch. Immutable once recorded, and by far the highest-volume event. */
public record PunchRecorded(String punchId, String employeeId, Instant punchedAt, PunchType type, String deviceId)
        implements WorkforceEvent {

    public enum PunchType { IN, OUT, BREAK_START, BREAK_END }

    @Override public String aggregateId() { return employeeId; }
}
