package dev.raulh.workforcesync.contract;

import java.time.Instant;

/** Milestone 2: time punches. High volume, which is where batch sync hurts most. */
public record PunchRecorded(String punchId, String employeeId, Instant punchedAt, PunchType type, String deviceId)
        implements WorkforceEvent {

    public enum PunchType { IN, OUT, BREAK_START, BREAK_END }

    @Override public String aggregateId() { return employeeId; }
}
