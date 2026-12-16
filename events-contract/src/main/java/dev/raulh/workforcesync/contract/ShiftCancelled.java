package dev.raulh.workforcesync.contract;

public record ShiftCancelled(String shiftId, String employeeId, String reasonCode) implements WorkforceEvent {

    @Override public String aggregateId() { return employeeId; }
}
