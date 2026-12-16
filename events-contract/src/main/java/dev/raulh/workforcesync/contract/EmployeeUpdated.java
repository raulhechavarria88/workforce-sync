package dev.raulh.workforcesync.contract;

/** Full snapshot of the changed employee (state transfer, not a diff), so consumers can upsert. */
public record EmployeeUpdated(
        String employeeId, String firstName, String lastName, String email,
        String departmentCode, String jobCode) implements WorkforceEvent {

    @Override public String aggregateId() { return employeeId; }
}
