package dev.raulh.workforcesync.contract;

import java.time.LocalDate;

public record EmployeeTerminated(String employeeId, LocalDate terminationDate, String reasonCode)
        implements WorkforceEvent {

    @Override public String aggregateId() { return employeeId; }
}
