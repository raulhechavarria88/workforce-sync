package dev.raulh.workforcesync.contract;

import java.time.LocalDate;

public record EmployeeHired(
        String employeeId, String firstName, String lastName, String email,
        String departmentCode, String jobCode, LocalDate hireDate) implements WorkforceEvent {

    @Override public String aggregateId() { return employeeId; }
}
