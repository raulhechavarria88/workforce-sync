package dev.raulh.workforcesync.source.employee;

import jakarta.validation.constraints.Email;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import java.time.LocalDate;

public final class EmployeeRequests {
    private EmployeeRequests() {}

    public record Hire(@NotBlank String employeeId, @NotBlank String firstName, @NotBlank String lastName,
                       @Email String email, @NotBlank String departmentCode, @NotBlank String jobCode,
                       @NotNull LocalDate hireDate) {}

    public record Update(@NotBlank String firstName, @NotBlank String lastName, @Email String email,
                         @NotBlank String departmentCode, @NotBlank String jobCode) {}

    public record Terminate(LocalDate terminationDate, @NotBlank String reasonCode) {}
}
