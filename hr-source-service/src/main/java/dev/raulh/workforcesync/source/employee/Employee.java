package dev.raulh.workforcesync.source.employee;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import jakarta.persistence.Version;
import java.time.Instant;
import java.time.LocalDate;

@Entity
@Table(name = "employee")
public class Employee {

    @Id
    private String employeeId;
    private String firstName;
    private String lastName;
    private String email;
    private String departmentCode;
    private String jobCode;
    private LocalDate hireDate;
    private LocalDate terminationDate;

    /** Optimistic lock and the aggregate version stamped on every event. */
    @Version
    private Long version;

    /** The legacy batch job polls on this column; the event-driven path does not need it. */
    @Column(nullable = false)
    private Instant updatedAt;

    protected Employee() {}

    public Employee(String employeeId, String firstName, String lastName, String email,
                    String departmentCode, String jobCode, LocalDate hireDate) {
        this.employeeId = employeeId;
        this.firstName = firstName;
        this.lastName = lastName;
        this.email = email;
        this.departmentCode = departmentCode;
        this.jobCode = jobCode;
        this.hireDate = hireDate;
        this.updatedAt = Instant.now();
    }

    public void update(String firstName, String lastName, String email, String departmentCode, String jobCode) {
        requireActive();
        this.firstName = firstName;
        this.lastName = lastName;
        this.email = email;
        this.departmentCode = departmentCode;
        this.jobCode = jobCode;
        this.updatedAt = Instant.now();
    }

    public void terminate(LocalDate terminationDate) {
        requireActive();
        if (terminationDate.isBefore(hireDate)) {
            throw new IllegalArgumentException("Termination date " + terminationDate + " is before hire date " + hireDate);
        }
        this.terminationDate = terminationDate;
        this.updatedAt = Instant.now();
    }

    public boolean isActive() {
        return terminationDate == null;
    }

    public void requireActive() {
        if (!isActive()) {
            throw new IllegalStateException("Employee " + employeeId + " is terminated");
        }
    }

    public String getEmployeeId() { return employeeId; }
    public String getFirstName() { return firstName; }
    public String getLastName() { return lastName; }
    public String getEmail() { return email; }
    public String getDepartmentCode() { return departmentCode; }
    public String getJobCode() { return jobCode; }
    public LocalDate getHireDate() { return hireDate; }
    public LocalDate getTerminationDate() { return terminationDate; }
    /** Starts at 0 once persisted and increases by one with every committed change. */
    public long getVersion() { return version == null ? 0 : version; }
}
