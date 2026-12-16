package dev.raulh.workforcesync.source.employee;

import dev.raulh.workforcesync.contract.EmployeeHired;
import dev.raulh.workforcesync.contract.EmployeeTerminated;
import dev.raulh.workforcesync.contract.EmployeeUpdated;
import dev.raulh.workforcesync.source.outbox.OutboxWriter;
import dev.raulh.workforcesync.source.schedule.ShiftService;
import java.time.LocalDate;
import java.util.NoSuchElementException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/**
 * Each command changes the employee row and writes its event to the outbox in the SAME transaction.
 * Either both commit or neither does, so there is no "saved but never published" gap (no dual write).
 */
@Service
public class EmployeeService {

    private final EmployeeRepository employees;
    private final ShiftService shifts;
    private final OutboxWriter outbox;

    public EmployeeService(EmployeeRepository employees, ShiftService shifts, OutboxWriter outbox) {
        this.employees = employees;
        this.shifts = shifts;
        this.outbox = outbox;
    }

    @Transactional
    public Employee hire(EmployeeRequests.Hire cmd) {
        if (employees.existsById(cmd.employeeId())) {
            throw new IllegalStateException("Employee " + cmd.employeeId() + " already exists");
        }
        var employee = employees.saveAndFlush(new Employee(cmd.employeeId(), cmd.firstName(), cmd.lastName(),
                cmd.email(), cmd.departmentCode(), cmd.jobCode(), cmd.hireDate()));
        outbox.append(new EmployeeHired(employee.getEmployeeId(), employee.getFirstName(), employee.getLastName(),
                employee.getEmail(), employee.getDepartmentCode(), employee.getJobCode(), employee.getHireDate()),
                employee.getVersion());
        return employee;
    }

    @Transactional
    public Employee update(String employeeId, EmployeeRequests.Update cmd) {
        var employee = find(employeeId);
        employee.update(cmd.firstName(), cmd.lastName(), cmd.email(), cmd.departmentCode(), cmd.jobCode());
        employees.flush(); // bump @Version before stamping it on the event
        outbox.append(new EmployeeUpdated(employeeId, employee.getFirstName(), employee.getLastName(),
                employee.getEmail(), employee.getDepartmentCode(), employee.getJobCode()), employee.getVersion());
        return employee;
    }

    @Transactional
    public Employee terminate(String employeeId, EmployeeRequests.Terminate cmd) {
        var employee = find(employeeId);
        employee.terminate(cmd.terminationDate() != null ? cmd.terminationDate() : LocalDate.now());
        employees.flush();
        outbox.append(new EmployeeTerminated(employeeId, employee.getTerminationDate(), cmd.reasonCode()),
                employee.getVersion());
        // Same transaction: the termination and the cancellations it causes are published together.
        shifts.cancelShiftsAfter(employeeId, employee.getTerminationDate(), "EMPLOYEE_TERMINATED");
        return employee;
    }

    @Transactional(readOnly = true)
    public Employee get(String employeeId) {
        return find(employeeId);
    }

    private Employee find(String employeeId) {
        return employees.findById(employeeId)
                .orElseThrow(() -> new NoSuchElementException("Unknown employee " + employeeId));
    }
}
