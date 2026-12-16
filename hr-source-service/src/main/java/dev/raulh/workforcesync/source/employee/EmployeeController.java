package dev.raulh.workforcesync.source.employee;

import jakarta.validation.Valid;
import java.time.LocalDate;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/employees")
public class EmployeeController {

    private final EmployeeService service;

    public EmployeeController(EmployeeService service) {
        this.service = service;
    }

    public record EmployeeView(String employeeId, String firstName, String lastName, String departmentCode,
                               String jobCode, LocalDate hireDate, LocalDate terminationDate, long version) {
        static EmployeeView of(Employee e) {
            return new EmployeeView(e.getEmployeeId(), e.getFirstName(), e.getLastName(), e.getDepartmentCode(),
                    e.getJobCode(), e.getHireDate(), e.getTerminationDate(), e.getVersion());
        }
    }

    @GetMapping("/{employeeId}")
    public EmployeeView get(@PathVariable String employeeId) {
        return EmployeeView.of(service.get(employeeId));
    }

    @PostMapping
    @ResponseStatus(HttpStatus.CREATED)
    public EmployeeView hire(@Valid @RequestBody EmployeeRequests.Hire request) {
        return EmployeeView.of(service.hire(request));
    }

    @PutMapping("/{employeeId}")
    public EmployeeView update(@PathVariable String employeeId, @Valid @RequestBody EmployeeRequests.Update request) {
        return EmployeeView.of(service.update(employeeId, request));
    }

    @PostMapping("/{employeeId}/termination")
    public EmployeeView terminate(@PathVariable String employeeId,
                                  @Valid @RequestBody EmployeeRequests.Terminate request) {
        return EmployeeView.of(service.terminate(employeeId, request));
    }
}
