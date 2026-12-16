package dev.raulh.workforcesync.source.employee;

import jakarta.validation.Valid;
import java.util.NoSuchElementException;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.web.bind.annotation.ExceptionHandler;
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
                               String jobCode, long version) {
        static EmployeeView of(Employee e) {
            return new EmployeeView(e.getEmployeeId(), e.getFirstName(), e.getLastName(), e.getDepartmentCode(),
                    e.getJobCode(), e.getVersion());
        }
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

    @ExceptionHandler(NoSuchElementException.class)
    ProblemDetail notFound(NoSuchElementException e) {
        return ProblemDetail.forStatusAndDetail(HttpStatus.NOT_FOUND, e.getMessage());
    }

    @ExceptionHandler(IllegalStateException.class)
    ProblemDetail conflict(IllegalStateException e) {
        return ProblemDetail.forStatusAndDetail(HttpStatus.CONFLICT, e.getMessage());
    }
}
