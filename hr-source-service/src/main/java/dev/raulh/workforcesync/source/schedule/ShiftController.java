package dev.raulh.workforcesync.source.schedule;

import jakarta.validation.Valid;
import java.time.Instant;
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
@RequestMapping("/api/shifts")
public class ShiftController {

    private final ShiftService service;

    public ShiftController(ShiftService service) {
        this.service = service;
    }

    public record ShiftView(String shiftId, String employeeId, Instant start, Instant end, String locationCode,
                            Shift.Status status, String cancelReason, long version) {
        static ShiftView of(Shift s) {
            return new ShiftView(s.getShiftId(), s.getEmployeeId(), s.getStartsAt(), s.getEndsAt(),
                    s.getLocationCode(), s.getStatus(), s.getCancelReason(), s.getVersion());
        }
    }

    @GetMapping("/{shiftId}")
    public ShiftView get(@PathVariable String shiftId) {
        return ShiftView.of(service.get(shiftId));
    }

    @PostMapping
    @ResponseStatus(HttpStatus.CREATED)
    public ShiftView schedule(@Valid @RequestBody ShiftRequests.Schedule request) {
        return ShiftView.of(service.schedule(request));
    }

    @PutMapping("/{shiftId}")
    public ShiftView reschedule(@PathVariable String shiftId, @Valid @RequestBody ShiftRequests.Reschedule request) {
        return ShiftView.of(service.reschedule(shiftId, request));
    }

    @PostMapping("/{shiftId}/cancellation")
    public ShiftView cancel(@PathVariable String shiftId, @Valid @RequestBody ShiftRequests.Cancel request) {
        return ShiftView.of(service.cancel(shiftId, request));
    }
}
