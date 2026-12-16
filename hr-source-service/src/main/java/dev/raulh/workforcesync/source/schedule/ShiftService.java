package dev.raulh.workforcesync.source.schedule;

import dev.raulh.workforcesync.contract.ShiftCancelled;
import dev.raulh.workforcesync.contract.ShiftScheduled;
import dev.raulh.workforcesync.source.employee.EmployeeRepository;
import dev.raulh.workforcesync.source.outbox.OutboxWriter;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.List;
import java.util.NoSuchElementException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class ShiftService {

    private final ShiftRepository shifts;
    private final EmployeeRepository employees;
    private final OutboxWriter outbox;

    public ShiftService(ShiftRepository shifts, EmployeeRepository employees, OutboxWriter outbox) {
        this.shifts = shifts;
        this.employees = employees;
        this.outbox = outbox;
    }

    @Transactional
    public Shift schedule(ShiftRequests.Schedule cmd) {
        if (shifts.existsById(cmd.shiftId())) {
            throw new IllegalStateException("Shift " + cmd.shiftId() + " already exists");
        }
        requireActiveEmployee(cmd.employeeId());
        Shift.validateWindow(cmd.start(), cmd.end());
        requireNoOverlap(cmd.employeeId(), cmd.start(), cmd.end(), cmd.shiftId());
        var shift = shifts.saveAndFlush(new Shift(cmd.shiftId(), cmd.employeeId(), cmd.start(), cmd.end(), cmd.locationCode()));
        publishScheduled(shift);
        return shift;
    }

    @Transactional
    public Shift reschedule(String shiftId, ShiftRequests.Reschedule cmd) {
        var shift = find(shiftId);
        requireActiveEmployee(shift.getEmployeeId());
        Shift.validateWindow(cmd.start(), cmd.end());
        requireNoOverlap(shift.getEmployeeId(), cmd.start(), cmd.end(), shiftId);
        shift.reschedule(cmd.start(), cmd.end(), cmd.locationCode());
        shifts.flush();
        publishScheduled(shift);
        return shift;
    }

    @Transactional
    public Shift cancel(String shiftId, ShiftRequests.Cancel cmd) {
        var shift = find(shiftId);
        cancel(shift, cmd.reasonCode());
        return shift;
    }

    /** Cancels every scheduled shift that starts after the given day (UTC). Joins the caller's transaction. */
    @Transactional
    public List<Shift> cancelShiftsAfter(String employeeId, LocalDate lastDay, String reasonCode) {
        Instant from = lastDay.plusDays(1).atStartOfDay(ZoneOffset.UTC).toInstant();
        var future = shifts.findByEmployeeIdAndStatusAndStartsAtGreaterThanEqual(employeeId, Shift.Status.SCHEDULED, from);
        future.forEach(shift -> cancel(shift, reasonCode));
        return future;
    }

    @Transactional(readOnly = true)
    public Shift get(String shiftId) {
        return find(shiftId);
    }

    private void cancel(Shift shift, String reasonCode) {
        shift.cancel(reasonCode);
        shifts.flush();
        outbox.append(new ShiftCancelled(shift.getShiftId(), shift.getEmployeeId(), reasonCode), shift.getVersion());
    }

    private void publishScheduled(Shift shift) {
        outbox.append(new ShiftScheduled(shift.getShiftId(), shift.getEmployeeId(), shift.getStartsAt(),
                shift.getEndsAt(), shift.getLocationCode()), shift.getVersion());
    }

    private void requireActiveEmployee(String employeeId) {
        employees.findById(employeeId)
                .orElseThrow(() -> new NoSuchElementException("Unknown employee " + employeeId))
                .requireActive();
    }

    private void requireNoOverlap(String employeeId, Instant start, Instant end, String shiftId) {
        if (shifts.existsByEmployeeIdAndStatusAndStartsAtLessThanAndEndsAtGreaterThanAndShiftIdNot(
                employeeId, Shift.Status.SCHEDULED, end, start, shiftId)) {
            throw new IllegalStateException("Employee " + employeeId + " already has a shift in that window");
        }
    }

    private Shift find(String shiftId) {
        return shifts.findById(shiftId).orElseThrow(() -> new NoSuchElementException("Unknown shift " + shiftId));
    }
}
