package dev.raulh.workforcesync.source.punch;

import dev.raulh.workforcesync.contract.PunchRecorded;
import dev.raulh.workforcesync.source.employee.EmployeeRepository;
import dev.raulh.workforcesync.source.outbox.OutboxWriter;
import java.time.Clock;
import java.time.Duration;
import java.util.NoSuchElementException;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class PunchService {

    /** ASSUMPTION: device clocks may run slightly fast; anything further ahead is rejected as bad data. */
    static final Duration MAX_CLOCK_SKEW = Duration.ofMinutes(5);

    public record Result(Punch punch, boolean created) {}

    private final PunchRepository punches;
    private final EmployeeRepository employees;
    private final OutboxWriter outbox;
    private final Clock clock;

    @Autowired
    public PunchService(PunchRepository punches, EmployeeRepository employees, OutboxWriter outbox) {
        this(punches, employees, outbox, Clock.systemUTC());
    }

    PunchService(PunchRepository punches, EmployeeRepository employees, OutboxWriter outbox, Clock clock) {
        this.punches = punches;
        this.employees = employees;
        this.outbox = outbox;
        this.clock = clock;
    }

    /**
     * Idempotent on the device-generated punch id: a clock that retries after a timeout gets the
     * original punch back and no second event is published.
     */
    @Transactional
    public Result record(PunchRequest cmd) {
        var existing = punches.findById(cmd.punchId());
        if (existing.isPresent()) {
            var punch = existing.get();
            if (!punch.getEmployeeId().equals(cmd.employeeId())) {
                throw new IllegalStateException("Punch " + cmd.punchId() + " belongs to another employee");
            }
            return new Result(punch, false);
        }
        if (cmd.punchedAt().isAfter(clock.instant().plus(MAX_CLOCK_SKEW))) {
            throw new IllegalArgumentException("Punch time " + cmd.punchedAt() + " is in the future");
        }
        employees.findById(cmd.employeeId())
                .orElseThrow(() -> new NoSuchElementException("Unknown employee " + cmd.employeeId()))
                .requireActive();

        var punch = punches.save(new Punch(cmd.punchId(), cmd.employeeId(), cmd.punchedAt(), cmd.type(), cmd.deviceId()));
        outbox.append(new PunchRecorded(punch.getPunchId(), punch.getEmployeeId(), punch.getPunchedAt(),
                punch.getPunchType(), punch.getDeviceId()), 0);
        return new Result(punch, true);
    }
}
