package dev.raulh.workforcesync.source.schedule;

import java.time.Instant;
import java.util.List;
import org.springframework.data.jpa.repository.JpaRepository;

public interface ShiftRepository extends JpaRepository<Shift, String> {

    List<Shift> findByEmployeeIdAndStatusAndStartsAtGreaterThanEqual(String employeeId, Shift.Status status, Instant from);

    boolean existsByEmployeeIdAndStatusAndStartsAtLessThanAndEndsAtGreaterThanAndShiftIdNot(
            String employeeId, Shift.Status status, Instant endsAt, Instant startsAt, String shiftId);
}
