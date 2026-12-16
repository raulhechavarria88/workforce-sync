package dev.raulh.workforcesync.consumer.schedule;

import dev.raulh.workforcesync.contract.ShiftCancelled;
import dev.raulh.workforcesync.contract.ShiftScheduled;
import java.sql.Timestamp;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;

/** Local copy of scheduled shifts, version-guarded like the employee projection. */
@Component
public class ShiftProjection {

    private final JdbcClient jdbc;

    public ShiftProjection(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    public void apply(ShiftScheduled e, long version) {
        jdbc.sql("""
                        INSERT INTO shift_projection
                            (shift_id, employee_id, starts_at, ends_at, location_code, status, source_version, synced_at)
                        VALUES (:id, :employee, :start, :end, :location, 'SCHEDULED', :version, now())
                        ON CONFLICT (shift_id) DO UPDATE SET
                            employee_id = EXCLUDED.employee_id,
                            starts_at = EXCLUDED.starts_at,
                            ends_at = EXCLUDED.ends_at,
                            location_code = EXCLUDED.location_code,
                            status = EXCLUDED.status,
                            source_version = EXCLUDED.source_version,
                            synced_at = EXCLUDED.synced_at
                        WHERE shift_projection.source_version < EXCLUDED.source_version
                        """)
                .param("id", e.shiftId())
                .param("employee", e.employeeId())
                .param("start", Timestamp.from(e.start()))
                .param("end", Timestamp.from(e.end()))
                .param("location", e.locationCode())
                .param("version", version)
                .update();
    }

    public void apply(ShiftCancelled e, long version) {
        jdbc.sql("""
                        UPDATE shift_projection
                        SET status = 'CANCELLED', cancel_reason = :reason, source_version = :version, synced_at = now()
                        WHERE shift_id = :id AND source_version < :version
                        """)
                .param("id", e.shiftId())
                .param("reason", e.reasonCode())
                .param("version", version)
                .update();
    }
}
