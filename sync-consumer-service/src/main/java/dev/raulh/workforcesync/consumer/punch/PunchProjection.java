package dev.raulh.workforcesync.consumer.punch;

import dev.raulh.workforcesync.contract.PunchRecorded;
import java.sql.Timestamp;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;

/** Punches never change once recorded, so the punch id alone makes the insert idempotent. */
@Component
public class PunchProjection {

    private final JdbcClient jdbc;

    public PunchProjection(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    public void apply(PunchRecorded e) {
        jdbc.sql("""
                        INSERT INTO punch_record (punch_id, employee_id, punched_at, punch_type, device_id, synced_at)
                        VALUES (:id, :employee, :at, :type, :device, now())
                        ON CONFLICT (punch_id) DO NOTHING
                        """)
                .param("id", e.punchId())
                .param("employee", e.employeeId())
                .param("at", Timestamp.from(e.punchedAt()))
                .param("type", e.type().name())
                .param("device", e.deviceId())
                .update();
    }
}
