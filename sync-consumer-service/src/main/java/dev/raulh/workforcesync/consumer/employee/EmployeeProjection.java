package dev.raulh.workforcesync.consumer.employee;

import dev.raulh.workforcesync.contract.EmployeeHired;
import dev.raulh.workforcesync.contract.EmployeeTerminated;
import dev.raulh.workforcesync.contract.EmployeeUpdated;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;

/**
 * Upserts the local copy of an employee. Every write is guarded by aggregate version, so an old
 * event (for example one replayed from the dead-letter topic) can never overwrite newer data.
 */
@Component
public class EmployeeProjection {

    private final JdbcClient jdbc;

    public EmployeeProjection(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    public void apply(EmployeeHired e, long version) {
        upsert(e.employeeId(), e.firstName(), e.lastName(), e.departmentCode(), e.jobCode(), "ACTIVE", version);
    }

    public void apply(EmployeeUpdated e, long version) {
        upsert(e.employeeId(), e.firstName(), e.lastName(), e.departmentCode(), e.jobCode(), "ACTIVE", version);
    }

    public void apply(EmployeeTerminated e, long version) {
        jdbc.sql("""
                        UPDATE employee_projection
                        SET status = 'TERMINATED', source_version = :version, synced_at = now()
                        WHERE employee_id = :id AND source_version < :version
                        """)
                .param("id", e.employeeId())
                .param("version", version)
                .update();
    }

    private void upsert(String id, String first, String last, String dept, String job, String status, long version) {
        jdbc.sql("""
                        INSERT INTO employee_projection
                            (employee_id, first_name, last_name, department_code, job_code, status, source_version, synced_at)
                        VALUES (:id, :first, :last, :dept, :job, :status, :version, now())
                        ON CONFLICT (employee_id) DO UPDATE SET
                            first_name = EXCLUDED.first_name,
                            last_name = EXCLUDED.last_name,
                            department_code = EXCLUDED.department_code,
                            job_code = EXCLUDED.job_code,
                            status = EXCLUDED.status,
                            source_version = EXCLUDED.source_version,
                            synced_at = EXCLUDED.synced_at
                        WHERE employee_projection.source_version < EXCLUDED.source_version
                        """)
                .param("id", id).param("first", first).param("last", last)
                .param("dept", dept).param("job", job).param("status", status).param("version", version)
                .update();
    }
}
