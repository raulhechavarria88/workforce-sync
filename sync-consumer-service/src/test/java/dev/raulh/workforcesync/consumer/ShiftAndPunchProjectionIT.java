package dev.raulh.workforcesync.consumer;

import static org.assertj.core.api.Assertions.assertThat;

import dev.raulh.workforcesync.contract.PunchRecorded;
import dev.raulh.workforcesync.contract.PunchRecorded.PunchType;
import dev.raulh.workforcesync.contract.ShiftCancelled;
import dev.raulh.workforcesync.contract.ShiftScheduled;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class ShiftAndPunchProjectionIT extends IntegrationTestBase {

    private static final Instant START = Instant.parse("2026-12-01T13:00:00Z");

    @Test
    void rescheduledThenCancelledShiftEndsCancelledWithLatestTimes() {
        String employee = id("E");
        String shift = id("S");
        publish(new ShiftScheduled(shift, employee, START, START.plusSeconds(8 * 3600), "MIA"), 0);
        publish(new ShiftScheduled(shift, employee, START.plusSeconds(3600), START.plusSeconds(9 * 3600), "FLL"), 1);
        UUID last = publish(new ShiftCancelled(shift, employee, "WEATHER"), 2);

        awaitProcessed(last);
        Map<String, Object> row = jdbc.sql("SELECT * FROM shift_projection WHERE shift_id = :id").param("id", shift)
                .query().singleRow();
        assertThat(row).containsEntry("status", "CANCELLED")
                .containsEntry("cancel_reason", "WEATHER")
                .containsEntry("location_code", "FLL")
                .containsEntry("source_version", 2L);
    }

    @Test
    void lateRescheduleDoesNotResurrectACancelledShift() {
        String employee = id("E");
        String shift = id("S");
        publish(new ShiftScheduled(shift, employee, START, START.plusSeconds(8 * 3600), "MIA"), 0);
        publish(new ShiftCancelled(shift, employee, "WEATHER"), 2);
        UUID late = publish(new ShiftScheduled(shift, employee, START, START.plusSeconds(4 * 3600), "MIA"), 1);

        awaitProcessed(late);
        assertThat(jdbc.sql("SELECT status FROM shift_projection WHERE shift_id = :id").param("id", shift)
                .query(String.class).single()).isEqualTo("CANCELLED");
    }

    @Test
    void punchesAreStoredOnceEvenWhenTheSourceSendsThemTwice() {
        String employee = id("E");
        String punch = id("P");
        var in = new PunchRecorded(punch, employee, START, PunchType.IN, "KIOSK-7");
        publish(in, 0);
        publish(in, 0); // a different event id carrying the same punch, e.g. after a source-side retry
        UUID out = publish(new PunchRecorded(id("P"), employee, START.plusSeconds(8 * 3600), PunchType.OUT, "KIOSK-7"), 0);

        awaitProcessed(out);
        assertThat(jdbc.sql("SELECT punch_type FROM punch_record WHERE employee_id = :e ORDER BY punched_at")
                .param("e", employee).query(String.class).list()).containsExactly("IN", "OUT");
    }

    private static String id(String prefix) {
        return prefix + UUID.randomUUID().toString().substring(0, 8);
    }
}
