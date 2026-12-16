package dev.raulh.workforcesync.legacy;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.io.Writer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.sql.Timestamp;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.List;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

/**
 * The integration being replaced: on a schedule, select employees whose {@code updated_at} moved
 * since the last run and write them to a CSV extract for the downstream system to load.
 *
 * <p>Known weaknesses, kept on purpose so they can be measured against the event-driven version:
 * <ul>
 *   <li>Downstream lag is up to one full interval (a day, for a nightly run).</li>
 *   <li>Only the latest state is seen: a change that is made and reverted between runs never
 *       reaches downstream, and neither does the order of changes.</li>
 *   <li>Rows deleted at the source are invisible to a timestamp scan.</li>
 *   <li>A transaction that stamps {@code updated_at} before the scan but commits after it is
 *       skipped for good, because the next run starts after that timestamp.</li>
 *   <li>Every run scans the source table, competing with the HR application for database time.</li>
 * </ul>
 */
@Component
public class PollingSyncJob {

    static final String JOB_NAME = "employee-extract";
    static final List<String> HEADER = List.of("employee_id", "first_name", "last_name", "email", "department_code",
            "job_code", "hire_date", "termination_date", "updated_at");
    private static final DateTimeFormatter FILE_STAMP =
            DateTimeFormatter.ofPattern("yyyyMMdd'T'HHmmssSSS'Z'").withZone(ZoneOffset.UTC);
    private static final Logger log = LoggerFactory.getLogger(PollingSyncJob.class);

    public record ExtractResult(Path file, int rows, Instant from, Instant to) {}

    private final JdbcClient jdbc;
    private final LegacySyncProperties properties;
    private final Clock clock;

    @Autowired
    public PollingSyncJob(JdbcClient jdbc, LegacySyncProperties properties) {
        this(jdbc, properties, Clock.systemUTC());
    }

    PollingSyncJob(JdbcClient jdbc, LegacySyncProperties properties, Clock clock) {
        this.jdbc = jdbc;
        this.properties = properties;
        this.clock = clock;
    }

    @Scheduled(cron = "${legacy-sync.cron:0 0 2 * * *}")
    public void scheduledRun() {
        runOnce();
    }

    /**
     * Extracts rows changed in (last watermark, now]. The watermark row is locked for the run, so two
     * overlapping runs cannot both extract the same window, and it only advances if the file was written.
     */
    @Transactional
    public ExtractResult runOnce() {
        Instant from = lockWatermark();
        Instant to = clock.instant();
        List<List<Object>> rows = jdbc.sql("""
                        SELECT employee_id, first_name, last_name, email, department_code, job_code,
                               hire_date, termination_date, updated_at
                        FROM employee
                        WHERE updated_at > :from AND updated_at <= :to
                        ORDER BY updated_at, employee_id
                        """)
                .param("from", Timestamp.from(from))
                .param("to", Timestamp.from(to))
                .query((rs, i) -> List.<Object>of(
                        rs.getString("employee_id"), rs.getString("first_name"), rs.getString("last_name"),
                        nullable(rs.getString("email")), rs.getString("department_code"), rs.getString("job_code"),
                        rs.getDate("hire_date").toLocalDate(),
                        nullable(rs.getDate("termination_date") == null ? null : rs.getDate("termination_date").toLocalDate()),
                        rs.getTimestamp("updated_at").toInstant()))
                .list();

        Path file = write(rows, to);
        jdbc.sql("UPDATE legacy_sync_watermark SET last_run_to = :to WHERE job_name = :job")
                .param("to", Timestamp.from(to)).param("job", JOB_NAME).update();
        log.info("Extracted {} employees changed between {} and {} to {}", rows.size(), from, to, file);
        return new ExtractResult(file, rows.size(), from, to);
    }

    private Instant lockWatermark() {
        jdbc.sql("""
                        INSERT INTO legacy_sync_watermark (job_name, last_run_to)
                        VALUES (:job, TIMESTAMPTZ 'epoch')
                        ON CONFLICT (job_name) DO NOTHING
                        """)
                .param("job", JOB_NAME).update();
        return jdbc.sql("SELECT last_run_to FROM legacy_sync_watermark WHERE job_name = :job FOR UPDATE")
                .param("job", JOB_NAME).query(Timestamp.class).single().toInstant();
    }

    /** Written to a temp file and moved into place, so the downstream loader never reads half a file. */
    private Path write(List<List<Object>> rows, Instant to) {
        try {
            Path dir = Files.createDirectories(properties.outputDir());
            Path target = dir.resolve("employees-" + FILE_STAMP.format(to) + ".csv");
            Path temp = Files.createTempFile(dir, "employees-", ".csv.part");
            try (Writer out = Files.newBufferedWriter(temp, StandardCharsets.UTF_8)) {
                out.write(CsvWriter.line(HEADER));
                for (List<Object> row : rows) {
                    out.write(CsvWriter.line(row));
                }
            }
            return Files.move(temp, target, StandardCopyOption.ATOMIC_MOVE);
        } catch (IOException e) {
            throw new UncheckedIOException("Could not write extract", e);
        }
    }

    private static Object nullable(Object value) {
        return value == null ? "" : value;
    }
}
