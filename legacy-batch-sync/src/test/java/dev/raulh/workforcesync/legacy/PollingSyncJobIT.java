package dev.raulh.workforcesync.legacy;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.List;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.context.ActiveProfiles;
import org.testcontainers.postgresql.PostgreSQLContainer;

/** Runs against the real HR source schema, built from hr-source-service's Flyway migrations. */
@Tag("integration")
@SpringBootTest
@ActiveProfiles("test")
@Import(PollingSyncJobIT.Containers.class)
class PollingSyncJobIT {

    @TestConfiguration(proxyBeanMethods = false)
    static class Containers {
        @Bean
        @ServiceConnection
        PostgreSQLContainer postgres() {
            return new PostgreSQLContainer("postgres:17-alpine");
        }
    }

    @Autowired JdbcClient jdbc;
    @TempDir Path outputDir;

    private Instant now = Instant.parse("2026-12-01T02:00:00Z");

    @BeforeEach
    void cleanTables() {
        jdbc.sql("DELETE FROM legacy_sync_watermark").update();
        jdbc.sql("DELETE FROM employee").update();
    }

    @Test
    void firstRunExtractsEverythingAndLaterRunsOnlyWhatChanged() throws IOException {
        insert("E1", "Ana", now.minus(2, ChronoUnit.HOURS));
        insert("E2", "Luis, Jr.", now.minus(1, ChronoUnit.HOURS));

        var first = job().runOnce();
        assertThat(first.rows()).isEqualTo(2);
        List<String> lines = Files.readAllLines(first.file());
        assertThat(lines.getFirst()).isEqualTo(String.join(",", PollingSyncJob.HEADER));
        assertThat(lines.get(1)).startsWith("E1,Ana,");
        assertThat(lines.get(2)).startsWith("E2,\"Luis, Jr.\",");

        now = now.plus(1, ChronoUnit.DAYS);
        touch("E2", "Luis", now.minus(3, ChronoUnit.HOURS));
        var second = job().runOnce();

        assertThat(second.from()).isEqualTo(first.to());
        assertThat(second.rows()).isEqualTo(1);
        assertThat(Files.readAllLines(second.file()).get(1)).startsWith("E2,Luis,");
    }

    @Test
    void runWithNoChangesWritesAnEmptyExtractAndStillAdvances() throws IOException {
        var first = job().runOnce();
        now = now.plus(1, ChronoUnit.DAYS);
        var second = job().runOnce();

        assertThat(first.rows()).isZero();
        assertThat(Files.readAllLines(first.file())).hasSize(1);
        assertThat(second.from()).isEqualTo(first.to());
    }

    /** The limitation the event-driven version removes: intermediate states never leave the source. */
    @Test
    void changeMadeAndRevertedBetweenRunsIsNeverSeenDownstream() throws IOException {
        insert("E1", "Ana", now.minus(1, ChronoUnit.HOURS));
        job().runOnce();

        now = now.plus(1, ChronoUnit.DAYS);
        // Morning: moved to FIN. Afternoon: moved back to OPS. Payroll for that day used FIN.
        jdbc.sql("UPDATE employee SET department_code = 'FIN', updated_at = :at WHERE employee_id = 'E1'")
                .param("at", java.sql.Timestamp.from(now.minus(10, ChronoUnit.HOURS))).update();
        jdbc.sql("UPDATE employee SET department_code = 'OPS', updated_at = :at WHERE employee_id = 'E1'")
                .param("at", java.sql.Timestamp.from(now.minus(5, ChronoUnit.HOURS))).update();
        var extract = job().runOnce();

        assertThat(extract.rows()).isEqualTo(1);
        assertThat(Files.readString(extract.file())).doesNotContain("FIN");
    }

    @Test
    void noPartialFilesAreLeftBehind() throws IOException {
        insert("E1", "Ana", now.minus(1, ChronoUnit.HOURS));
        job().runOnce();

        try (var files = Files.list(outputDir)) {
            assertThat(files.map(p -> p.getFileName().toString())).allMatch(name -> name.endsWith(".csv"));
        }
    }

    private PollingSyncJob job() {
        return new PollingSyncJob(jdbc, new LegacySyncProperties(outputDir), Clock.fixed(now, ZoneOffset.UTC));
    }

    private void insert(String id, String firstName, Instant updatedAt) {
        jdbc.sql("""
                        INSERT INTO employee (employee_id, first_name, last_name, email, department_code, job_code,
                                              hire_date, version, updated_at)
                        VALUES (:id, :first, 'Diaz', NULL, 'OPS', 'AGT', DATE '2026-03-01', 0, :at)
                        """)
                .param("id", id).param("first", firstName).param("at", java.sql.Timestamp.from(updatedAt)).update();
    }

    private void touch(String id, String firstName, Instant updatedAt) {
        jdbc.sql("UPDATE employee SET first_name = :first, updated_at = :at WHERE employee_id = :id")
                .param("id", id).param("first", firstName).param("at", java.sql.Timestamp.from(updatedAt)).update();
    }
}
