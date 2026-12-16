package dev.raulh.workforcesync.e2e;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import dev.raulh.workforcesync.legacy.LegacySyncProperties;
import dev.raulh.workforcesync.legacy.PollingSyncJob;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Same workload through both integrations. Every employee is moved to another department and back
 * before the next batch run (a temporary assignment, a correction). The event pipeline delivers both
 * changes in order within milliseconds; the polling extract only ever sees the final state.
 */
class BeforeAfterBenchmarkIT extends E2eTestBase {

    @TempDir Path extracts;

    @Test
    void eventsDeliverEveryChangeInMillisecondsWhereTheExtractSeesOnlyFinalStates() throws IOException {
        int employees = Integer.getInteger("benchmark.employees", 200);
        String run = newId("B");
        createLegacyWatermarkTable();
        var legacy = new PollingSyncJob(stack.sourceDb(), new LegacySyncProperties(extracts));

        List<String> ids = new ArrayList<>();
        for (int i = 0; i < employees; i++) {
            ids.add(hire(run + "-E" + i));
        }
        legacy.runOnce(); // last night's run: everything up to now has been extracted

        for (String id : ids) {
            assertThat(put("/api/employees/" + id, updateBody("FIN")).status()).isEqualTo(200);
            assertThat(put("/api/employees/" + id, updateBody("OPS")).status()).isEqualTo(200);
        }
        List<UUID> updateEvents = stack.sourceDb().sql("""
                        SELECT event_id FROM outbox_event
                        WHERE event_type = 'EmployeeUpdated' AND aggregate_id LIKE :prefix
                        """)
                .param("prefix", run + "-E%").query(UUID.class).list();
        int changes = employees * 2;
        assertThat(updateEvents).hasSize(changes);

        await().atMost(Duration.ofMinutes(5)).until(() -> stack.consumerDb()
                .sql("SELECT count(*) FROM processed_event WHERE event_id IN (:ids)").param("ids", updateEvents)
                .query(Integer.class).single() == changes);
        List<Long> eventLag = eventLagMillis(updateEvents);

        long legacyStart = System.nanoTime();
        var extract = legacy.runOnce(); // tonight's run
        long legacyMillis = Duration.ofNanos(System.nanoTime() - legacyStart).toMillis();
        String extractText = Files.readString(extract.file());

        assertThat(extract.rows()).isEqualTo(employees);
        assertThat(extractText).doesNotContain(",FIN,");

        Reports.write("before-after.md", """
                ## Before and after: %d employees, each moved to FIN and back (%d changes)

                | | Nightly polling extract | Events (outbox + Kafka) |
                |---|---|---|
                | Changes that reached downstream | %d of %d (final states only) | %d of %d |
                | Intermediate states lost | %d | 0 |
                | Order of changes per employee | lost | kept (keyed by employee) |
                | Time from change to downstream | until the next run: up to 24 h, about 12 h on average | p50 %,d ms, p95 %,d ms, max %,d ms |
                | Work per sync | one scan of all changed rows (%,d ms this run) | one small outbox insert and publish per change |
                """.formatted(employees, changes,
                extract.rows(), changes, changes, changes,
                changes - extract.rows(),
                Reports.percentile(eventLag, 50), Reports.percentile(eventLag, 95), Reports.max(eventLag),
                legacyMillis));
    }

    /** Outbox write time to the moment the consumer committed the event. Same Postgres server clock for both. */
    private List<Long> eventLagMillis(List<UUID> eventIds) {
        var created = new java.util.HashMap<UUID, java.time.Instant>();
        stack.sourceDb().sql("SELECT event_id, created_at FROM outbox_event WHERE event_id IN (:ids)")
                .param("ids", eventIds)
                .query((rs, i) -> created.put(rs.getObject(1, UUID.class), rs.getTimestamp(2).toInstant()))
                .list();
        return stack.consumerDb().sql("SELECT event_id, processed_at FROM processed_event WHERE event_id IN (:ids)")
                .param("ids", eventIds)
                .query((rs, i) -> Duration.between(created.get(rs.getObject(1, UUID.class)),
                        rs.getTimestamp(2).toInstant()).toMillis())
                .list();
    }

    private void createLegacyWatermarkTable() throws IOException {
        try (InputStream schema = getClass().getResourceAsStream("/schema.sql")) {
            assertThat(schema).as("legacy-batch-sync schema.sql on the classpath").isNotNull();
            stack.sourceDb().sql(new String(schema.readAllBytes(), StandardCharsets.UTF_8)).update();
        }
    }
}
