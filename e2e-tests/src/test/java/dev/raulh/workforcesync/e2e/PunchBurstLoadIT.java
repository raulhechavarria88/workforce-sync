package dev.raulh.workforcesync.e2e;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import dev.raulh.workforcesync.consumer.dlt.DeadLetterReplayService;
import dev.raulh.workforcesync.contract.Topics;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

/**
 * Shift change at 7 AM: every kiosk in the building punches at once. Sends the burst through the
 * HTTP API with high concurrency (including device retries), then checks that downstream holds
 * exactly one row per punch and records throughput and end-to-end latency.
 *
 * <p>Size defaults to 5,000 punches so CI stays fast; run with {@code -Pload.punches=50000} for the full drill.
 */
class PunchBurstLoadIT extends E2eTestBase {

    private static final int EMPLOYEES = 100;
    private static final int CONCURRENCY = 32;
    private static final int RETRY_EVERY = 20;

    @Test
    void burstIsDeliveredExactlyOnceWithMeasuredLatency() throws Exception {
        int punches = Integer.getInteger("load.punches", 5_000);
        String run = newId("L");
        List<String> employees = new ArrayList<>();
        for (int i = 0; i < EMPLOYEES; i++) {
            employees.add(hire(run + "-E" + i));
        }
        long deadLettersBefore = stack.consumerBean(DeadLetterReplayService.class).status(Topics.PUNCH).pending();

        AtomicInteger created = new AtomicInteger();
        AtomicInteger retriedOk = new AtomicInteger();
        Semaphore inFlight = new Semaphore(CONCURRENCY);
        Instant start = Instant.now();
        try (ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Future<?>> tasks = new ArrayList<>(punches);
            for (int i = 0; i < punches; i++) {
                final int n = i;
                inFlight.acquire();
                tasks.add(pool.submit(() -> {
                    try {
                        var body = Map.of("punchId", run + "-P" + n, "employeeId", employees.get(n % EMPLOYEES),
                                "punchedAt", "2026-12-01T12:00:00Z", "type", (n / EMPLOYEES) % 2 == 0 ? "IN" : "OUT",
                                "deviceId", "KIOSK-" + (n % 16));
                        assertThat(post("/api/punches", body).status()).isEqualTo(201);
                        created.incrementAndGet();
                        if (n % RETRY_EVERY == 0) { // the kiosk timed out and sends the same punch again
                            assertThat(post("/api/punches", body).status()).isEqualTo(200);
                            retriedOk.incrementAndGet();
                        }
                    } finally {
                        inFlight.release();
                    }
                }));
            }
            for (Future<?> task : tasks) {
                task.get();
            }
        }
        Duration accepted = Duration.between(start, Instant.now());

        await().atMost(Duration.ofMinutes(10)).pollInterval(Duration.ofMillis(250))
                .until(() -> downstreamCount(run) == punches);
        Duration delivered = Duration.between(start, Instant.now());

        assertThat(created).hasValue(punches);
        assertThat(downstreamCount(run)).isEqualTo(punches);
        assertThat(sourceEvents(run)).as("device retries published nothing extra").isEqualTo(punches);
        assertThat(stack.consumerBean(DeadLetterReplayService.class).status(Topics.PUNCH).pending())
                .isEqualTo(deadLettersBefore);

        List<Long> latencies = latenciesMillis(run);
        Reports.write("punch-burst.md", """
                ## Punch burst

                | Metric | Value |
                |---|---|
                | Punches | %,d (from %d employees, %d concurrent clients) |
                | Device retries (same punch id) | %,d, all answered 200 with no new event |
                | API accepted all punches in | %.1f s (%,.0f punches/s) |
                | Downstream had all punches after | %.1f s (%,.0f punches/s end to end) |
                | End-to-end latency p50 / p95 / max | %,d / %,d / %,d ms |
                | Lost / duplicated / dead-lettered | 0 / 0 / 0 |
                """.formatted(punches, EMPLOYEES, CONCURRENCY, retriedOk.get(),
                seconds(accepted), punches / seconds(accepted), seconds(delivered), punches / seconds(delivered),
                Reports.percentile(latencies, 50), Reports.percentile(latencies, 95), Reports.max(latencies)));
    }

    private int downstreamCount(String run) {
        return consumerCount("SELECT count(*) FROM punch_record WHERE punch_id LIKE :prefix", Map.of("prefix", run + "-P%"));
    }

    private int sourceEvents(String run) {
        return stack.sourceDb().sql("""
                        SELECT count(*) FROM outbox_event
                        WHERE event_type = 'PunchRecorded' AND aggregate_id LIKE :prefix
                        """)
                .param("prefix", run + "-E%").query(Integer.class).single();
    }

    /** Source receipt time to downstream commit time, per punch. Both clocks are this machine's. */
    private List<Long> latenciesMillis(String run) {
        Map<String, Instant> received = new java.util.HashMap<>();
        stack.sourceDb().sql("SELECT punch_id, received_at FROM punch WHERE punch_id LIKE :prefix")
                .param("prefix", run + "-P%")
                .query((rs, i) -> received.put(rs.getString(1), rs.getTimestamp(2).toInstant()))
                .list();
        return stack.consumerDb().sql("SELECT punch_id, synced_at FROM punch_record WHERE punch_id LIKE :prefix")
                .param("prefix", run + "-P%")
                .query((rs, i) -> Duration.between(received.get(rs.getString(1)), rs.getTimestamp(2).toInstant()).toMillis())
                .list();
    }

    private static double seconds(Duration duration) {
        return duration.toMillis() / 1000.0;
    }
}
