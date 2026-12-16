package dev.raulh.workforcesync.consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import dev.raulh.workforcesync.consumer.dlt.DeadLetterMetrics;
import dev.raulh.workforcesync.contract.EmployeeHired;
import java.time.LocalDate;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.web.client.RestClient;

class MetricsIT extends IntegrationTestBase {

    @LocalServerPort int port;
    @Autowired DeadLetterMetrics deadLetterMetrics;

    @Test
    void prometheusEndpointExposesProcessingLagAndDeadLetterMetrics() {
        String id = "E" + UUID.randomUUID().toString().substring(0, 8);
        UUID eventId = UUID.randomUUID();
        var event = new EmployeeHired(id, "Ana", "Diaz", null, "OPS", "AGT", LocalDate.of(2026, 3, 1));
        publish(event, 0, eventId);
        publish(event, 0, eventId); // redelivery
        awaitProcessed(eventId);
        deadLetterMetrics.refresh();

        await().atMost(TIMEOUT).untilAsserted(() -> {
            String metrics = scrape();
            assertThat(metrics)
                    .contains("workforce_sync_events_applied_seconds_count{application=\"sync-consumer-service\",type=\"EmployeeHired\"}")
                    .contains("workforce_sync_events_duplicates_total{application=\"sync-consumer-service\",type=\"EmployeeHired\"}")
                    .contains("workforce_sync_dlt_pending{application=\"sync-consumer-service\",topic=\"workforce.punch.v1\"}")
                    .contains("kafka_consumer_fetch_manager_records_lag_max");
        });
    }

    @Test
    void kubernetesProbesAreUp() {
        assertThat(get("/actuator/health/liveness")).contains("\"UP\"");
        assertThat(get("/actuator/health/readiness")).contains("\"UP\"");
    }

    private String scrape() {
        return get("/actuator/prometheus");
    }

    private String get(String path) {
        return RestClient.create().get().uri("http://localhost:" + port + path).retrieve().body(String.class);
    }
}
