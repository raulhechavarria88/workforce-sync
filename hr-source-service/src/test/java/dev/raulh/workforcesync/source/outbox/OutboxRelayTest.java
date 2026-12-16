package dev.raulh.workforcesync.source.outbox;

import static org.assertj.core.api.Assertions.assertThat;

import dev.raulh.workforcesync.contract.EventHeaders;
import dev.raulh.workforcesync.contract.Topics;
import java.nio.charset.StandardCharsets;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class OutboxRelayTest {

    @Test
    void recordIsKeyedByEmployeeAndCarriesDedupHeaders() {
        var id = UUID.randomUUID();
        var event = new OutboxEvent(id, Topics.EMPLOYEE, "E42", 3, "EmployeeUpdated", "{}");

        var record = OutboxRelay.toRecord(event);

        assertThat(record.topic()).isEqualTo(Topics.EMPLOYEE);
        assertThat(record.key()).isEqualTo("E42");
        assertThat(header(record, EventHeaders.EVENT_ID)).isEqualTo(id.toString());
        assertThat(header(record, EventHeaders.EVENT_TYPE)).isEqualTo("EmployeeUpdated");
        assertThat(header(record, EventHeaders.AGGREGATE_VERSION)).isEqualTo("3");
    }

    @Test
    void backoffDoublesPerFailureAndIsCapped() {
        var base = java.time.Duration.ofMillis(500);
        var max = java.time.Duration.ofSeconds(30);

        assertThat(OutboxRelay.backoff(1, base, max)).isEqualTo(java.time.Duration.ofMillis(500));
        assertThat(OutboxRelay.backoff(2, base, max)).isEqualTo(java.time.Duration.ofSeconds(1));
        assertThat(OutboxRelay.backoff(4, base, max)).isEqualTo(java.time.Duration.ofSeconds(4));
        assertThat(OutboxRelay.backoff(7, base, max)).isEqualTo(max);
        assertThat(OutboxRelay.backoff(10_000, base, max)).isEqualTo(max);
    }

    private static String header(org.apache.kafka.clients.producer.ProducerRecord<String, String> r, String name) {
        return new String(r.headers().lastHeader(name).value(), StandardCharsets.UTF_8);
    }
}
