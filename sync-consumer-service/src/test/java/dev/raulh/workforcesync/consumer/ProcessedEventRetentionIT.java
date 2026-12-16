package dev.raulh.workforcesync.consumer;

import static org.assertj.core.api.Assertions.assertThat;

import dev.raulh.workforcesync.consumer.idempotency.ProcessedEventRetentionJob;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

class ProcessedEventRetentionIT extends IntegrationTestBase {

    @Autowired ProcessedEventRetentionJob retention;

    @Test
    void purgesOnlyRowsOlderThanTheRetentionWindow() {
        UUID old = insertProcessed(Instant.now().minus(Duration.ofDays(31)));
        UUID recent = insertProcessed(Instant.now().minus(Duration.ofDays(29)));

        assertThat(retention.purgeExpired()).isGreaterThanOrEqualTo(1);

        assertThat(exists(old)).isFalse();
        assertThat(exists(recent)).isTrue();
    }

    private UUID insertProcessed(Instant at) {
        UUID id = UUID.randomUUID();
        jdbc.sql("INSERT INTO processed_event (event_id, consumer_name, processed_at) VALUES (:id, 'test', :at)")
                .param("id", id).param("at", Timestamp.from(at)).update();
        return id;
    }

    private boolean exists(UUID id) {
        return jdbc.sql("SELECT count(*) FROM processed_event WHERE event_id = :id").param("id", id)
                .query(Integer.class).single() == 1;
    }
}
