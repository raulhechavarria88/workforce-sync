package dev.raulh.workforcesync.consumer.idempotency;

import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

/**
 * Remembers which event ids were applied. The insert runs in the same transaction as the
 * projection change, so "applied" and "remembered" commit together.
 */
@Component
public class ProcessedEventStore {

    private final JdbcClient jdbc;

    public ProcessedEventStore(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    /** @return true the first time an event id is seen, false for a redelivery. */
    @Transactional(propagation = Propagation.MANDATORY)
    public boolean markProcessed(UUID eventId, String consumerName) {
        int inserted = jdbc.sql("""
                        INSERT INTO processed_event (event_id, consumer_name, processed_at)
                        VALUES (:eventId, :consumer, now())
                        ON CONFLICT DO NOTHING
                        """)
                .param("eventId", eventId)
                .param("consumer", consumerName)
                .update();
        return inserted == 1;
    }
}
