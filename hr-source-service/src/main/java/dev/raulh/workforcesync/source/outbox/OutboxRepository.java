package dev.raulh.workforcesync.source.outbox;

import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;

public interface OutboxRepository extends JpaRepository<OutboxEvent, UUID> {

    /**
     * Oldest unpublished events first. SKIP LOCKED lets several relay instances run side by side
     * without publishing the same row twice or blocking each other.
     *
     * <p>Ordering note: with more than one relay instance, two instances can hold rows for the same
     * employee at once. Consumers stay correct because of the aggregate-version guard; run a single
     * relay if strict per-employee delivery order on the topic matters.
     */
    @Query(value = """
            SELECT * FROM outbox_event
            WHERE published_at IS NULL
            ORDER BY created_at, event_id
            LIMIT :batchSize
            FOR UPDATE SKIP LOCKED
            """, nativeQuery = true)
    List<OutboxEvent> lockNextBatch(int batchSize);

    long countByPublishedAtIsNull();

    @Modifying
    @Query("DELETE FROM OutboxEvent e WHERE e.publishedAt IS NOT NULL AND e.publishedAt < :cutoff")
    int deletePublishedBefore(Instant cutoff);

    @Modifying
    @Query("DELETE FROM OutboxEvent e WHERE e.createdAt < :cutoff")
    int deleteCreatedBefore(Instant cutoff);
}
