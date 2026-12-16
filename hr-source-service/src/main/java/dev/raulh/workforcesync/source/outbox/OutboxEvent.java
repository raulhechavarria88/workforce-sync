package dev.raulh.workforcesync.source.outbox;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import java.time.Instant;
import java.util.UUID;
import org.hibernate.annotations.JdbcTypeCode;
import org.hibernate.type.SqlTypes;

@Entity
@Table(name = "outbox_event")
public class OutboxEvent {

    @Id
    private UUID eventId;
    private String topic;
    private String aggregateId;
    private long aggregateVersion;
    private String eventType;

    @JdbcTypeCode(SqlTypes.JSON)
    @Column(columnDefinition = "jsonb")
    private String payload;

    private Instant createdAt;
    private Instant publishedAt;
    private int attempts;

    protected OutboxEvent() {}

    OutboxEvent(UUID eventId, String topic, String aggregateId, long aggregateVersion, String eventType, String payload) {
        this.eventId = eventId;
        this.topic = topic;
        this.aggregateId = aggregateId;
        this.aggregateVersion = aggregateVersion;
        this.eventType = eventType;
        this.payload = payload;
        this.createdAt = Instant.now();
    }

    void markPublished() { this.publishedAt = Instant.now(); }
    void recordFailedAttempt() { this.attempts++; }

    public UUID getEventId() { return eventId; }
    public String getTopic() { return topic; }
    public String getAggregateId() { return aggregateId; }
    public long getAggregateVersion() { return aggregateVersion; }
    public String getEventType() { return eventType; }
    public String getPayload() { return payload; }
    public Instant getPublishedAt() { return publishedAt; }
    public int getAttempts() { return attempts; }
}
