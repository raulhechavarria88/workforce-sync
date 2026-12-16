package dev.raulh.workforcesync.consumer.listener;

import dev.raulh.workforcesync.contract.EventHeaders;
import java.nio.charset.StandardCharsets;
import java.util.UUID;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.Headers;

/** The contract headers of one record, validated. */
public record EventMetadata(UUID eventId, String eventType, long aggregateVersion) {

    public static EventMetadata from(Headers headers) {
        String eventId = required(headers, EventHeaders.EVENT_ID);
        String eventType = required(headers, EventHeaders.EVENT_TYPE);
        String version = required(headers, EventHeaders.AGGREGATE_VERSION);
        try {
            return new EventMetadata(UUID.fromString(eventId), eventType, Long.parseLong(version));
        } catch (IllegalArgumentException e) {
            throw new PoisonEventException("Malformed event headers: event-id=" + eventId + ", version=" + version, e);
        }
    }

    private static String required(Headers headers, String name) {
        Header header = headers.lastHeader(name);
        if (header == null || header.value() == null || header.value().length == 0) {
            throw new PoisonEventException("Missing required header " + name);
        }
        return new String(header.value(), StandardCharsets.UTF_8);
    }
}
