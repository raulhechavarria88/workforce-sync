package dev.raulh.workforcesync.consumer.employee;

import dev.raulh.workforcesync.consumer.idempotency.ProcessedEventStore;
import dev.raulh.workforcesync.contract.EmployeeHired;
import dev.raulh.workforcesync.contract.EmployeeTerminated;
import dev.raulh.workforcesync.contract.EmployeeUpdated;
import dev.raulh.workforcesync.contract.EventHeaders;
import dev.raulh.workforcesync.contract.Topics;
import dev.raulh.workforcesync.contract.WorkforceEvent;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.databind.json.JsonMapper;

@Component
public class EmployeeEventListener {

    static final String CONSUMER_NAME = "employee-projection";
    private static final Logger log = LoggerFactory.getLogger(EmployeeEventListener.class);

    private final ProcessedEventStore processed;
    private final EmployeeProjection projection;
    private final JsonMapper json;

    public EmployeeEventListener(ProcessedEventStore processed, EmployeeProjection projection, JsonMapper json) {
        this.processed = processed;
        this.projection = projection;
        this.json = json;
    }

    @KafkaListener(topics = Topics.EMPLOYEE, groupId = "sync-consumer")
    @Transactional
    public void onEvent(@Payload String payload,
                        @Header(EventHeaders.EVENT_ID) String eventId,
                        @Header(EventHeaders.EVENT_TYPE) String eventType,
                        @Header(EventHeaders.AGGREGATE_VERSION) String aggregateVersion) {

        if (!processed.markProcessed(UUID.fromString(eventId), CONSUMER_NAME)) {
            log.debug("Skipping duplicate event {}", eventId);
            return;
        }

        long version = Long.parseLong(aggregateVersion);
        // Exhaustive over the sealed contract: a new employee event type will not compile until handled here.
        switch (deserialize(eventType, payload)) {
            case EmployeeHired e -> projection.apply(e, version);
            case EmployeeUpdated e -> projection.apply(e, version);
            case EmployeeTerminated e -> projection.apply(e, version);
            case WorkforceEvent other ->
                    throw new UnsupportedEventException("Unexpected event on " + Topics.EMPLOYEE + ": " + eventType);
        }
    }

    private WorkforceEvent deserialize(String eventType, String payload) {
        Class<? extends WorkforceEvent> type = switch (eventType) {
            case "EmployeeHired" -> EmployeeHired.class;
            case "EmployeeUpdated" -> EmployeeUpdated.class;
            case "EmployeeTerminated" -> EmployeeTerminated.class;
            default -> throw new UnsupportedEventException("Unknown event type " + eventType);
        };
        return json.readValue(payload, type);
    }
}
