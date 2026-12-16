package dev.raulh.workforcesync.consumer.listener;

import dev.raulh.workforcesync.consumer.employee.EmployeeProjection;
import dev.raulh.workforcesync.consumer.idempotency.ProcessedEventStore;
import dev.raulh.workforcesync.consumer.punch.PunchProjection;
import dev.raulh.workforcesync.consumer.schedule.ShiftProjection;
import dev.raulh.workforcesync.contract.EmployeeHired;
import dev.raulh.workforcesync.contract.EmployeeTerminated;
import dev.raulh.workforcesync.contract.EmployeeUpdated;
import dev.raulh.workforcesync.contract.EventTypes;
import dev.raulh.workforcesync.contract.PunchRecorded;
import dev.raulh.workforcesync.contract.ShiftCancelled;
import dev.raulh.workforcesync.contract.ShiftScheduled;
import dev.raulh.workforcesync.contract.Topics;
import dev.raulh.workforcesync.contract.WorkforceEvent;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.json.JsonMapper;

/**
 * Single entry point for every workforce topic. Each record is handled in one database
 * transaction: the dedup insert and the projection change commit together or not at all, and the
 * offset is only committed after that transaction succeeds (ack-mode RECORD).
 */
@Component
public class WorkforceEventListener {

    public static final String CONSUMER_NAME = "workforce-projections";
    private static final Logger log = LoggerFactory.getLogger(WorkforceEventListener.class);

    private final ProcessedEventStore processed;
    private final EmployeeProjection employees;
    private final ShiftProjection shifts;
    private final PunchProjection punches;
    private final JsonMapper json;

    public WorkforceEventListener(ProcessedEventStore processed, EmployeeProjection employees,
                                  ShiftProjection shifts, PunchProjection punches, JsonMapper json) {
        this.processed = processed;
        this.employees = employees;
        this.shifts = shifts;
        this.punches = punches;
        this.json = json;
    }

    @KafkaListener(topics = {Topics.EMPLOYEE, Topics.SCHEDULE, Topics.PUNCH}, groupId = "sync-consumer")
    @Transactional
    public void onEvent(ConsumerRecord<String, String> record) {
        EventMetadata meta = EventMetadata.from(record.headers());
        WorkforceEvent event = deserialize(meta, record.value());

        if (!processed.markProcessed(meta.eventId(), CONSUMER_NAME)) {
            log.debug("Skipping duplicate event {} ({})", meta.eventId(), meta.eventType());
            return;
        }

        long version = meta.aggregateVersion();
        // Exhaustive over the sealed contract: a new event type does not compile until it is handled here.
        switch (event) {
            case EmployeeHired e -> employees.apply(e, version);
            case EmployeeUpdated e -> employees.apply(e, version);
            case EmployeeTerminated e -> employees.apply(e, version);
            case ShiftScheduled e -> shifts.apply(e, version);
            case ShiftCancelled e -> shifts.apply(e, version);
            case PunchRecorded e -> punches.apply(e);
        }
    }

    private WorkforceEvent deserialize(EventMetadata meta, String payload) {
        Class<? extends WorkforceEvent> type = EventTypes.classFor(meta.eventType())
                .orElseThrow(() -> new PoisonEventException("Unknown event type " + meta.eventType()));
        if (payload == null || payload.isBlank()) {
            throw new PoisonEventException("Empty payload for event " + meta.eventId());
        }
        try {
            return json.readValue(payload, type);
        } catch (JacksonException e) {
            throw new PoisonEventException("Unreadable " + meta.eventType() + " payload for event " + meta.eventId(), e);
        }
    }
}
