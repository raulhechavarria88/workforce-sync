package dev.raulh.workforcesync.source.outbox;

import dev.raulh.workforcesync.contract.EventTypes;
import dev.raulh.workforcesync.contract.WorkforceEvent;
import java.util.UUID;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.databind.json.JsonMapper;

/** Appends an event to the outbox. Must join the caller's transaction, never start its own. */
@Component
public class OutboxWriter {

    private final OutboxRepository outbox;
    private final JsonMapper json;

    public OutboxWriter(OutboxRepository outbox, JsonMapper json) {
        this.outbox = outbox;
        this.json = json;
    }

    @Transactional(propagation = Propagation.MANDATORY)
    public UUID append(WorkforceEvent event, long aggregateVersion) {
        var eventId = UUID.randomUUID();
        outbox.save(new OutboxEvent(eventId, event.topic(), event.aggregateId(), aggregateVersion,
                EventTypes.nameOf(event), json.writeValueAsString(event)));
        return eventId;
    }
}
