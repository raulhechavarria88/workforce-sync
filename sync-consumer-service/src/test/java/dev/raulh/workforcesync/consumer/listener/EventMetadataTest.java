package dev.raulh.workforcesync.consumer.listener;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.raulh.workforcesync.contract.EventHeaders;
import java.nio.charset.StandardCharsets;
import java.util.UUID;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.junit.jupiter.api.Test;

class EventMetadataTest {

    @Test
    void readsAllContractHeaders() {
        UUID id = UUID.randomUUID();
        var meta = EventMetadata.from(headers(id.toString(), "EmployeeHired", "7"));

        assertThat(meta).isEqualTo(new EventMetadata(id, "EmployeeHired", 7));
    }

    @Test
    void missingHeaderIsPoison() {
        var headers = new RecordHeaders();
        headers.add(EventHeaders.EVENT_TYPE, bytes("EmployeeHired"));

        assertThatThrownBy(() -> EventMetadata.from(headers))
                .isInstanceOf(PoisonEventException.class)
                .hasMessageContaining(EventHeaders.EVENT_ID);
    }

    @Test
    void emptyHeaderIsPoison() {
        assertThatThrownBy(() -> EventMetadata.from(headers("", "EmployeeHired", "1")))
                .isInstanceOf(PoisonEventException.class);
    }

    @Test
    void malformedIdOrVersionIsPoison() {
        assertThatThrownBy(() -> EventMetadata.from(headers("not-a-uuid", "EmployeeHired", "1")))
                .isInstanceOf(PoisonEventException.class);
        assertThatThrownBy(() -> EventMetadata.from(headers(UUID.randomUUID().toString(), "EmployeeHired", "v1")))
                .isInstanceOf(PoisonEventException.class);
    }

    @Test
    void lastHeaderWinsWhenAHeaderIsRepeated() {
        UUID id = UUID.randomUUID();
        var headers = headers(id.toString(), "EmployeeHired", "1");
        headers.add(EventHeaders.AGGREGATE_VERSION, bytes("2"));

        assertThat(EventMetadata.from(headers).aggregateVersion()).isEqualTo(2);
    }

    private static RecordHeaders headers(String id, String type, String version) {
        var headers = new RecordHeaders();
        headers.add(EventHeaders.EVENT_ID, bytes(id));
        headers.add(EventHeaders.EVENT_TYPE, bytes(type));
        headers.add(EventHeaders.AGGREGATE_VERSION, bytes(version));
        return headers;
    }

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }
}
