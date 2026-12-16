package dev.raulh.workforcesync.source;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import dev.raulh.workforcesync.source.employee.EmployeeRequests;
import dev.raulh.workforcesync.source.employee.EmployeeService;
import dev.raulh.workforcesync.source.outbox.OutboxRepository;
import java.time.Duration;
import java.time.LocalDate;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;

@Tag("integration")
@SpringBootTest
@Import(TestcontainersConfig.class)
class HireToOutboxIT {

    @Autowired EmployeeService employees;
    @Autowired OutboxRepository outbox;

    @Test
    void hiringWritesAnOutboxRowThatTheRelayPublishes() {
        employees.hire(new EmployeeRequests.Hire("E100", "Ana", "Diaz", "ana@example.com", "OPS", "AGT",
                LocalDate.of(2026, 3, 1)));

        assertThat(outbox.findAll()).hasSize(1);
        await().atMost(Duration.ofSeconds(15))
                .untilAsserted(() -> assertThat(outbox.findAll()).allMatch(e -> e.getPublishedAt() != null));
    }
}
