package dev.raulh.workforcesync.consumer;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * Downstream system that needs workforce data (think: payroll or timekeeping). Keeps its own
 * projection of employees, fed only by events.
 */
@SpringBootApplication
public class SyncConsumerApplication {
    public static void main(String[] args) {
        SpringApplication.run(SyncConsumerApplication.class, args);
    }
}
