package dev.raulh.workforcesync.legacy;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * The "before" picture. Not meant for production: it exists so the README can show, with numbers,
 * what the event-driven version improves (latency, load on the source DB, missed deletes).
 */
@SpringBootApplication
public class LegacyBatchSyncApplication {
    public static void main(String[] args) {
        SpringApplication.run(LegacyBatchSyncApplication.class, args);
    }
}
