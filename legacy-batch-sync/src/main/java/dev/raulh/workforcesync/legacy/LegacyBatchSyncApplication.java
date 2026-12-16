package dev.raulh.workforcesync.legacy;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;
import org.springframework.scheduling.annotation.EnableScheduling;

/**
 * The "before" picture. Not meant for production: it exists so the README can show what the
 * event-driven version improves (latency, load on the source DB, lost intermediate states).
 */
@SpringBootApplication
@EnableScheduling
@ConfigurationPropertiesScan
public class LegacyBatchSyncApplication {
    public static void main(String[] args) {
        SpringApplication.run(LegacyBatchSyncApplication.class, args);
    }
}
