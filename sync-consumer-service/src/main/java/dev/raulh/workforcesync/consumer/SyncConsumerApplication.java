package dev.raulh.workforcesync.consumer;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;
import org.springframework.scheduling.annotation.EnableScheduling;

/**
 * Downstream system that needs workforce data (think: payroll or timekeeping). Keeps its own
 * projections of employees, shifts and punches, fed only by events.
 */
@SpringBootApplication
@EnableScheduling
@ConfigurationPropertiesScan
public class SyncConsumerApplication {
    public static void main(String[] args) {
        SpringApplication.run(SyncConsumerApplication.class, args);
    }
}
