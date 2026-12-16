package dev.raulh.workforcesync.consumer;

import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.builder.SpringApplicationBuilder;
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
    /**
     * Each service reads {@code sync-consumer.yml} instead of {@code application.yml}, so both services can
     * share one classpath (the end-to-end tests run them side by side in one JVM).
     */
    public static final String CONFIG_NAME = "sync-consumer";

    public static void main(String[] args) {
        application().run(args);
    }

    public static SpringApplicationBuilder application() {
        return new SpringApplicationBuilder(SyncConsumerApplication.class).properties("spring.config.name=" + CONFIG_NAME);
    }
}
