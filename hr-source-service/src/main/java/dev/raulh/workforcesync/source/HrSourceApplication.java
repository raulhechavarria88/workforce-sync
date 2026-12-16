package dev.raulh.workforcesync.source;

import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;
import org.springframework.scheduling.annotation.EnableScheduling;

/** Stand-in for the HR system of record (think: the HRIS side of an HR/payroll integration). */
@SpringBootApplication
@EnableScheduling
@ConfigurationPropertiesScan
public class HrSourceApplication {
    /**
     * Each service reads {@code hr-source.yml} instead of {@code application.yml}, so both services can
     * share one classpath (the end-to-end tests run them side by side in one JVM).
     */
    public static final String CONFIG_NAME = "hr-source";

    public static void main(String[] args) {
        application().run(args);
    }

    public static SpringApplicationBuilder application() {
        return new SpringApplicationBuilder(HrSourceApplication.class).properties("spring.config.name=" + CONFIG_NAME);
    }
}
