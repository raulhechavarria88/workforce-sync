package dev.raulh.workforcesync.source;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;
import org.springframework.scheduling.annotation.EnableScheduling;

/** Stand-in for the HR system of record (think: the HRIS side of an HR/payroll integration). */
@SpringBootApplication
@EnableScheduling
@ConfigurationPropertiesScan
public class HrSourceApplication {
    public static void main(String[] args) {
        SpringApplication.run(HrSourceApplication.class, args);
    }
}
