package dev.raulh.workforcesync.legacy;

import org.springframework.boot.CommandLineRunner;
import org.springframework.stereotype.Component;

/**
 * Milestone 4 (planned). Will scan {@code employee WHERE updated_at > :lastRun} on a schedule and
 * push the rows downstream, the way many HR integrations still work. Known weaknesses it will
 * demonstrate: sync lag equal to the poll interval, full-table pressure on the source, clock-skew
 * gaps on updated_at, and changes that happen and revert between two runs are never seen.
 */
@Component
public class PollingSyncJob implements CommandLineRunner {
    @Override
    public void run(String... args) {
        // Intentionally empty in the scaffold. See README, Milestone 4.
    }
}
