package dev.raulh.workforcesync.contract;

/** Kafka topic names. Versioned so a breaking schema change gets a new topic, not a surprise. */
public final class Topics {
    public static final String EMPLOYEE = "workforce.employee.v1";
    public static final String SCHEDULE = "workforce.schedule.v1";
    public static final String PUNCH = "workforce.punch.v1";

    private Topics() {}
}
