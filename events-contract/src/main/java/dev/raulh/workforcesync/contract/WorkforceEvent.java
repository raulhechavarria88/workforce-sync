package dev.raulh.workforcesync.contract;

/**
 * Every event the HR source publishes. Sealed so consumers get an exhaustive {@code switch}
 * (Java 21 pattern matching) and the compiler flags any event type a consumer forgot to handle.
 */
public sealed interface WorkforceEvent
        permits EmployeeHired, EmployeeUpdated, EmployeeTerminated, ShiftScheduled, ShiftCancelled, PunchRecorded {

    /** The Kafka record key: all events for one aggregate land on one partition, in order. */
    String aggregateId();

    default String topic() {
        return switch (this) {
            case EmployeeHired e -> Topics.EMPLOYEE;
            case EmployeeUpdated e -> Topics.EMPLOYEE;
            case EmployeeTerminated e -> Topics.EMPLOYEE;
            case ShiftScheduled e -> Topics.SCHEDULE;
            case ShiftCancelled e -> Topics.SCHEDULE;
            case PunchRecorded e -> Topics.PUNCH;
        };
    }
}
