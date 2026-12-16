package dev.raulh.workforcesync.contract;

/** Kafka header names carried on every workforce event. */
public final class EventHeaders {
    /** Unique id of the event; consumers deduplicate on it. */
    public static final String EVENT_ID = "event-id";
    /** Simple name of the {@link WorkforceEvent} subtype, e.g. {@code EmployeeHired}. */
    public static final String EVENT_TYPE = "event-type";
    /** Monotonic version of the aggregate, lets consumers drop stale updates. */
    public static final String AGGREGATE_VERSION = "aggregate-version";

    private EventHeaders() {}
}
