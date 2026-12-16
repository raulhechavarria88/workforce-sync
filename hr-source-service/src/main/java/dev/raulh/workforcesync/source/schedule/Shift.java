package dev.raulh.workforcesync.source.schedule;

import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import jakarta.persistence.Version;
import java.time.Duration;
import java.time.Instant;

@Entity
@Table(name = "shift")
public class Shift {

    /** ASSUMPTION: no shift is longer than 16 hours; longer blocks are almost always data-entry errors. */
    static final Duration MAX_LENGTH = Duration.ofHours(16);

    public enum Status { SCHEDULED, CANCELLED }

    @Id
    private String shiftId;
    private String employeeId;
    private Instant startsAt;
    private Instant endsAt;
    private String locationCode;

    @Enumerated(EnumType.STRING)
    private Status status;

    private String cancelReason;

    @Version
    private Long version;

    protected Shift() {}

    Shift(String shiftId, String employeeId, Instant startsAt, Instant endsAt, String locationCode) {
        this.shiftId = shiftId;
        this.employeeId = employeeId;
        this.status = Status.SCHEDULED;
        reschedule(startsAt, endsAt, locationCode);
    }

    void reschedule(Instant startsAt, Instant endsAt, String locationCode) {
        requireScheduled();
        validateWindow(startsAt, endsAt);
        this.startsAt = startsAt;
        this.endsAt = endsAt;
        this.locationCode = locationCode;
    }

    void cancel(String reasonCode) {
        requireScheduled();
        this.status = Status.CANCELLED;
        this.cancelReason = reasonCode;
    }

    static void validateWindow(Instant startsAt, Instant endsAt) {
        if (!endsAt.isAfter(startsAt)) {
            throw new IllegalArgumentException("Shift must end after it starts");
        }
        if (Duration.between(startsAt, endsAt).compareTo(MAX_LENGTH) > 0) {
            throw new IllegalArgumentException("Shift is longer than " + MAX_LENGTH.toHours() + " hours");
        }
    }

    private void requireScheduled() {
        if (status != Status.SCHEDULED) {
            throw new IllegalStateException("Shift " + shiftId + " is " + status);
        }
    }

    public String getShiftId() { return shiftId; }
    public String getEmployeeId() { return employeeId; }
    public Instant getStartsAt() { return startsAt; }
    public Instant getEndsAt() { return endsAt; }
    public String getLocationCode() { return locationCode; }
    public Status getStatus() { return status; }
    public String getCancelReason() { return cancelReason; }
    public long getVersion() { return version == null ? 0 : version; }
}
