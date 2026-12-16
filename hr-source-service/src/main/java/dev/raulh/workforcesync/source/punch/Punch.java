package dev.raulh.workforcesync.source.punch;

import dev.raulh.workforcesync.contract.PunchRecorded.PunchType;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import java.time.Instant;

/** Immutable once recorded. Corrections are new punches in real timekeeping systems, never edits. */
@Entity
@Table(name = "punch")
public class Punch {

    @Id
    private String punchId;
    private String employeeId;
    private Instant punchedAt;

    @Enumerated(EnumType.STRING)
    private PunchType punchType;

    private String deviceId;
    private Instant receivedAt;

    protected Punch() {}

    Punch(String punchId, String employeeId, Instant punchedAt, PunchType punchType, String deviceId) {
        this.punchId = punchId;
        this.employeeId = employeeId;
        this.punchedAt = punchedAt;
        this.punchType = punchType;
        this.deviceId = deviceId;
        this.receivedAt = Instant.now();
    }

    public String getPunchId() { return punchId; }
    public String getEmployeeId() { return employeeId; }
    public Instant getPunchedAt() { return punchedAt; }
    public PunchType getPunchType() { return punchType; }
    public String getDeviceId() { return deviceId; }
}
