package dev.raulh.workforcesync.source.punch;

import dev.raulh.workforcesync.contract.PunchRecorded.PunchType;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;
import java.time.Instant;

public record PunchRequest(@NotBlank @Size(max = 64) String punchId, @NotBlank String employeeId,
                           @NotNull Instant punchedAt, @NotNull PunchType type, @Size(max = 32) String deviceId) {}
