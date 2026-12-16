package dev.raulh.workforcesync.source.schedule;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import java.time.Instant;

public final class ShiftRequests {
    private ShiftRequests() {}

    public record Schedule(@NotBlank String shiftId, @NotBlank String employeeId, @NotNull Instant start,
                           @NotNull Instant end, @NotBlank String locationCode) {}

    public record Reschedule(@NotNull Instant start, @NotNull Instant end, @NotBlank String locationCode) {}

    public record Cancel(@NotBlank String reasonCode) {}
}
