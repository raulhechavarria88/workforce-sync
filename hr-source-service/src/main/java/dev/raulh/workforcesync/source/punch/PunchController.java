package dev.raulh.workforcesync.source.punch;

import dev.raulh.workforcesync.contract.PunchRecorded.PunchType;
import jakarta.validation.Valid;
import java.time.Instant;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/punches")
public class PunchController {

    private final PunchService service;

    public PunchController(PunchService service) {
        this.service = service;
    }

    public record PunchView(String punchId, String employeeId, Instant punchedAt, PunchType type, String deviceId) {
        static PunchView of(Punch p) {
            return new PunchView(p.getPunchId(), p.getEmployeeId(), p.getPunchedAt(), p.getPunchType(), p.getDeviceId());
        }
    }

    /** 201 for a new punch, 200 when a device retries a punch that was already recorded. */
    @PostMapping
    public ResponseEntity<PunchView> record(@Valid @RequestBody PunchRequest request) {
        var result = service.record(request);
        return ResponseEntity.status(result.created() ? HttpStatus.CREATED : HttpStatus.OK)
                .body(PunchView.of(result.punch()));
    }
}
