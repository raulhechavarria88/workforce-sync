package dev.raulh.workforcesync.consumer.dlt;

import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/**
 * Operator endpoints for dead letters. In a real deployment these sit behind admin auth; this demo
 * leaves security out to keep the focus on the replay mechanics.
 */
@RestController
@RequestMapping("/admin/dead-letters")
public class DeadLetterController {

    private final DeadLetterReplayService replay;

    public DeadLetterController(DeadLetterReplayService replay) {
        this.replay = replay;
    }

    @GetMapping("/{topic}")
    public DeadLetterReplayService.DeadLetterStatus status(@PathVariable String topic) {
        return replay.status(topic);
    }

    @PostMapping("/{topic}/replay")
    public DeadLetterReplayService.ReplayResult replay(@PathVariable String topic,
                                                       @RequestParam(defaultValue = "100") int limit) {
        return replay.replay(topic, limit);
    }

    @ExceptionHandler(IllegalArgumentException.class)
    ProblemDetail badRequest(IllegalArgumentException e) {
        return ProblemDetail.forStatusAndDetail(HttpStatus.BAD_REQUEST, e.getMessage());
    }

    @ExceptionHandler(IllegalStateException.class)
    ProblemDetail conflict(IllegalStateException e) {
        return ProblemDetail.forStatusAndDetail(HttpStatus.CONFLICT, e.getMessage());
    }
}
