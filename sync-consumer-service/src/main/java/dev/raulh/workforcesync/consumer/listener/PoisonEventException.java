package dev.raulh.workforcesync.consumer.listener;

/**
 * A record that can never be processed as it is (missing headers, unknown type, unreadable
 * payload). Retrying cannot help, so the error handler sends it straight to the dead-letter topic.
 */
public class PoisonEventException extends RuntimeException {
    public PoisonEventException(String message) {
        super(message);
    }

    public PoisonEventException(String message, Throwable cause) {
        super(message, cause);
    }
}
