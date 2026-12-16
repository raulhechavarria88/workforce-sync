package dev.raulh.workforcesync.consumer.employee;

/** A poison message: retrying cannot fix it, so it goes straight to the dead-letter topic. */
public class UnsupportedEventException extends RuntimeException {
    public UnsupportedEventException(String message) {
        super(message);
    }
}
