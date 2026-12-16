package dev.raulh.workforcesync.e2e;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collections;
import java.util.List;

/** Writes small Markdown result files under build/reports/e2e so runs can be compared. */
final class Reports {

    private Reports() {}

    static void write(String fileName, String markdown) {
        Path dir = Path.of(System.getProperty("reports.dir", "build/reports/e2e"));
        try {
            Files.createDirectories(dir);
            Files.writeString(dir.resolve(fileName), markdown);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        System.out.println(markdown);
    }

    /** Nearest-rank percentile of an unsorted list of millisecond values. */
    static long percentile(List<Long> values, double percentile) {
        if (values.isEmpty()) {
            throw new IllegalArgumentException("no values");
        }
        List<Long> sorted = values.stream().sorted().toList();
        int rank = (int) Math.ceil(percentile / 100.0 * sorted.size());
        return sorted.get(Math.max(0, rank - 1));
    }

    static long max(List<Long> values) {
        return Collections.max(values);
    }
}
