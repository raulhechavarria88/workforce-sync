package dev.raulh.workforcesync.legacy;

import java.util.List;
import java.util.stream.Collectors;

/** RFC 4180 style: quote a field only when it contains a comma, quote, or line break. */
final class CsvWriter {

    private CsvWriter() {}

    static String line(List<?> fields) {
        return fields.stream().map(CsvWriter::field).collect(Collectors.joining(",")) + "\r\n";
    }

    static String field(Object value) {
        if (value == null) {
            return "";
        }
        String text = value.toString();
        if (text.contains(",") || text.contains("\"") || text.contains("\n") || text.contains("\r")) {
            return '"' + text.replace("\"", "\"\"") + '"';
        }
        return text;
    }
}
