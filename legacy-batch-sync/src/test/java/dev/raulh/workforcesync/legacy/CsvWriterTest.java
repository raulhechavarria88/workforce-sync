package dev.raulh.workforcesync.legacy;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Arrays;
import org.junit.jupiter.api.Test;

class CsvWriterTest {

    @Test
    void plainFieldsAreWrittenAsIs() {
        assertThat(CsvWriter.line(Arrays.asList("E1", "Ana", 42))).isEqualTo("E1,Ana,42\r\n");
    }

    @Test
    void fieldsWithSeparatorsQuotesOrLineBreaksAreQuoted() {
        assertThat(CsvWriter.field("Diaz, Jr.")).isEqualTo("\"Diaz, Jr.\"");
        assertThat(CsvWriter.field("O\"Neil")).isEqualTo("\"O\"\"Neil\"");
        assertThat(CsvWriter.field("two\nlines")).isEqualTo("\"two\nlines\"");
    }

    @Test
    void nullIsAnEmptyField() {
        assertThat(CsvWriter.line(Arrays.asList("E1", null, "x"))).isEqualTo("E1,,x\r\n");
    }
}
