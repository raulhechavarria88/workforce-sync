package dev.raulh.workforcesync.contract;

import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import java.io.IOException;
import java.io.InputStream;
import java.lang.reflect.ParameterizedType;
import java.lang.reflect.RecordComponent;
import java.lang.reflect.Type;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;

/**
 * Guards the wire contract against accidental breaking changes. The committed snapshot lists every
 * field of every event and every enum value; this test compares the code against it.
 *
 * <ul>
 *   <li>Removing or retyping a field, removing an event, or changing enum values breaks consumers
 *       already deployed: the test fails and the change belongs on a new {@code .v2} topic (ADR 4).</li>
 *   <li>Adding a field or an event is compatible, but still fails until the snapshot is updated, so
 *       every contract change is a deliberate, reviewed diff. Update it with
 *       {@code ./gradlew :events-contract:test -Pcontract.updateSnapshot=true}.</li>
 * </ul>
 */
class ContractCompatibilityTest {

    private static final String SNAPSHOT = "contract-snapshot.txt";

    @Test
    void contractMatchesTheCommittedSnapshot() throws IOException {
        Set<String> current = describeContract();
        if (Boolean.getBoolean("contract.updateSnapshot")) {
            Path file = Path.of("src/test/resources", SNAPSHOT);
            Files.writeString(file, String.join("\n", current) + "\n");
            return;
        }
        Set<String> snapshot = loadSnapshot();

        Set<String> removed = new TreeSet<>(snapshot);
        removed.removeAll(current);
        Set<String> added = new TreeSet<>(current);
        added.removeAll(snapshot);

        List<String> breaking = new ArrayList<>(removed);
        added.stream().filter(line -> line.startsWith("enum ")).forEach(breaking::add);
        if (!breaking.isEmpty()) {
            fail("Breaking contract change; publish it on a new .v2 topic instead (see docs/adr/0004):\n  "
                    + String.join("\n  ", breaking) + (added.isEmpty() ? "" : "\nAdded:\n  " + String.join("\n  ", added)));
        }
        if (!added.isEmpty()) {
            fail("Compatible contract change. Review it, then update the snapshot with "
                    + "./gradlew :events-contract:test -Pcontract.updateSnapshot=true\n  " + String.join("\n  ", added));
        }
    }

    @Test
    void everyFieldTypeIsOneTheConsumersKnowHowToRead() {
        Set<String> supported = Set.of("String", "Instant", "LocalDate", "PunchType");
        for (String line : describeContract()) {
            if (!line.startsWith("enum ")) {
                String type = line.substring(line.indexOf(": ") + 2);
                assertTrue(supported.contains(type), () -> "Unsupported field type in " + line);
            }
        }
    }

    static Set<String> describeContract() {
        Set<String> lines = new TreeSet<>();
        for (Class<?> event : WorkforceEvent.class.getPermittedSubclasses()) {
            for (RecordComponent component : event.getRecordComponents()) {
                lines.add(event.getSimpleName() + "." + component.getName() + ": " + typeName(component.getGenericType()));
                if (component.getType().isEnum()) {
                    lines.add("enum " + event.getSimpleName() + "." + component.getType().getSimpleName() + ": "
                            + Arrays.stream(component.getType().getEnumConstants()).map(Object::toString)
                                    .collect(Collectors.joining(",")));
                }
            }
        }
        return lines;
    }

    private static String typeName(Type type) {
        if (type instanceof ParameterizedType parameterized) {
            return ((Class<?>) parameterized.getRawType()).getSimpleName() + Arrays.stream(parameterized.getActualTypeArguments())
                    .map(ContractCompatibilityTest::typeName).collect(Collectors.joining(",", "<", ">"));
        }
        return ((Class<?>) type).getSimpleName();
    }

    private static Set<String> loadSnapshot() throws IOException {
        try (InputStream in = ContractCompatibilityTest.class.getResourceAsStream("/" + SNAPSHOT)) {
            if (in == null) {
                fail("Missing " + SNAPSHOT + "; create it with -Pcontract.updateSnapshot=true");
            }
            return new String(in.readAllBytes(), StandardCharsets.UTF_8).lines()
                    .map(String::strip).filter(l -> !l.isEmpty() && !l.startsWith("#"))
                    .collect(Collectors.toCollection(TreeSet::new));
        }
    }
}
