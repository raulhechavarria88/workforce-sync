package dev.raulh.workforcesync.e2e;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Tag;
import org.springframework.http.MediaType;
import org.springframework.web.client.RestClient;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

@Tag("integration")
public abstract class E2eTestBase {

    protected static final Duration TIMEOUT = Duration.ofSeconds(60);
    protected static final JsonMapper JSON = JsonMapper.builder().build();

    protected final WorkforceSyncStack stack = WorkforceSyncStack.get();
    private final RestClient http = RestClient.create();

    public record Response(int status, JsonNode body) {}

    protected Response post(String path, Object body) {
        return http.post().uri(stack.sourceUrl() + path).contentType(MediaType.APPLICATION_JSON)
                .body(JSON.writeValueAsString(body))
                .exchange((req, res) -> new Response(res.getStatusCode().value(), read(res.getBody().readAllBytes())));
    }

    protected Response put(String path, Object body) {
        return http.put().uri(stack.sourceUrl() + path).contentType(MediaType.APPLICATION_JSON)
                .body(JSON.writeValueAsString(body))
                .exchange((req, res) -> new Response(res.getStatusCode().value(), read(res.getBody().readAllBytes())));
    }

    protected String hire(String employeeId) {
        var response = post("/api/employees", hireBody(employeeId));
        if (response.status() != 201) {
            throw new IllegalStateException("Hire failed: " + response);
        }
        return employeeId;
    }

    protected static Map<String, Object> hireBody(String employeeId) {
        return Map.of("employeeId", employeeId, "firstName", "Ana", "lastName", "Diaz", "email", "ana@example.com",
                "departmentCode", "OPS", "jobCode", "AGT", "hireDate", "2026-03-01");
    }

    protected static Map<String, Object> updateBody(String department) {
        return Map.of("firstName", "Ana", "lastName", "Diaz", "email", "ana@example.com",
                "departmentCode", department, "jobCode", "AGT");
    }

    protected static String newId(String prefix) {
        return prefix + UUID.randomUUID().toString().substring(0, 8);
    }

    protected int consumerCount(String sql, Map<String, ?> params) {
        return stack.consumerDb().sql(sql).params(params).query(Integer.class).single();
    }

    private static JsonNode read(byte[] body) {
        String text = new String(body, StandardCharsets.UTF_8);
        return text.isBlank() ? null : JSON.readTree(text);
    }
}
