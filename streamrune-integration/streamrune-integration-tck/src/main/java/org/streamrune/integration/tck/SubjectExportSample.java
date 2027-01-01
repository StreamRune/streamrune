package org.streamrune.integration.tck;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import java.io.UncheckedIOException;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.streamrune.core.gdpr.SubjectDataCollector;
import org.streamrune.core.gdpr.SubjectExport;
import org.streamrune.core.types.SubjectId;
import org.streamrune.runtime.gdpr.ExportSubjectDataService;

/**
 * A subject's data export an integration's test returns from an HTTP endpoint, and the JSON a
 * client must read there. The export goes through the framework's own JSON mapper, Jackson 2,
 * Jackson 3 or Micronaut Serde; the subject's data is the same document under each of them.
 */
public final class SubjectExportSample {

  /** The subject whose data {@link #export()} holds. */
  public static final SubjectId SUBJECT = SubjectId.of("customer-42");

  /**
   * The sections as JSON: a string outside ASCII, a null, an empty object and array, nesting, a
   * number beyond the integers a double holds exactly, and a decimal beyond a double's precision.
   */
  private static final String SECTIONS =
      """
      {
        "profile": {
          "email": "ada@example.com",
          "name": "Ada \u017dofie \\"Countess\\" Lovelace",
          "nickname": null,
          "newsletter": true,
          "points": 9007199254740993,
          "address": {"lines": ["Main 1", "Praha"], "geo": {}},
          "tags": []
        },
        "orders": [
          {"orderId": "o-1", "total": 1234567890.12345678901234567890, "items": [1, 2.5, null]},
          {"orderId": "o-2", "total": 0.00, "items": []}
        ],
        "consent": "given"
      }
      """;

  /**
   * Parts of the body as text, which a comparison of parsed JSON does not see: the digits of a
   * decimal, trailing zeros included, and the order of the keys of an object.
   */
  private static final List<String> VERBATIM =
      List.of(
          "\"total\":1234567890.12345678901234567890",
          "\"total\":0.00",
          "\"newsletter\":true,\"points\":9007199254740993,\"address\":{\"lines\":");

  private static final ObjectMapper EXACT =
      JsonMapper.builder()
          .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
          .nodeFactory(JsonNodeFactory.withExactBigDecimals(true))
          .build();

  private SubjectExportSample() {}

  /**
   * The export an application's endpoint returns.
   *
   * @return the export of the subject's data
   */
  public static SubjectExport export() {
    return ExportSubjectDataService.builder()
        .collectors(
            List.of(
                collector("profile", profile()),
                collector("orders", orders()),
                collector("consent", "given")))
        .build()
        .export(SUBJECT, null);
  }

  /**
   * Fails unless {@code body} is the export: the subject's id, the time as an ISO-8601 text and the
   * subject's data, no more and no less, with the digits and the key order the collectors gave.
   *
   * @param body the response body a client read
   */
  public static void assertIsTheSubjectsData(String body) {
    JsonNode served = tree(body);
    assertEquals(
        List.of("requestedAt", "sections", "subjectId"),
        served.properties().stream().map(Map.Entry::getKey).sorted().toList(),
        body);
    assertEquals(SUBJECT.value(), served.get("subjectId").textValue(), body);
    assertDoesNotThrow(() -> Instant.parse(served.get("requestedAt").textValue()), body);
    assertEquals(tree(SECTIONS), served.get("sections"), body);
    for (String part : VERBATIM) {
      assertTrue(body.contains(part), () -> part + " is not in " + body);
    }
  }

  private static JsonNode tree(String json) {
    try {
      return EXACT.readTree(json);
    } catch (JsonProcessingException e) {
      throw new UncheckedIOException("not JSON: " + json, e);
    }
  }

  private static Map<String, Object> profile() {
    Map<String, Object> address = new LinkedHashMap<>();
    address.put("lines", List.of("Main 1", "Praha"));
    address.put("geo", Map.of());
    Map<String, Object> profile = new LinkedHashMap<>();
    profile.put("email", "ada@example.com");
    profile.put("name", "Ada \u017dofie \"Countess\" Lovelace");
    profile.put("nickname", null);
    profile.put("newsletter", true);
    profile.put("points", 9007199254740993L);
    profile.put("address", address);
    profile.put("tags", List.of());
    return profile;
  }

  private static List<Object> orders() {
    List<Object> items = new ArrayList<>(List.of(1, 2.5d));
    items.add(null);
    return List.of(
        Map.of(
            "orderId",
            "o-1",
            "total",
            new BigDecimal("1234567890.12345678901234567890"),
            "items",
            items),
        Map.of("orderId", "o-2", "total", new BigDecimal("0.00"), "items", List.of()));
  }

  private static SubjectDataCollector collector(String name, Object data) {
    return new SubjectDataCollector() {
      @Override
      public String name() {
        return name;
      }

      @Override
      public Object collect(SubjectId subjectId) {
        return data;
      }
    };
  }
}
