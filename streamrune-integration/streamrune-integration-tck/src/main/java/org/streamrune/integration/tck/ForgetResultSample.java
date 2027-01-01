package org.streamrune.integration.tck;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.UncheckedIOException;
import java.util.List;
import org.streamrune.core.types.SubjectId;
import org.streamrune.runtime.gdpr.ForgetResult;
import org.streamrune.runtime.gdpr.ForgetResult.PurgeOutcome;

/**
 * The results of an erasure an integration's test returns from an HTTP endpoint, and the JSON a
 * client must read there. A result goes through the framework's own JSON mapper, Jackson 2, Jackson
 * 3 or Micronaut Serde, and is the same document under each of them, but for a {@code null} detail,
 * which a mapper may leave out.
 */
public final class ForgetResultSample {

  private static final ObjectMapper JSON = new ObjectMapper();

  private ForgetResultSample() {}

  /**
   * A partial erasure: one purger failed and the query cache was not evicted.
   *
   * @return the partial erasure
   */
  public static ForgetResult partial() {
    return new ForgetResult(
        SubjectId.of("customer-42"),
        true,
        List.of(
            new PurgeOutcome("customer-view", true, null),
            new PurgeOutcome("order-view", false, "connection refused")),
        false);
  }

  /**
   * A complete erasure of an application without purgers.
   *
   * @return the complete erasure
   */
  public static ForgetResult withoutPurgers() {
    return new ForgetResult(SubjectId.of("customer-42"), true, List.of(), true);
  }

  /**
   * Fails unless {@code body} is {@link #partial()}.
   *
   * @param body the response body a client read
   */
  public static void assertIsPartial(String body) {
    assertIs(
        """
        {"subjectId": "customer-42", "keyDeleted": true,
         "purgeOutcomes": [
           {"purgerName": "customer-view", "succeeded": true},
           {"purgerName": "order-view", "succeeded": false, "detail": "connection refused"}],
         "queryCacheEvicted": false}
        """,
        body);
  }

  /**
   * Fails unless {@code body} is {@link #withoutPurgers()}, the empty list of outcomes included.
   *
   * @param body the response body a client read
   */
  public static void assertIsWithoutPurgers(String body) {
    assertIs(
        """
        {"subjectId": "customer-42", "keyDeleted": true, "purgeOutcomes": [],
         "queryCacheEvicted": true}
        """,
        body);
  }

  private static void assertIs(String expected, String body) {
    try {
      JsonNode served = JSON.readTree(body);
      for (JsonNode outcome : served.path("purgeOutcomes")) {
        if (outcome.path("detail").isNull()) {
          ((ObjectNode) outcome).remove("detail");
        }
      }
      assertEquals(JSON.readTree(expected), served, body);
    } catch (JsonProcessingException e) {
      throw new UncheckedIOException("not JSON: " + body, e);
    }
  }
}
