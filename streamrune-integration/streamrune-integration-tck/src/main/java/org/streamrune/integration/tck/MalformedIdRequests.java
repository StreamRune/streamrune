package org.streamrune.integration.tck;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.List;
import java.util.Map;
import java.util.Objects;
import org.streamrune.core.types.AggregateId;

/**
 * The requests every integration answers alike when a client sends an id that UTF-8 cannot write:
 * text with half of a surrogate pair, which only a JSON body can carry, as the escape {@code
 * \ud83d}. The request is refused as a bad one and no command runs, whichever of the two ways the
 * application builds the id.
 *
 * <p>An application of the framework under test serves two routes, each a {@code POST} that
 * executes {@link ContractBeans.ContractCommand} and answers {@code 200}:
 *
 * <ul>
 *   <li>{@value #TYPED_PATH} reads the body as a {@link TypedRequest}. The framework's JSON binding
 *       meets the refusal of {@link AggregateId}, and its own answer to a body it cannot bind is
 *       expected.
 *   <li>{@value #TEXT_PATH} reads it as a {@link TextRequest}. The id extractor of the command's
 *       registration meets the refusal inside the command bus, and the application's handler of
 *       {@link IllegalArgumentException}, which answers {@code 400}, is expected to receive it.
 * </ul>
 */
public final class MalformedIdRequests {

  /** The route whose request type holds the id type. */
  public static final String TYPED_PATH = "/contract/typed-ids";

  /** The route whose request type holds a string. */
  public static final String TEXT_PATH = "/contract/text-ids";

  private MalformedIdRequests() {}

  /**
   * The body of {@value #TYPED_PATH}.
   *
   * @param id the aggregate id
   */
  public record TypedRequest(AggregateId id) {}

  /**
   * The body of {@value #TEXT_PATH}.
   *
   * @param id the aggregate id as text
   */
  public record TextRequest(String id) {}

  /**
   * Sends the requests to the application on {@code port} and checks the answers.
   *
   * @param port the port the application listens on, on {@code localhost}
   */
  public static void assertAnswered(int port) {
    for (String path : List.of(TYPED_PATH, TEXT_PATH)) {
      assertEquals(200, post(port, path, "order-\\ud83d\\ude00").status(), path + ", a whole pair");
      for (String half : List.of("order-\\ud83d", "\\ude00-order", "order-\\ude00\\ud83d")) {
        HttpResponse response = post(port, path, half);
        assertEquals(400, response.status(), () -> path + ", " + half + ": " + response);
      }
    }
  }

  private static HttpResponse post(int port, String path, String escapedId) {
    return Objects.requireNonNull(
        ContractHttp.send(
            port,
            "POST",
            path,
            Map.of("Content-Type", "application/json"),
            "{\"id\":\"" + escapedId + "\"}"));
  }
}
