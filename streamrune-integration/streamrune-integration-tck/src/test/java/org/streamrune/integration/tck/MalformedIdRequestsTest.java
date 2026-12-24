package org.streamrune.integration.tck;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonMappingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.util.function.Consumer;
import org.junit.jupiter.api.Test;
import org.streamrune.core.types.AggregateId;
import org.streamrune.integration.tck.MalformedIdRequests.TextRequest;
import org.streamrune.integration.tck.MalformedIdRequests.TypedRequest;

/** {@link MalformedIdRequests} passes an application that keeps the rule and fails the others. */
class MalformedIdRequestsTest {

  private static final ObjectMapper JSON = new ObjectMapper();

  @Test
  void anApplicationThatAnswers400Passes() throws IOException {
    withServer(400, port -> assertDoesNotThrow(() -> MalformedIdRequests.assertAnswered(port)));
  }

  @Test
  void anApplicationThatAnswersAServerErrorFails() throws IOException {
    withServer(
        500,
        port -> {
          var failed =
              assertThrows(AssertionError.class, () -> MalformedIdRequests.assertAnswered(port));
          assertTrue(failed.getMessage().contains(MalformedIdRequests.TYPED_PATH));
        });
  }

  /** Serves both routes, answering {@code refusal} to a body whose id is refused. */
  private static void withServer(int refusal, Consumer<Integer> test) throws IOException {
    HttpServer server = HttpServer.create(new InetSocketAddress("localhost", 0), 0);
    server.createContext(
        MalformedIdRequests.TYPED_PATH,
        exchange -> {
          int status = 200;
          try {
            JSON.readValue(exchange.getRequestBody(), TypedRequest.class);
          } catch (JsonMappingException _) {
            status = refusal;
          }
          answer(exchange, status);
        });
    server.createContext(
        MalformedIdRequests.TEXT_PATH,
        exchange -> {
          int status = 200;
          try {
            AggregateId.of(JSON.readValue(exchange.getRequestBody(), TextRequest.class).id());
          } catch (IllegalArgumentException _) {
            status = refusal;
          }
          answer(exchange, status);
        });
    server.start();
    try {
      test.accept(server.getAddress().getPort());
    } finally {
      server.stop(0);
    }
  }

  private static void answer(HttpExchange exchange, int status) throws IOException {
    exchange.sendResponseHeaders(status, -1);
    exchange.close();
  }
}
