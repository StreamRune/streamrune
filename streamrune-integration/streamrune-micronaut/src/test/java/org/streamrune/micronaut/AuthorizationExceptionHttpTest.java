package org.streamrune.micronaut;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ch.qos.logback.classic.Level;
import io.micronaut.context.ApplicationContext;
import io.micronaut.context.annotation.Factory;
import io.micronaut.context.annotation.Requires;
import io.micronaut.http.HttpRequest;
import io.micronaut.http.HttpResponse;
import io.micronaut.http.HttpStatus;
import io.micronaut.http.annotation.Controller;
import io.micronaut.http.annotation.Error;
import io.micronaut.http.annotation.Get;
import io.micronaut.http.annotation.Produces;
import io.micronaut.http.server.exceptions.ExceptionHandler;
import io.micronaut.runtime.server.EmbeddedServer;
import jakarta.inject.Singleton;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.streamrune.core.AuthorizationException;
import org.streamrune.core.EventStore;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.integration.AuthorizationExceptionMapping;
import org.streamrune.integration.tck.ContractHttp;
import org.streamrune.test.InMemoryEventStore;

/**
 * An unhandled {@link AuthorizationException} is answered with {@code 403} over HTTP, and every way
 * a Micronaut application handles an exception answers in the integration's place. Each start
 * declares the handler named by {@value #HANDLER}.
 */
class AuthorizationExceptionHttpTest {

  private static final String SPEC = "AuthorizationExceptionHttpTest";
  private static final String HANDLER = "denial-test.handler";
  private static final String MARKER = "vault-keeper";

  @Controller
  @Requires(property = "spec.name", value = SPEC)
  static class DeniedController {

    @Get("/denied")
    String denied() {
      throw new AuthorizationException("Required role: " + MARKER);
    }

    @Get("/denied-later")
    CompletableFuture<String> deniedLater() {
      return CompletableFuture.supplyAsync(this::denied);
    }
  }

  /** A controller that handles the denial itself, beside the one that does not. */
  @Controller("/handled-here")
  @Requires(property = "spec.name", value = SPEC)
  static class HandlingController {

    @Get
    String denied() {
      throw new AuthorizationException("Required role: " + MARKER);
    }

    @Error(exception = RuntimeException.class)
    HttpResponse<?> failed(RuntimeException failure) {
      return answer();
    }
  }

  @Factory
  @Requires(property = "spec.name", value = SPEC)
  static class ApplicationBeans {

    @Singleton
    EventStore eventStore() {
      return new InMemoryEventStore(SimpleEventTypeRegistry.builder().build());
    }

    @Singleton
    @Requires(property = HANDLER, value = "factory")
    ExceptionHandler<RuntimeException, HttpResponse<?>> madeByAFactory() {
      return (request, failure) -> answer();
    }

    @Singleton
    @Requires(property = HANDLER, value = "unrelated")
    ExceptionHandler<IllegalStateException, HttpResponse<?>> ofAnUnrelatedException() {
      return (request, failure) -> answer();
    }
  }

  @Singleton
  @Produces
  @Requires(property = HANDLER, value = "exact")
  static class ExactHandler implements ExceptionHandler<AuthorizationException, HttpResponse<?>> {
    @Override
    public HttpResponse<?> handle(HttpRequest request, AuthorizationException denial) {
      return answer();
    }
  }

  @Singleton
  @Produces
  @Requires(property = HANDLER, value = "throwable")
  static class CatchAllHandler implements ExceptionHandler<Throwable, HttpResponse<?>> {
    @Override
    public HttpResponse<?> handle(HttpRequest request, Throwable failure) {
      return answer();
    }
  }

  @Controller("/errors")
  @Requires(property = HANDLER, value = "error-route")
  static class ErrorRoute {
    @Error(global = true, exception = Throwable.class)
    HttpResponse<?> failed(Throwable failure) {
      return answer();
    }
  }

  @Controller("/statuses")
  @Requires(property = HANDLER, value = "status-route")
  static class StatusRoute {
    @Error(global = true, status = HttpStatus.FORBIDDEN)
    HttpResponse<?> forbidden() {
      return answer();
    }

    @Error(global = true, status = HttpStatus.INTERNAL_SERVER_ERROR)
    HttpResponse<?> failed() {
      return answer();
    }
  }

  private static HttpResponse<?> answer() {
    return HttpResponse.status(418, "refused").body("the application's answer");
  }

  private EmbeddedServer server;

  @AfterEach
  void stop() {
    if (server != null) {
      server.close();
    }
  }

  private void start(Map<String, Object> more) {
    if (server != null) {
      server.close();
    }
    Map<String, Object> properties = new HashMap<>(more);
    properties.put("spec.name", SPEC);
    properties.put("micronaut.server.port", -1);
    properties.put("micronaut.security.enabled", false);
    server = ApplicationContext.run(EmbeddedServer.class, properties);
  }

  private org.streamrune.integration.tck.HttpResponse get(String path) {
    return ContractHttp.send(server.getPort(), "GET", path, Map.of(), null);
  }

  private void assertRefused(String path) {
    var response = get(path);
    assertThat(response.status()).as("%s: %s", path, response).isEqualTo(403);
    assertThat(response.body()).isEqualTo(AuthorizationExceptionMapping.BODY);
    assertThat(response.header("Content-Type"))
        .isEqualTo(AuthorizationExceptionMapping.CONTENT_TYPE);
    assertThat(response.toString()).doesNotContain(MARKER);
  }

  @Test
  void aDenialThrownAndADenialOfAFutureAreAnswered() {
    start(Map.of());

    assertRefused("/denied");
    assertRefused("/denied-later");
  }

  @Test
  void aHandlerOfAnotherExceptionChangesNothing() {
    start(Map.of(HANDLER, "unrelated"));

    assertRefused("/denied");
  }

  @Test
  void everyHandlerOfTheApplicationThatMatchesAnswersInTheIntegrationsPlace() {
    for (String handler : List.of("exact", "throwable", "factory", "error-route")) {
      start(Map.of(HANDLER, handler));

      assertThat(get("/denied").status()).as(handler).isEqualTo(418);
      assertThat(get("/denied-later").status()).as("%s, a future", handler).isEqualTo(418);
    }
  }

  @Test
  void anErrorMethodOfTheControllerAnswersForThatControllerOnly() {
    start(Map.of());

    assertThat(get("/handled-here").status()).isEqualTo(418);
    assertRefused("/denied");
  }

  @Test
  void aRouteForAStatusDoesNotSeeTheDenial() {
    start(Map.of(HANDLER, "status-route"));

    assertRefused("/denied");
  }

  @Test
  void theMessageOfTheDenialIsLoggedOnceAtDebugOnOneLine() {
    var handler = new AuthorizationExceptionHandler();
    var forged = new AuthorizationException("Required role: a\r\n12:00:00 ERROR forged");

    try (var logs = new CapturedLogs()) {
      handler.handle(HttpRequest.GET("/denied"), forged);

      assertThat(logs.atLeast(Level.ALL))
          .filteredOn(e -> e.getLoggerName().equals(AuthorizationExceptionHandler.class.getName()))
          .singleElement()
          .satisfies(
              e -> {
                assertThat(e.getLevel()).isEqualTo(Level.DEBUG);
                assertThat(e.getFormattedMessage())
                    .isEqualTo(
                        "Answering an unhandled denial with 403:"
                            + " Required role: a 12:00:00 ERROR forged");
              });
    }
  }

  @Test
  void switchedOffMicronautAnswers() {
    start(Map.of(AuthorizationExceptionMapping.PROPERTY, "false"));

    var response = get("/denied");
    assertThat(response.status()).isEqualTo(500);
    assertThat(response.toString()).doesNotContain(MARKER);
  }

  @Test
  void anEmptySwitchIsRefused() {
    assertThatThrownBy(() -> start(Map.of(AuthorizationExceptionMapping.PROPERTY, "")))
        .hasStackTraceContaining("a switch is true or false, in lower case");
  }
}
