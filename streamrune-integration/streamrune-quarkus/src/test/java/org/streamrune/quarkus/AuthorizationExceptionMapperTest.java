package org.streamrune.quarkus;

import static org.assertj.core.api.Assertions.assertThat;

import jakarta.ws.rs.GET;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.core.Response;
import jakarta.ws.rs.ext.ExceptionMapper;
import jakarta.ws.rs.ext.Provider;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import org.jboss.resteasy.reactive.server.spi.AsyncExceptionMapperContext;
import org.jboss.resteasy.reactive.server.spi.ResteasyReactiveAsyncExceptionMapper;
import org.jboss.resteasy.reactive.server.spi.ResteasyReactiveExceptionMapper;
import org.jboss.resteasy.reactive.server.spi.ServerRequestContext;
import org.junit.jupiter.api.Test;
import org.streamrune.core.AuthorizationException;
import org.streamrune.integration.AuthorizationExceptionMapping;
import org.streamrune.integration.tck.ContractHttp;
import org.streamrune.integration.tck.HttpResponse;

/**
 * {@link AuthorizationExceptionMapper} on Quarkus REST: it answers a denial itself only when the
 * application has no mapper of a supertype, and hands it over to that mapper otherwise, whichever
 * of the three kinds Quarkus REST knows the mapper is.
 */
class AuthorizationExceptionMapperTest {

  private static final String MARKER = "vault-keeper";

  @Path("/denied")
  public static final class DeniedResource {
    @GET
    public String denied() {
      throw new AuthorizationException("Required role: " + MARKER);
    }
  }

  /** The kind an application writes as a class. */
  @Provider
  public static final class PlainMapper implements ExceptionMapper<RuntimeException> {
    @Override
    public Response toResponse(RuntimeException failure) {
      return Response.status(418).entity("plain").build();
    }
  }

  /** The kind a {@code @ServerExceptionMapper} method that returns a response compiles to. */
  @Provider
  public static final class ReactiveMapper
      implements ResteasyReactiveExceptionMapper<RuntimeException>,
          ExceptionMapper<RuntimeException> {
    @Override
    public Response toResponse(RuntimeException failure, ServerRequestContext context) {
      return Response.status(418).entity("reactive").build();
    }

    @Override
    public Response toResponse(RuntimeException failure) {
      throw new IllegalStateException("not the method Quarkus REST calls");
    }
  }

  /** The kind a {@code @ServerExceptionMapper} method that returns a {@code Uni} compiles to. */
  @Provider
  public static final class AsyncMapper
      implements ResteasyReactiveAsyncExceptionMapper<RuntimeException>,
          ExceptionMapper<RuntimeException> {
    @Override
    public void asyncResponse(RuntimeException failure, AsyncExceptionMapperContext context) {
      context.setResponse(Response.status(418).entity("async").build());
    }

    @Override
    public Response toResponse(RuntimeException failure) {
      throw new IllegalStateException("not the method Quarkus REST calls");
    }
  }

  /** The same, with a {@code Uni} that completes later, on another thread. */
  @Provider
  public static final class LaterMapper
      implements ResteasyReactiveAsyncExceptionMapper<RuntimeException>,
          ExceptionMapper<RuntimeException> {
    @Override
    public void asyncResponse(RuntimeException failure, AsyncExceptionMapperContext context) {
      context.suspend();
      Thread.ofVirtual()
          .start(
              () -> {
                context.setResponse(Response.status(418).entity("later").build());
                context.resume();
              });
    }

    @Override
    public Response toResponse(RuntimeException failure) {
      throw new IllegalStateException("not the method Quarkus REST calls");
    }
  }

  /** Answers nothing, which Quarkus REST sends as {@code 204}. */
  @Provider
  public static final class NullMapper implements ExceptionMapper<RuntimeException> {
    @Override
    public Response toResponse(RuntimeException failure) {
      return null;
    }
  }

  private static HttpResponse deniedWith(boolean enabled, Class<?>... applicationMappers)
      throws Exception {
    try (var server =
        QuarkusRestTestServer.start(
            new DeniedResource(),
            List.of(
                new AuthorizationExceptionMapper(
                    () -> enabled, new QuarkusRestTestServer.CurrentProviders())),
            applicationMappers)) {
      return ContractHttp.send(server.port(), "GET", "/denied", Map.of(), null);
    }
  }

  @Test
  void withoutAMapperOfTheApplicationTheFixedAnswerIsGiven() throws Exception {
    HttpResponse response = deniedWith(true);

    assertThat(response.status()).as("%s", response).isEqualTo(403);
    assertThat(response.header("Content-Type"))
        .isEqualTo(AuthorizationExceptionMapping.CONTENT_TYPE);
    assertThat(response.body()).isEqualTo(AuthorizationExceptionMapping.BODY);
    assertThat(response.toString()).doesNotContain(MARKER);
  }

  @Test
  void aMapperOfASupertypeIsHandedTheDenialSwitchedOnOrOff() throws Exception {
    for (boolean enabled : new boolean[] {true, false}) {
      assertThat(deniedWith(enabled, PlainMapper.class).body()).isEqualTo("plain");
      assertThat(deniedWith(enabled, ReactiveMapper.class).body()).isEqualTo("reactive");
      assertThat(deniedWith(enabled, AsyncMapper.class).body()).isEqualTo("async");
      assertThat(deniedWith(enabled, LaterMapper.class).body()).isEqualTo("later");
      assertThat(deniedWith(enabled, NullMapper.class).status()).isEqualTo(204);
    }
  }

  @Test
  void theMessageOfTheDenialIsLoggedOnceAtDebugOnOneLine() {
    var mapper =
        new AuthorizationExceptionMapper(
            () -> true,
            new QuarkusRestTestServer.CurrentProviders() {
              @Override
              public <T extends Throwable> ExceptionMapper<T> getExceptionMapper(Class<T> type) {
                return null;
              }
            });
    var forged = new AuthorizationException("Required role: a\r\n12:00:00 ERROR forged");
    // This module's tests bind SLF4J to JBoss LogManager, a java.util.logging provider.
    Logger logger = Logger.getLogger(AuthorizationExceptionMapper.class.getName());
    Level before = logger.getLevel();
    List<LogRecord> logged = new CopyOnWriteArrayList<>();
    Handler handler =
        new Handler() {
          @Override
          public void publish(LogRecord logRecord) {
            logged.add(logRecord);
          }

          @Override
          public void flush() {}

          @Override
          public void close() {}
        };
    handler.setLevel(Level.ALL);
    logger.addHandler(handler);
    logger.setLevel(Level.ALL);
    try {
      mapper.answer(forged, null);
    } finally {
      logger.removeHandler(handler);
      logger.setLevel(before);
    }

    assertThat(logged).hasSize(1);
    assertThat(logged.getFirst().getLevel().intValue()).isEqualTo(Level.FINE.intValue());
    assertThat(logged.getFirst().getMessage())
        .isEqualTo(
            "Answering an unhandled denial with 403: Required role: a 12:00:00 ERROR forged");
  }

  @Test
  void switchedOffWithoutAMapperTheDenialStaysUnhandled() throws Exception {
    HttpResponse response = deniedWith(false);

    assertThat(response.status()).isEqualTo(500);
    assertThat(response.toString()).doesNotContain(MARKER);
  }
}
