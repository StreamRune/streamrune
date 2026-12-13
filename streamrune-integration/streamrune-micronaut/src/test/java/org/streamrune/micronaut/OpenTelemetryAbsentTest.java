package org.streamrune.micronaut;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.micronaut.context.ApplicationContext;
import io.micronaut.context.annotation.Factory;
import io.micronaut.context.annotation.Requires;
import io.micronaut.http.HttpHeaders;
import io.micronaut.http.HttpRequest;
import io.micronaut.http.MutableHttpResponse;
import io.micronaut.http.filter.FilterContinuation;
import jakarta.inject.Singleton;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.streamrune.core.AggregateState;
import org.streamrune.core.Command;
import org.streamrune.core.Decider;
import org.streamrune.core.DomainEvent;
import org.streamrune.core.EventStore;
import org.streamrune.core.EventTypeRegistry;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.StreamRuneContext;
import org.streamrune.core.projection.OffsetStore;
import org.streamrune.core.tracing.StreamRuneTracing;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.runtime.DeciderRegistration;
import org.streamrune.runtime.TracingCommandInterceptor;
import org.streamrune.runtime.VirtualThreadCommandBus;
import org.streamrune.test.InMemoryEventStore;
import org.streamrune.test.InMemoryOffsetStore;

/**
 * The integration on a classpath without any OpenTelemetry jar, an application that does not use
 * OpenTelemetry: the context starts, its tracing is {@link StreamRuneTracing#NOOP}, and a command
 * runs untraced, the request filter is a class whose declared members can be read, and it binds the
 * request context of every request it passes, with no baggage. Runs under the {@code
 * openTelemetryAbsentTest} Gradle task, which removes the jars from the test runtime classpath; the
 * normal {@code test} task leaves this class out.
 */
class OpenTelemetryAbsentTest {

  private static final EventTypeRegistry TYPES =
      SimpleEventTypeRegistry.builder()
          .registerEvent(Probed.class)
          .registerState("ProbeState", ProbeState.class)
          .build();

  static final String SPEC = "open-telemetry-absent";

  /** The application's stores and its one command. */
  @Factory
  @Requires(property = "spec.name", value = SPEC)
  static class ApplicationBeans {
    /** The registry the event store reads with: the bus names the events through it. */
    @Singleton
    EventTypeRegistry eventTypeRegistry() {
      return TYPES;
    }

    @Singleton
    EventStore eventStore() {
      return new InMemoryEventStore(TYPES);
    }

    @Singleton
    OffsetStore offsetStore() {
      return new InMemoryOffsetStore();
    }

    @Singleton
    DeciderRegistration<Probe, ProbeState, Probed> probeRegistration() {
      return new DeciderRegistration<>(
          AggregateType.of("probe"), Probe.class, p -> AggregateId.of(p.id()), new ProbeDecider());
    }
  }

  @Test
  void preconditionOpenTelemetryIsReallyAbsent() {
    assertThrows(
        ClassNotFoundException.class, () -> Class.forName("io.opentelemetry.api.OpenTelemetry"));
    assertThrows(
        ClassNotFoundException.class, () -> Class.forName("io.opentelemetry.context.Context"));
  }

  @Test
  void theContextStartsAndACommandRunsUntraced() {
    try (ApplicationContext context =
        ApplicationContext.run(Map.of("spec.name", SPEC, "micronaut.security.enabled", "false"))) {
      assertSame(StreamRuneTracing.NOOP, context.getBean(StreamRuneTracing.class));
      VirtualThreadCommandBus bus = context.getBean(VirtualThreadCommandBus.class);
      assertTrue(
          bus.interceptors().stream().noneMatch(TracingCommandInterceptor.class::isInstance));
      assertNotNull(bus.execute(new Probe("absent-1")));
    }
  }

  /**
   * The request filter names no OpenTelemetry type in a declared member, the synthetic methods of
   * lambdas included: reading them resolves every parameter and return type, which a container that
   * introspects its beans does.
   */
  @Test
  void theRequestFilterCanBeIntrospected() {
    assertDoesNotThrow(
        () -> {
          StreamRuneContextFilter.class.getDeclaredMethods();
          StreamRuneContextFilter.class.getDeclaredFields();
          StreamRuneContextFilter.class.getDeclaredConstructors();
        });
  }

  /**
   * Two requests pass the filter: the first finds no OpenTelemetry API, the second skips the read;
   * each runs the chain with its own correlation id bound and an empty baggage.
   */
  @Test
  void theRequestFilterBindsEachRequestWithoutBaggage() {
    var filter = new StreamRuneContextFilter();
    for (String correlationId : List.of("corr-absent-1", "corr-absent-2")) {
      var bound = new StreamRuneContext.RequestContext[1];
      FilterContinuation<MutableHttpResponse<?>> continuation = continuation(bound);

      filter.filter(request(correlationId), continuation);

      assertNotNull(bound[0]);
      assertEquals(correlationId, bound[0].correlationId().value());
      assertTrue(bound[0].baggage().isEmpty());
    }
  }

  @SuppressWarnings("unchecked")
  private static FilterContinuation<MutableHttpResponse<?>> continuation(
      StreamRuneContext.RequestContext[] bound) {
    FilterContinuation<MutableHttpResponse<?>> continuation = mock(FilterContinuation.class);
    when(continuation.proceed())
        .thenAnswer(
            _ -> {
              bound[0] = StreamRuneContext.CURRENT.get();
              return mock(MutableHttpResponse.class);
            });
    return continuation;
  }

  @SuppressWarnings("unchecked")
  private static HttpRequest<Object> request(String correlationId) {
    HttpRequest<Object> request = mock(HttpRequest.class);
    HttpHeaders headers = mock(HttpHeaders.class);
    when(request.getHeaders()).thenReturn(headers);
    when(headers.get("X-Correlation-Id")).thenReturn(correlationId);
    when(headers.getAll("X-User-Id")).thenReturn(List.of());
    when(headers.getAll("X-User-Role")).thenReturn(List.of());
    return request;
  }

  record Probe(String id) implements Command {}

  record ProbeState() implements AggregateState {}

  record Probed(String id) implements DomainEvent {}

  static final class ProbeDecider implements Decider<Probe, ProbeState, Probed> {
    @Override
    public ProbeState initialState() {
      return new ProbeState();
    }

    @Override
    public List<Probed> decide(Probe command, ProbeState state) {
      return List.of(new Probed(command.id()));
    }

    @Override
    public ProbeState evolve(ProbeState state, Probed event) {
      return state;
    }
  }
}
