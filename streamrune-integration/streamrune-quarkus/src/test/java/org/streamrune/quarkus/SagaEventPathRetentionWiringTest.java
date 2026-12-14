package org.streamrune.quarkus;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.when;

import io.smallrye.config.SmallRyeConfig;
import io.smallrye.config.SmallRyeConfigBuilder;
import jakarta.enterprise.inject.Instance;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.streamrune.core.Command;
import org.streamrune.core.CommandBus;
import org.streamrune.core.DomainEvent;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.EventMetadata;
import org.streamrune.core.IdGenerator;
import org.streamrune.core.saga.SagaCommand;
import org.streamrune.core.saga.SagaDeadLetterStore;
import org.streamrune.core.saga.SagaId;
import org.streamrune.core.saga.SagaOrchestrator;
import org.streamrune.core.saga.SagaState;
import org.streamrune.core.saga.SagaStatus;
import org.streamrune.core.saga.SagaStore;
import org.streamrune.core.subscription.AppendSignal;
import org.streamrune.core.subscription.SubscriptionLeadership;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.CorrelationId;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.IdempotencyKey;
import org.streamrune.core.types.SagaType;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.SubscriptionName;
import org.streamrune.core.types.Version;
import org.streamrune.runtime.SagaEventPathRetention;
import org.streamrune.runtime.SagaLeaseWiring;
import org.streamrune.runtime.SagaRunner;
import org.streamrune.runtime.SagaTimeoutRunner;
import org.streamrune.test.InMemorySagaDeadLetterStore;
import org.streamrune.test.InMemorySagaStore;
import org.streamrune.test.SagaEnvelopes;
import org.streamrune.test.TestEventTypes;

/**
 * Default saga event-path retention wiring (Quarkus). {@code streamrune.inbox.retention-max-age}
 * must reach the event path's key-age guard on an application-constructed {@link SagaRunner} bean,
 * exactly as it already reaches the compensation-retry sweeper. Driven through the real
 * {@code @ConfigMapping} binding, like the sibling lifecycle tests in this module.
 */
class SagaEventPathRetentionWiringTest {

  record FakeState(SagaStatus status, String id) implements SagaState {}

  static class FakeOrchestrator implements SagaOrchestrator<FakeState> {
    @Override
    public SagaType sagaType() {
      return SagaType.of("fake-state");
    }

    @Override
    public Class<FakeState> stateType() {
      return FakeState.class;
    }

    @Override
    public FakeState initialState(SagaId sagaId) {
      return new FakeState(SagaStatus.STARTED, sagaId.value());
    }

    @Override
    public boolean isStartEvent(EventEnvelope event) {
      return false;
    }

    @Override
    public SagaId extractSagaId(EventEnvelope event) {
      return SagaId.of("x");
    }

    @Override
    public FakeState evolve(FakeState state, EventEnvelope event) {
      return state;
    }

    @Override
    public List<SagaCommand> handle(FakeState state, EventEnvelope event) {
      return List.of();
    }

    @Override
    public List<SagaCommand> compensate(
        FakeState state, Throwable failure, SagaCommand failedCommand) {
      return List.of();
    }
  }

  static final CommandBus NOOP_BUS =
      new CommandBus() {
        @Override
        public boolean supportsIdempotentExecution() {
          return true;
        }

        @Override
        public <C extends Command> CommandResult execute(C command) {
          throw new UnsupportedOperationException();
        }

        @Override
        public <C extends Command> CommandResult execute(C command, IdempotencyKey key) {
          throw new UnsupportedOperationException();
        }
      };

  private static SagaRunner<FakeState> sagaRunner() {
    var sagaStore = new InMemorySagaStore();
    return SagaRunner.<FakeState>builder()
        .orchestrator(new FakeOrchestrator())
        .sagaStore(sagaStore)
        .commandBus(NOOP_BUS)
        .sagaDeadLetterStore(new InMemorySagaDeadLetterStore(sagaStore))
        // The bus is a test double that stores nothing; the fence is tested in
        // SagaForwardFence*Test.
        .forwardFence(false)
        .build();
  }

  private static SagaRunner<FakeState> sagaRunnerWithExplicitWindow(Duration window) {
    var sagaStore = new InMemorySagaStore();
    return SagaRunner.<FakeState>builder()
        .orchestrator(new FakeOrchestrator())
        .sagaStore(sagaStore)
        .commandBus(NOOP_BUS)
        .sagaDeadLetterStore(new InMemorySagaDeadLetterStore(sagaStore))
        .inboxRetentionMaxAge(window)
        // The bus is a test double that stores nothing; the fence is tested in
        // SagaForwardFence*Test.
        .forwardFence(false)
        .build();
  }

  private static StreamRuneQuarkusProperties bind(Map<String, String> overrides) {
    SmallRyeConfig config =
        new SmallRyeConfigBuilder()
            .withMapping(StreamRuneQuarkusProperties.class)
            .withConverter(
                Duration.class, 100, new io.quarkus.runtime.configuration.DurationConverter())
            .withDefaultValues(overrides)
            .build();
    return config.getConfigMapping(StreamRuneQuarkusProperties.class);
  }

  /** The configurer over {@code runners}, with no leadership bean. */
  private static SagaEventPathRetentionConfigurer configurer(
      List<SagaRunner<?>> runners, StreamRuneQuarkusProperties properties) {
    return configurer(runners, properties, null);
  }

  /** The configurer over {@code runners}; {@code leadership} null resolves no bean. */
  @SuppressWarnings("unchecked")
  private static SagaEventPathRetentionConfigurer configurer(
      List<SagaRunner<?>> runners,
      StreamRuneQuarkusProperties properties,
      SubscriptionLeadership leadership) {
    Instance<SubscriptionLeadership> instance = mock(Instance.class);
    when(instance.isResolvable()).thenReturn(leadership != null);
    when(instance.isUnsatisfied()).thenReturn(leadership == null);
    when(instance.get()).thenReturn(leadership);
    Instance<AppendSignal> noSignal = mock(Instance.class);
    when(noSignal.isUnsatisfied()).thenReturn(true);
    Instance<SagaTimeoutRunner<?>> noTimeoutRunners = mock(Instance.class);
    when(noTimeoutRunners.stream()).thenAnswer(invocation -> java.util.stream.Stream.empty());
    Instance<SagaStore> noSagaStore = mock(Instance.class);
    Instance<SagaDeadLetterStore> noDeadLetterStore = mock(Instance.class);
    return new SagaEventPathRetentionConfigurer(
        runners,
        properties,
        instance,
        null,
        noSignal,
        noTimeoutRunners,
        noSagaStore,
        noDeadLetterStore,
        mock(Instance.class),
        mock(Instance.class));
  }

  /**
   * A leadership that is not {@link SubscriptionLeadership#NOOP}: holds nothing, grants nothing.
   */
  private static SubscriptionLeadership aLeadership() {
    return new SubscriptionLeadership() {
      @Override
      public Optional<Lease> tryAcquire(SubscriptionName consumerName) {
        return Optional.empty();
      }

      @Override
      public Optional<Lease> current(SubscriptionName consumerName) {
        return Optional.empty();
      }

      @Override
      public void resign(SubscriptionName consumerName) {}

      @Override
      public void close() {}
    };
  }

  /**
   * This module binds SLF4J to JBoss Logging, so the startup report is observed at the call that
   * writes it: the leadership the configurer hands to {@link
   * SagaLeaseWiring#warnUngatedUnderLeadership}, and how many runners that call reported.
   */
  private record Report(SubscriptionLeadership leadership, Object reported) {}

  private static List<Report> reportsOf(Runnable startup) {
    List<Report> reports = new java.util.ArrayList<>();
    try (var _ =
        mockStatic(
            SagaLeaseWiring.class,
            invocation -> {
              Object reported = invocation.callRealMethod();
              reports.add(new Report(invocation.getArgument(1), reported));
              return reported;
            })) {
      startup.run();
    }
    return reports;
  }

  @Test
  void anUngatedRunnerUnderRealLeadershipIsReported() {
    SubscriptionLeadership leadership = aLeadership();

    var reports =
        reportsOf(() -> configurer(List.of(sagaRunner()), bind(Map.of()), leadership).apply(null));

    assertEquals(List.of(new Report(leadership, 1)), reports);
  }

  @Test
  void nothingIsReportedWithoutLeadership() {
    var reports =
        reportsOf(
            () -> {
              configurer(List.of(sagaRunner()), bind(Map.of()), null).apply(null);
              configurer(List.of(sagaRunner()), bind(Map.of()), SubscriptionLeadership.NOOP)
                  .apply(null);
            });

    assertEquals(
        List.of(
            new Report(SubscriptionLeadership.NOOP, 0), new Report(SubscriptionLeadership.NOOP, 0)),
        reports);
  }

  @Test
  void configuredInboxRetention_reachesTheEventPathGuard() {
    var runner = sagaRunner();
    configurer(List.of(runner), bind(Map.of("streamrune.inbox.retention-max-age", "3d")))
        .apply(null);
    assertEquals(Duration.ofDays(3), SagaEventPathRetention.effectiveWindowOf(runner));
  }

  @Test
  void defaultInboxRetention_reachesTheEventPathGuard() {
    var runner = sagaRunner();
    configurer(List.of(runner), bind(Map.of())).apply(null);
    assertEquals(Duration.ofDays(7), SagaEventPathRetention.effectiveWindowOf(runner));
  }

  @Test
  void disabledInboxRetention_leavesTheGuardInert() {
    var runner = sagaRunner();
    configurer(List.of(runner), bind(Map.of("streamrune.inbox.retention-max-age", "0s")))
        .apply(null);
    assertNull(SagaEventPathRetention.effectiveWindowOf(runner));
  }

  @Test
  void applicationSuppliedWindowIsNeverOverwritten() {
    var runner = sagaRunnerWithExplicitWindow(Duration.ofHours(2));
    configurer(List.of(runner), bind(Map.of("streamrune.inbox.retention-max-age", "3d")))
        .apply(null);
    assertEquals(Duration.ofHours(2), SagaEventPathRetention.effectiveWindowOf(runner));
  }

  @Test
  void aSagaRunnerWithAndWithoutAnEventDataHook_isWiredAndRoutesAsItsSagaDeclares() {
    var withoutAHook = RegisteredSaga.of(new FakeOrchestrator());
    var withAHook = RegisteredSaga.of(new EventDataRoutingOrchestrator());
    configurer(List.of(withoutAHook.runner(), withAHook.runner()), bind(Map.of())).apply(null);
    assertEquals(
        Duration.ofDays(7), SagaEventPathRetention.effectiveWindowOf(withoutAHook.runner()));
    assertEquals(Duration.ofDays(7), SagaEventPathRetention.effectiveWindowOf(withAHook.runner()));

    assertEachRoutesAsItsSagaDeclares(withoutAHook, withAHook);
  }

  /**
   * Two runners of one saga type over one store are one saga type with two sets of logic: the
   * configurer throws, and the failure names the saga type and both sagas. The runners are built by
   * hand here; {@link SagaTypeOwnershipContainerWiringTest} declares them as beans and starts the
   * container.
   */
  @Test
  void twoSagaRunnersOfOneSagaTypeOverOneStore_areRefusedByTheConfigurer() {
    var store = new InMemorySagaStore();
    var configurer =
        configurer(
            List.of(
                runnerOver(store, new FakeOrchestrator()),
                runnerOver(store, new EventDataRoutingOrchestrator())),
            bind(Map.of()));

    var refused = assertThrows(IllegalStateException.class, () -> configurer.apply(null));

    assertTrue(refused.getMessage().contains("the saga type fake-state"));
    assertTrue(refused.getMessage().contains(FakeOrchestrator.class.getName()));
    assertTrue(refused.getMessage().contains(EventDataRoutingOrchestrator.class.getName()));
  }

  private static SagaRunner<FakeState> runnerOver(
      InMemorySagaStore store, SagaOrchestrator<FakeState> orchestrator) {
    return SagaRunner.<FakeState>builder()
        .orchestrator(orchestrator)
        .sagaStore(store)
        .commandBus(NOOP_BUS)
        .sagaDeadLetterStore(new InMemorySagaDeadLetterStore(store))
        // The bus is a test double that stores nothing; the fence is tested in
        // SagaForwardFence*Test.
        .forwardFence(false)
        .build();
  }

  /** An event no saga caused; it names the saga it belongs to in its own data. */
  record Nudged(String sagaId) implements DomainEvent {}

  /** {@link FakeOrchestrator} that routes a {@link Nudged} it did not cause by the event's data. */
  static final class EventDataRoutingOrchestrator extends FakeOrchestrator {
    @Override
    public Optional<SagaId> correlateByEventData(StreamId streamId, DomainEvent event) {
      return event instanceof Nudged nudged
          ? Optional.of(SagaId.of(nudged.sagaId()))
          : Optional.empty();
    }
  }

  /** A runner over a store of its own that holds one running saga, {@code x}. */
  private record RegisteredSaga(SagaRunner<FakeState> runner, InMemorySagaStore store) {
    static RegisteredSaga of(SagaOrchestrator<FakeState> orchestrator) {
      var store = new InMemorySagaStore();
      store.create(
          SagaId.of("x"),
          SagaType.of("fake-state"),
          new FakeState(SagaStatus.RUNNING, "x"),
          SagaStatus.RUNNING);
      return new RegisteredSaga(
          SagaRunner.<FakeState>builder()
              .orchestrator(orchestrator)
              .sagaStore(store)
              .commandBus(NOOP_BUS)
              .sagaDeadLetterStore(new InMemorySagaDeadLetterStore(store))
              // The bus is a test double that stores nothing; the fence is tested in
              // SagaForwardFence*Test.
              .forwardFence(false)
              .build(),
          store);
    }

    long versionAfter(EventEnvelope event) {
      runner.asEventListener().onEvents(List.of(event));
      return store
          .load(SagaId.of("x"), SagaType.of("fake-state"), FakeState.class)
          .orElseThrow()
          .version();
    }
  }

  private static EventEnvelope nudged(long offset, EventMetadata metadata) {
    return new EventEnvelope(
        GlobalOffset.of(offset),
        StreamId.of(AggregateType.of("nudge"), AggregateId.of("n-1")),
        Version.initial(),
        TestEventTypes.simpleName(Nudged.class),
        new Nudged("x"),
        metadata);
  }

  /** Metadata of an event a request stored: no saga origin, the saga's id as the correlation id. */
  private static EventMetadata storedByARequestThatNamesTheSagaAsItsCorrelationId() {
    return new EventMetadata(
        IdGenerator.generateEventId(),
        IdGenerator.generateCommandId(),
        null,
        CorrelationId.of("x"),
        null,
        null,
        Instant.now());
  }

  /**
   * After the wiring, each registered runner routes as its saga declares: an event that no saga
   * caused reaches only the saga that routes it by its data, and the reply to a saga's own command
   * reaches the saga by its origin with or without that routing.
   */
  private static void assertEachRoutesAsItsSagaDeclares(
      RegisteredSaga withoutAHook, RegisteredSaga withAHook) {
    EventEnvelope ofAnotherCause = nudged(5L, storedByARequestThatNamesTheSagaAsItsCorrelationId());
    assertEquals(1L, withoutAHook.versionAfter(ofAnotherCause), "no hook: the event is no saga's");
    assertEquals(2L, withAHook.versionAfter(ofAnotherCause), "the hook routes it by its data");

    EventEnvelope ownReply =
        nudged(6L, SagaEnvelopes.metadataCausedBy(SagaType.of("fake-state"), SagaId.of("x")));
    assertEquals(2L, withoutAHook.versionAfter(ownReply), "the origin routes the saga's own reply");
    assertEquals(3L, withAHook.versionAfter(ownReply), "the origin routes the saga's own reply");
  }
}
