package org.streamrune.sqlite;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.BiFunction;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.streamrune.core.Command;
import org.streamrune.core.CommandBus;
import org.streamrune.core.DomainEvent;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.EventMetadata;
import org.streamrune.core.saga.SagaCommand;
import org.streamrune.core.saga.SagaDeadLetterStore.SagaDeadLetterEntry;
import org.streamrune.core.saga.SagaId;
import org.streamrune.core.saga.SagaOrchestrator;
import org.streamrune.core.saga.SagaOrigin;
import org.streamrune.core.saga.SagaState;
import org.streamrune.core.saga.SagaStatus;
import org.streamrune.core.saga.SagaTypeCollisionException;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.CommandId;
import org.streamrune.core.types.CorrelationId;
import org.streamrune.core.types.EventId;
import org.streamrune.core.types.EventType;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.IdempotencyKey;
import org.streamrune.core.types.SagaType;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.Version;
import org.streamrune.runtime.SagaRunner;
import org.streamrune.runtime.SagaTypeOwnership;
import org.streamrune.test.EventStoreContract;

/**
 * A saga's name on SQLite, where the state is stored as JSON: a saga in flight across a release
 * that renames its state class completes; a start event over a row of another saga type is
 * quarantined; the stored saga types are what the startup check reads.
 */
class SqliteSagaNameTest {

  private static final SagaType NAME = SagaType.of("order-fulfillment");
  private static final AggregateType ORDER = AggregateType.of("order");

  record Placed(String id) implements DomainEvent {}

  record Shipped(String id) implements DomainEvent {}

  /** The state class of release N. */
  record OrderState(SagaStatus status, String id) implements SagaState {}

  /** The same state, renamed and moved in release N+1. */
  record FulfillmentProgress(SagaStatus status, String id) implements SagaState {}

  /** One saga over a state class: {@link Placed} starts it, {@link Shipped} completes it. */
  record Saga<S extends SagaState>(Class<S> stateType, BiFunction<SagaStatus, String, S> state)
      implements SagaOrchestrator<S> {
    @Override
    public SagaType sagaType() {
      return NAME;
    }

    @Override
    public S initialState(SagaId sagaId) {
      return state.apply(SagaStatus.STARTED, sagaId.value());
    }

    @Override
    public boolean isStartEvent(EventEnvelope event) {
      return event.event() instanceof Placed;
    }

    @Override
    public SagaId extractSagaId(EventEnvelope event) {
      return SagaId.of("saga-" + ((Placed) event.event()).id());
    }

    @Override
    public S evolve(S current, EventEnvelope event) {
      return state.apply(
          event.event() instanceof Shipped ? SagaStatus.COMPLETED : SagaStatus.RUNNING,
          event.streamId().aggregateId().value());
    }

    @Override
    public List<SagaCommand> handle(S current, EventEnvelope event) {
      return List.of();
    }

    @Override
    public List<SagaCommand> compensate(S current, Throwable failure, SagaCommand failed) {
      return List.of();
    }
  }

  private static final CommandBus KEYED_BUS =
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

  @TempDir Path dir;
  private SqliteDatabase db;
  private SqliteSagaStore sagaStore;
  private SqliteSagaDeadLetterStore deadLetters;

  @BeforeEach
  void open() {
    db = SqliteDatabase.open(TestDatabases.dataSource(dir.resolve("app.db")));
    new SqliteEventStoreFactory(db, EventStoreContract.Setup.defaults().registry()).create();
    sagaStore = new SqliteSagaStore(db, new ObjectMapper());
    deadLetters = new SqliteSagaDeadLetterStore(db);
  }

  @AfterEach
  void close() {
    db.close();
  }

  private <S extends SagaState> SagaRunner<S> runner(Saga<S> saga) {
    return SagaRunner.<S>builder()
        .orchestrator(saga)
        .sagaStore(sagaStore)
        .commandBus(KEYED_BUS)
        .sagaDeadLetterStore(deadLetters)
        .forwardFence(false)
        .build();
  }

  private static EventEnvelope event(long offset, DomainEvent event, SagaOrigin origin) {
    return new EventEnvelope(
        GlobalOffset.of(offset),
        StreamId.of(ORDER, AggregateId.of("o-1")),
        new Version(offset),
        new EventType(event.getClass().getSimpleName()),
        event,
        new EventMetadata(
            EventId.of("evt-" + UUID.randomUUID()),
            CommandId.of("cmd-1"),
            null,
            CorrelationId.of("corr-1"),
            null,
            null,
            Instant.now(),
            Map.of(),
            origin));
  }

  @Test
  void aSagaInFlightAcrossARenameOfItsStateClass_completes() {
    var releaseN = runner(new Saga<>(OrderState.class, OrderState::new));
    releaseN.asEventListener().onEvents(List.of(event(1L, new Placed("o-1"), null)));
    assertThat(sagaStore.load(SagaId.of("saga-o-1"), NAME, OrderState.class).orElseThrow().status())
        .isEqualTo(SagaStatus.RUNNING);

    var releaseNPlus1 = runner(new Saga<>(FulfillmentProgress.class, FulfillmentProgress::new));
    assertThatCode(
            () ->
                SagaTypeOwnership.requireNoUnclaimedRows(
                    List.of(releaseNPlus1), List.of(), sagaStore, deadLetters, null, List.of()))
        .as("the release that renames the state class drives the same saga type")
        .doesNotThrowAnyException();
    releaseNPlus1
        .asEventListener()
        .onEvents(
            List.of(
                event(
                    2L, new Shipped("o-1"), SagaOrigin.dispatchedBy(NAME, SagaId.of("saga-o-1")))));

    assertThat(
            sagaStore
                .load(SagaId.of("saga-o-1"), NAME, FulfillmentProgress.class)
                .orElseThrow()
                .status())
        .isEqualTo(SagaStatus.COMPLETED);
    assertThat(deadLetters.findAll(10)).isEmpty();
  }

  /**
   * A saga in flight under a former name refuses the release that renames the saga; a start event
   * of a saga that ended under the former name and was not retyped is quarantined, not delivered
   * again without end.
   */
  @Test
  void aNameChangeWithoutTheDrain_isRefused_andAStartOverAFormerNamesRow_isQuarantined() {
    sagaStore.create(
        SagaId.of("saga-o-1"),
        SagaType.of("orders"),
        new OrderState(SagaStatus.RUNNING, "o-1"),
        SagaStatus.RUNNING);
    var renamed = runner(new Saga<>(OrderState.class, OrderState::new));

    assertThatThrownBy(
            () ->
                SagaTypeOwnership.requireNoUnclaimedRows(
                    List.of(renamed), List.of(), sagaStore, deadLetters, null, List.of()))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("orders: RUNNING=1; saga dead letters: 0");

    sagaStore.update(
        SagaId.of("saga-o-1"),
        SagaType.of("orders"),
        new OrderState(SagaStatus.COMPLETED, "o-1"),
        SagaStatus.COMPLETED,
        1L);
    assertThatCode(
            () -> renamed.asEventListener().onEvents(List.of(event(5L, new Placed("o-1"), null))))
        .doesNotThrowAnyException();

    assertThat(deadLetters.findAll(10))
        .singleElement()
        .satisfies(
            (SagaDeadLetterEntry e) -> {
              assertThat(e.sagaId()).isNull();
              assertThat(e.sagaType()).isEqualTo(NAME);
              assertThat(e.eventOffset()).isEqualTo(GlobalOffset.of(5L));
              assertThat(e.errorType()).isEqualTo(SagaTypeCollisionException.class.getName());
            });
    assertThat(deadLetters.storedSagaTypes()).isEqualTo(Map.of("order-fulfillment", 1L));
    assertThat(sagaStore.storedSagaTypes())
        .isEqualTo(Map.of("orders", Map.of(SagaStatus.COMPLETED, 1L)));
  }
}
