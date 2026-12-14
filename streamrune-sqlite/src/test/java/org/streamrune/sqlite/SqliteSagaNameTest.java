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
                    List.of(releaseNPlus1),
                    List.of(),
                    List.of(sagaStore),
                    List.of(deadLetters),
                    null,
                    List.of()))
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
                    List.of(renamed),
                    List.of(),
                    List.of(sagaStore),
                    List.of(deadLetters),
                    null,
                    List.of()))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("orders: RUNNING=1\n");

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
    assertThat(deadLetters.storedSagaTypes()).containsExactly("order-fulfillment");
    assertThat(sagaStore.storedSagaTypes()).containsExactly("orders");
  }

  /**
   * The collision cases over the SQLite stores, where a null-saga entry is a new row on every
   * publish: a start over a former name's row is recorded once however often it is delivered, with
   * its target, kept by retention and counted by the faulted backlog; a replay before the repair
   * adds no row; after the retype the replay discards the entry.
   */
  @Test
  void aStartOverAnotherTypesRow_isRecordedOnce_keptByRetention_andDiscardedAfterTheRetype() {
    SagaId shared = SagaId.of("saga-o-1");
    sagaStore.create(
        shared,
        SagaType.of("orders"),
        new OrderState(SagaStatus.COMPLETED, "o-1"),
        SagaStatus.COMPLETED);
    var events =
        new org.streamrune.test.InMemoryEventStore(
            org.streamrune.core.SimpleEventTypeRegistry.builder()
                .registerEvent(Placed.class)
                .build());
    var stream = StreamId.of(ORDER, AggregateId.of("o-1"));
    events.append(stream, List.of(event(0L, new Placed("o-1"), null)), Version.initial());
    EventEnvelope start = events.readGlobalStream(GlobalOffset.initial(), 1).getFirst();
    var runner = runner(new Saga<>(OrderState.class, OrderState::new));
    var replayer =
        org.streamrune.runtime.SagaDeadLetterReplayer.builder()
            .sagaDeadLetterStore(deadLetters)
            .sagaStore(sagaStore)
            .eventStore(events)
            .sagaRunner(runner)
            .build();

    for (int delivery = 0; delivery < 3; delivery++) {
      runner.asEventListener().onEvents(List.of(start));
    }

    assertThat(deadLetters.findAll(10))
        .singleElement()
        .satisfies(
            (SagaDeadLetterEntry e) -> {
              assertThat(e.sagaId()).isNull();
              assertThat(e.targetSagaId()).isEqualTo(shared);
              assertThat(e.errorType()).isEqualTo(SagaTypeCollisionException.class.getName());
            });
    assertThat(deadLetters.countFaultedBacklog()).isEqualTo(1);
    assertThat(
            deadLetters.deleteOlderThan(
                Instant.now().plus(java.time.Duration.ofDays(30)),
                org.streamrune.core.StopSignal.NEVER))
        .isZero();

    assertThat(replayer.replay(null, start.globalOffset()))
        .isEqualTo(org.streamrune.runtime.SagaDeadLetterReplayer.ReplayOutcome.STILL_POISON);
    assertThat(deadLetters.findAll(10)).hasSize(1);

    sagaStore.delete(shared, SagaType.of("orders"));
    sagaStore.create(
        shared, NAME, new OrderState(SagaStatus.COMPLETED, "o-1"), SagaStatus.COMPLETED);
    assertThat(replayer.replay(null, start.globalOffset()))
        .isEqualTo(org.streamrune.runtime.SagaDeadLetterReplayer.ReplayOutcome.REPLAYED);
    assertThat(deadLetters.findAll(10)).isEmpty();
  }

  /**
   * The CHECK of the saga type columns refuses a value with an embedded NUL, which GLOB and {@code
   * length} read only up to the NUL.
   */
  @Test
  void theSagaTypeCheckRefusesAnEmbeddedNul() throws Exception {
    try (var connection = db.dataSource().getConnection();
        var statement = connection.createStatement()) {
      assertThatThrownBy(
              () ->
                  statement.execute(
                      "INSERT INTO saga_state (saga_id, saga_type, status, state_json, created_at,"
                          + " deadline_from, updated_at) VALUES ('s-nul', 'a' || char(0) || 'b',"
                          + " 'RUNNING', '{}', 0, 0, 0)"))
          .isInstanceOf(java.sql.SQLException.class)
          .hasMessageContaining("CHECK constraint failed");
    }
  }

  /** The SQL of the drain-and-switch on the guide page runs on the SQLite baseline as written. */
  @Test
  void theDrainAndSwitchSqlOfTheGuideRunsOnSqlite() throws Exception {
    List<String> statements = drainAndSwitchStatements();
    assertThat(statements).hasSize(5);
    try (var connection = db.dataSource().getConnection();
        var statement = connection.createStatement()) {
      for (String sql : statements) {
        assertThatCode(() -> statement.execute(sql)).as(sql).doesNotThrowAnyException();
      }
    }
  }

  /** The SQL statements of the drain-and-switch on the type names guide page, in page order. */
  static List<String> drainAndSwitchStatements() throws java.io.IOException {
    java.nio.file.Path dir = java.nio.file.Path.of("").toAbsolutePath();
    while (!java.nio.file.Files.exists(dir.resolve("settings.gradle.kts"))) {
      dir = dir.getParent();
    }
    String page = java.nio.file.Files.readString(dir.resolve("docs/guide/advanced/type-names.md"));
    int from = page.indexOf("### Changing a saga's name: drain and switch");
    String section = page.substring(from, page.indexOf("**Adding a saga type.**", from));
    List<String> statements = new java.util.ArrayList<>();
    var block = java.util.regex.Pattern.compile("(?s)```sql\n(.*?)```").matcher(section);
    while (block.find()) {
      for (String statement : block.group(1).split(";")) {
        if (!statement.isBlank()) {
          statements.add(statement.strip());
        }
      }
    }
    return statements;
  }
}
