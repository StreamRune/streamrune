package org.streamrune.postgres;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.postgresql.ds.PGSimpleDataSource;
import org.streamrune.core.Command;
import org.streamrune.core.CommandBus;
import org.streamrune.core.DomainEvent;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.EventMetadata;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.StopSignal;
import org.streamrune.core.saga.SagaCommand;
import org.streamrune.core.saga.SagaDeadLetterStore.SagaDeadLetterEntry;
import org.streamrune.core.saga.SagaId;
import org.streamrune.core.saga.SagaOrchestrator;
import org.streamrune.core.saga.SagaState;
import org.streamrune.core.saga.SagaStatus;
import org.streamrune.core.saga.SagaTypeCollisionException;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.CommandId;
import org.streamrune.core.types.CorrelationId;
import org.streamrune.core.types.EventId;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.IdempotencyKey;
import org.streamrune.core.types.SagaType;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.Version;
import org.streamrune.runtime.SagaDeadLetterReplayer;
import org.streamrune.runtime.SagaDeadLetterReplayer.ReplayOutcome;
import org.streamrune.runtime.SagaRunner;
import org.streamrune.test.InMemoryEventStore;
import org.streamrune.test.TestEventTypes;
import org.streamrune.testsupport.PostgresTestImage;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * A start event whose saga id is held by a row of another saga type, over the PostgreSQL stores,
 * where a null-saga entry is a new row on every publish: the start is quarantined once however
 * often it is delivered, with its target, so retention keeps it and the faulted backlog gauge
 * counts it; a replay before the repair adds no row; after the retype the replay discards it.
 */
@Testcontainers
class PostgresSagaTypeCollisionTest {

  private static final SagaType NAME = SagaType.of("fulfillment");
  private static final SagaType FORMER = SagaType.of("order-fulfillment");
  private static final SagaId SHARED = SagaId.of("shared-x");
  private static final AggregateType ORDER = AggregateType.of("order");

  record Started(String id) implements DomainEvent {}

  record State(SagaStatus status) implements SagaState {}

  /** A saga that {@link Started} starts under {@link #SHARED}. */
  static final class Saga implements SagaOrchestrator<State> {
    @Override
    public SagaType sagaType() {
      return NAME;
    }

    @Override
    public Class<State> stateType() {
      return State.class;
    }

    @Override
    public State initialState(SagaId sagaId) {
      return new State(SagaStatus.STARTED);
    }

    @Override
    public boolean isStartEvent(EventEnvelope event) {
      return event.event() instanceof Started;
    }

    @Override
    public SagaId extractSagaId(EventEnvelope event) {
      return SHARED;
    }

    @Override
    public State evolve(State state, EventEnvelope event) {
      return new State(SagaStatus.RUNNING);
    }

    @Override
    public List<SagaCommand> handle(State state, EventEnvelope event) {
      return List.of();
    }

    @Override
    public List<SagaCommand> compensate(State state, Throwable failure, SagaCommand failed) {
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

  @Container
  static final PostgreSQLContainer PG =
      new PostgreSQLContainer(PostgresTestImage.NAME).withDatabaseName("saga_type_collision");

  private static PGSimpleDataSource dataSource;

  private PostgresSagaStore sagaStore;
  private PostgresSagaDeadLetterStore deadLetters;

  @BeforeAll
  static void schema() {
    dataSource = new PGSimpleDataSource();
    dataSource.setUrl(PG.getJdbcUrl());
    dataSource.setUser(PG.getUsername());
    dataSource.setPassword(PG.getPassword());
    new PostgresEventStoreFactory(
            dataSource, SimpleEventTypeRegistry.builder().registerEvent(Started.class).build())
        .create();
  }

  @BeforeEach
  void emptyTables() throws SQLException {
    try (var connection = dataSource.getConnection();
        var statement = connection.createStatement()) {
      statement.execute("TRUNCATE saga_state, saga_dead_letters");
    }
    sagaStore = new PostgresSagaStore(dataSource, new ObjectMapper());
    deadLetters = new PostgresSagaDeadLetterStore(dataSource);
  }

  @Test
  void aStartOverAnotherTypesRow_isRecordedOnce_keptByRetention_andDiscardedAfterTheRetype() {
    sagaStore.create(SHARED, FORMER, new State(SagaStatus.COMPLETED), SagaStatus.COMPLETED);
    var events =
        new InMemoryEventStore(
            SimpleEventTypeRegistry.builder().registerEvent(Started.class).build());
    var stream = StreamId.of(ORDER, AggregateId.of("o-1"));
    events.append(
        stream,
        List.of(
            new EventEnvelope(
                GlobalOffset.initial(),
                stream,
                Version.initial(),
                TestEventTypes.simpleName(Started.class),
                new Started("o-1"),
                new EventMetadata(
                    EventId.of("evt-" + UUID.randomUUID()),
                    CommandId.of("cmd-1"),
                    null,
                    CorrelationId.of("corr-1"),
                    null,
                    null,
                    Instant.now()))),
        Version.initial());
    EventEnvelope start = events.readGlobalStream(GlobalOffset.initial(), 1).getFirst();
    SagaRunner<State> runner =
        SagaRunner.<State>builder()
            .orchestrator(new Saga())
            .sagaStore(sagaStore)
            .commandBus(KEYED_BUS)
            .sagaDeadLetterStore(deadLetters)
            .forwardFence(false)
            .build();
    SagaDeadLetterReplayer replayer =
        SagaDeadLetterReplayer.builder()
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
              assertThat(e.sagaType()).isEqualTo(NAME);
              assertThat(e.targetSagaId()).isEqualTo(SHARED);
              assertThat(e.errorType()).isEqualTo(SagaTypeCollisionException.class.getName());
            });
    assertThat(deadLetters.countFaultedBacklog()).isEqualTo(1);
    assertThat(
            deadLetters.deleteOlderThan(Instant.now().plus(Duration.ofDays(30)), StopSignal.NEVER))
        .isZero();

    assertThat(replayer.replay(null, start.globalOffset())).isEqualTo(ReplayOutcome.STILL_POISON);
    assertThat(deadLetters.findAll(10)).hasSize(1);

    sagaStore.delete(SHARED, FORMER);
    sagaStore.create(SHARED, NAME, new State(SagaStatus.COMPLETED), SagaStatus.COMPLETED);
    assertThat(replayer.replay(null, start.globalOffset())).isEqualTo(ReplayOutcome.REPLAYED);
    assertThat(deadLetters.findAll(10)).isEmpty();
  }

  /** The SQL of the drain-and-switch on the guide page runs on the PostgreSQL baseline. */
  @Test
  void theDrainAndSwitchSqlOfTheGuideRunsOnPostgres() throws Exception {
    List<String> statements = drainAndSwitchStatements();
    assertThat(statements).hasSize(5);
    try (var connection = dataSource.getConnection();
        var statement = connection.createStatement()) {
      for (String sql : statements) {
        org.assertj.core.api.Assertions.assertThatCode(() -> statement.execute(sql))
            .as(sql)
            .doesNotThrowAnyException();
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
