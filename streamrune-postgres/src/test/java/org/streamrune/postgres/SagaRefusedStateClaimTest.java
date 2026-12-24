package org.streamrune.postgres;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.streamrune.core.AggregateState;
import org.streamrune.core.Command;
import org.streamrune.core.Decider;
import org.streamrune.core.DomainEvent;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.EventStore;
import org.streamrune.core.EventTypeRegistry;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.saga.LoadedSaga;
import org.streamrune.core.saga.SagaCommand;
import org.streamrune.core.saga.SagaDecider;
import org.streamrune.core.saga.SagaId;
import org.streamrune.core.saga.SagaState;
import org.streamrune.core.saga.SagaStatus;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.SagaType;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.Version;
import org.streamrune.runtime.SagaCompensationRetrySweeper;
import org.streamrune.runtime.SagaCompensationRetrySweeperTestAccess;
import org.streamrune.runtime.SagaDeadLetterReplayer;
import org.streamrune.runtime.SagaDeadLetterReplayer.CompensateOutcome;
import org.streamrune.runtime.SagaDeadLetterReplayer.ResumeOutcome;
import org.streamrune.runtime.SagaRunner;
import org.streamrune.runtime.SagaTimeoutRunner;
import org.streamrune.runtime.SagaTimeoutRunnerTestAccess;
import org.streamrune.runtime.VirtualThreadCommandBus;
import org.streamrune.sqlite.SqliteCommandInbox;
import org.streamrune.sqlite.SqliteDatabase;
import org.streamrune.sqlite.SqliteEventStoreFactory;
import org.streamrune.sqlite.SqliteSagaDeadLetterStore;
import org.streamrune.sqlite.SqliteSagaStore;
import org.streamrune.test.MutableClock;

/**
 * A SQLite row whose state holds U+0000, as {@code 1.0.0} stores it: it loads and no write takes it
 * back. The timeout runner and the compensation-retry sweeper fault such a saga at their first
 * attempt and go on with the next saga in the same cycle, even with one saga per batch; the stored
 * state stays for the repair, and the operator's call completes the saga after it.
 */
class SagaRefusedStateClaimTest {

  record Refunded(String id) implements DomainEvent {}

  record Refund(String id) implements Command {}

  record Empty() implements AggregateState {}

  record FlowState(SagaStatus status, String note) implements SagaState {}

  private static final AggregateType REFUNDS = AggregateType.of("src_refund");
  private static final SagaType TYPE = SagaType.of("refused-state");
  private static final SagaId BAD = SagaId.of("bad");
  private static final SagaId GOOD = SagaId.of("good");
  private static final Duration TIMEOUT = Duration.ofMinutes(5);
  private static final EventTypeRegistry TYPES =
      SimpleEventTypeRegistry.builder()
          .registerEvent(Refunded.class)
          .registerState(Empty.class)
          .build();

  /** Refunds the order its state names: the id of the saga. */
  static final class Flow implements SagaDecider<FlowState> {
    @Override
    public SagaType sagaType() {
      return TYPE;
    }

    @Override
    public Class<FlowState> stateType() {
      return FlowState.class;
    }

    @Override
    public FlowState initialState(SagaId sagaId) {
      return new FlowState(SagaStatus.STARTED, sagaId.value());
    }

    @Override
    public FlowState evolve(FlowState state, EventEnvelope event) {
      return state;
    }

    @Override
    public List<SagaCommand> handle(FlowState state, EventEnvelope event) {
      return List.of();
    }

    @Override
    public List<SagaCommand> compensate(
        FlowState state, Throwable failure, SagaCommand failedCommand) {
      String order = state.note().replace("\0", "");
      return List.of(SagaCommand.of(new Refund(order), AggregateId.of(order)));
    }

    @Override
    public Optional<Duration> timeout() {
      return Optional.of(TIMEOUT);
    }
  }

  static final class Refunding implements Decider<Refund, Empty, DomainEvent> {
    @Override
    public Empty initialState() {
      return new Empty();
    }

    @Override
    public List<DomainEvent> decide(Refund command, Empty state) {
      return List.of(new Refunded(command.id()));
    }

    @Override
    public Empty evolve(Empty state, DomainEvent event) {
      return state;
    }
  }

  @TempDir Path dir;

  private final MutableClock clock = MutableClock.startingAt(Instant.now());
  private final Flow flow = new Flow();
  private HikariDataSource pool;
  private SqliteDatabase database;
  private EventStore events;
  private SqliteSagaStore sagas;
  private VirtualThreadCommandBus bus;
  private SagaRunner<FlowState> runner;
  private SagaDeadLetterReplayer replayer;

  @BeforeEach
  void open() {
    HikariConfig config = new HikariConfig();
    config.setJdbcUrl(
        "jdbc:sqlite:file:"
            + dir.resolve("saga.db")
            + "?journal_mode=WAL&synchronous=FULL&foreign_keys=true&busy_timeout=5000"
            + "&transaction_mode=IMMEDIATE&secure_delete=true");
    config.setMaximumPoolSize(4);
    pool = new HikariDataSource(config);
    database = SqliteDatabase.open(pool);
    var inbox = new SqliteCommandInbox(database);
    events = new SqliteEventStoreFactory(database, TYPES).commandInbox(inbox).create();
    sagas = new SqliteSagaStore(database, new ObjectMapper(), clock);
    var deadLetters = new SqliteSagaDeadLetterStore(database);
    bus =
        VirtualThreadCommandBus.builder()
            .eventTypeRegistry(TYPES)
            .eventStore(events)
            .commandInbox(inbox)
            .register(REFUNDS, Refund.class, c -> AggregateId.of(c.id()), new Refunding())
            .build();
    runner =
        SagaRunner.<FlowState>builder()
            .decider(flow)
            .startWhen(event -> false)
            .extractSagaId(event -> GOOD)
            .sagaStore(sagas)
            .commandBus(bus)
            .sagaDeadLetterStore(deadLetters)
            .build();
    replayer =
        SagaDeadLetterReplayer.builder()
            .sagaDeadLetterStore(deadLetters)
            .sagaStore(sagas)
            .eventStore(events)
            .sagaRunner(runner)
            .inboxRetentionMaxAge(Duration.ofDays(7))
            .clock(clock)
            .build();
  }

  @AfterEach
  void close() {
    bus.close();
    database.close();
    pool.close();
  }

  /** The saga {@code id} at {@code RUNNING}, one second after the one before it. */
  private void running(SagaId id) {
    clock.advance(Duration.ofSeconds(1));
    sagas.create(id, TYPE, new FlowState(SagaStatus.RUNNING, id.value()), SagaStatus.RUNNING);
  }

  private void execute(String sql) throws SQLException {
    try (Connection connection = pool.getConnection();
        Statement statement = connection.createStatement()) {
      assertThat(statement.executeUpdate(sql)).isEqualTo(1);
    }
  }

  private void plantU0000() throws SQLException {
    execute(
        "UPDATE saga_state SET state_json = replace(state_json, '\"bad\"', '\"bad\\u0000\"')"
            + " WHERE saga_id = 'bad'");
  }

  /** The repair of the SQLite guide. */
  private void repair() throws SQLException {
    execute(
        "UPDATE saga_state SET state_json = replace(state_json, '\\u0000', '')"
            + " WHERE saga_id = 'bad' AND saga_type = 'refused-state'");
  }

  private LoadedSaga<FlowState> row(SagaId id) {
    return sagas.load(id, TYPE, FlowState.class).orElseThrow();
  }

  private int refunds(SagaId id) {
    return events
        .readStream(StreamId.of(REFUNDS, AggregateId.of(id.value())), Version.initial(), 10)
        .size();
  }

  private void assertFaultedWithItsState(SagaStatus before) {
    assertThat(row(GOOD).status()).as("the next saga").isEqualTo(SagaStatus.COMPENSATED);
    assertThat(refunds(GOOD)).isEqualTo(1);
    assertThat(row(BAD).status()).isEqualTo(SagaStatus.FAULTED);
    assertThat(row(BAD).preFaultStatus()).isEqualTo(before);
    assertThat(row(BAD).state().note()).as("the stored state stays").isEqualTo("bad\0");
  }

  @Test
  void aTimeoutClaimFaultsTheSagaAndTheNextOneIsClaimedInTheSamePoll() throws SQLException {
    running(BAD);
    running(GOOD);
    plantU0000();
    clock.advance(TIMEOUT.plusSeconds(10));
    try (SagaTimeoutRunner<FlowState> timeouts =
        SagaTimeoutRunner.<FlowState>builder()
            .decider(flow)
            .sagaStore(sagas)
            .commandBus(bus)
            .sagaRunner(runner)
            .batchSize(1)
            .clock(clock)
            .build()) {
      SagaTimeoutRunnerTestAccess.pollOnce(timeouts);

      assertFaultedWithItsState(SagaStatus.RUNNING);
      assertThat(refunds(BAD)).as("nothing is dispatched before the claim").isZero();
      long version = row(BAD).version();
      SagaTimeoutRunnerTestAccess.pollOnce(timeouts);
      assertThat(row(BAD).version()).as("no later poll selects it").isEqualTo(version);
    }
    assertThat(replayer.compensateFaulted(BAD)).isEqualTo(CompensateOutcome.POISON);
    assertThat(row(BAD).status()).isEqualTo(SagaStatus.FAULTED);

    repair();
    assertThat(replayer.compensateFaulted(BAD)).isEqualTo(CompensateOutcome.TERMINAL);
    assertThat(row(BAD).status()).isEqualTo(SagaStatus.COMPENSATED);
    assertThat(refunds(BAD)).isEqualTo(1);
  }

  @Test
  void aResumedCompensationFaultsTheSagaAndTheNextOneIsResumedInTheSameSweep() throws SQLException {
    for (SagaId id : List.of(BAD, GOOD)) {
      running(id);
      sagas.claimCompensating(id, TYPE, row(id).state(), 1, null);
    }
    plantU0000();
    clock.advance(Duration.ofMinutes(2));
    try (SagaCompensationRetrySweeper<FlowState> sweeper =
        SagaCompensationRetrySweeper.<FlowState>builder()
            .sagaRunner(runner)
            .sagaStore(sagas)
            .retryInterval(Duration.ofMinutes(1))
            .giveUpAfter(Duration.ofHours(1))
            .batchSize(1)
            .clock(clock)
            .build()) {
      SagaCompensationRetrySweeperTestAccess.sweepOnce(sweeper);
    }

    assertFaultedWithItsState(SagaStatus.COMPENSATING);
    assertThat(row(BAD).episodeVersion()).as("the episode is kept").isEqualTo(2L);
    assertThat(refunds(BAD)).as("the compensation ran before the refused write").isEqualTo(1);

    repair();
    assertThat(replayer.resumeFaulted(BAD)).isEqualTo(ResumeOutcome.RESUMED);
    assertThat(row(BAD).status()).isEqualTo(SagaStatus.COMPENSATED);
    assertThat(refunds(BAD)).as("the resume does not refund again").isEqualTo(1);
  }
}
