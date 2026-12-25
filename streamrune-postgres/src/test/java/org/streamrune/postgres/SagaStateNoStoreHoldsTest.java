package org.streamrune.postgres;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import java.math.BigDecimal;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.streamrune.core.AggregateState;
import org.streamrune.core.Command;
import org.streamrune.core.CommandInbox;
import org.streamrune.core.Decider;
import org.streamrune.core.DomainEvent;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.EventStore;
import org.streamrune.core.EventTypeRegistry;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.projection.OffsetStore;
import org.streamrune.core.saga.SagaCommand;
import org.streamrune.core.saga.SagaDeadLetterStore;
import org.streamrune.core.saga.SagaId;
import org.streamrune.core.saga.SagaOrchestrator;
import org.streamrune.core.saga.SagaState;
import org.streamrune.core.saga.SagaStateSerializationException;
import org.streamrune.core.saga.SagaStatus;
import org.streamrune.core.saga.SagaStore;
import org.streamrune.core.subscription.StartPosition;
import org.streamrune.core.subscription.SubscriptionConfig;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.EventType;
import org.streamrune.core.types.ProjectionName;
import org.streamrune.core.types.SagaType;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.SubscriptionName;
import org.streamrune.core.types.Version;
import org.streamrune.runtime.PollingEventSubscription;
import org.streamrune.runtime.SagaDeadLetterReplayer;
import org.streamrune.runtime.SagaDeadLetterReplayer.ReplayOutcome;
import org.streamrune.runtime.SagaRunner;
import org.streamrune.runtime.VirtualThreadCommandBus;
import org.streamrune.sqlite.SqliteCommandInbox;
import org.streamrune.sqlite.SqliteDatabase;
import org.streamrune.sqlite.SqliteEventStoreFactory;
import org.streamrune.sqlite.SqliteOffsetStore;
import org.streamrune.sqlite.SqliteSagaDeadLetterStore;
import org.streamrune.sqlite.SqliteSagaStore;
import org.streamrune.test.EventStoreFixture;
import org.streamrune.testsupport.PostgresTestImage;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * A saga whose orchestrator puts a value no store holds into its state, delivered by a running
 * subscription on PostgreSQL and on SQLite: the event is quarantined at its first delivery, the
 * saga is {@code FAULTED}, the subscription goes on with the next saga, and {@code replayAll}
 * recovers the saga once the orchestrator no longer produces the value.
 */
@Testcontainers
class SagaStateNoStoreHoldsTest {

  record Placed(String id) implements DomainEvent {}

  record Noted(String id) implements DomainEvent {}

  record Shipped(String id) implements DomainEvent {}

  record Ship(String id) implements Command {}

  record Empty() implements AggregateState {}

  record FlowState(SagaStatus status, String note, BigDecimal amount) implements SagaState {}

  private static final AggregateType ORDERS = AggregateType.of("ssn_order");
  private static final AggregateType SHIPMENTS = AggregateType.of("ssn_shipment");
  private static final SagaType SAGA_TYPE = SagaType.of("flow-state");
  private static final SubscriptionName SUBSCRIPTION = SubscriptionName.of("flow");
  private static final SagaId A = SagaId.of("saga-a");
  private static final SagaId C = SagaId.of("saga-c");

  /** The events of sagas a and b, so the events of saga c are in the next page. */
  private static final int PAGE = 4;

  private static final EventTypeRegistry TYPES =
      SimpleEventTypeRegistry.builder()
          .registerEvent(Placed.class)
          .registerEvent(Noted.class)
          .registerEvent(Shipped.class)
          .registerState(Empty.class)
          .build();

  /** Puts {@code note} and {@code amount} into the state of saga a on the event of {@code on}. */
  static final class Flow implements SagaOrchestrator<FlowState> {
    final AtomicInteger evolvedA = new AtomicInteger();
    private final Class<? extends DomainEvent> on;
    private final String note;
    private final BigDecimal amount;

    Flow(Class<? extends DomainEvent> on, String note, BigDecimal amount) {
      this.on = on;
      this.note = note;
      this.amount = amount;
    }

    @Override
    public SagaType sagaType() {
      return SAGA_TYPE;
    }

    @Override
    public Class<FlowState> stateType() {
      return FlowState.class;
    }

    @Override
    public FlowState initialState(SagaId sagaId) {
      return new FlowState(SagaStatus.STARTED, "", BigDecimal.ONE);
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
    public Optional<SagaId> correlateByEventData(StreamId streamId, DomainEvent event) {
      return event instanceof Noted noted
          ? Optional.of(SagaId.of("saga-" + noted.id()))
          : Optional.empty();
    }

    @Override
    public FlowState evolve(FlowState state, EventEnvelope event) {
      if (event.event() instanceof Shipped) {
        return state;
      }
      if (on.isInstance(event.event()) && event.streamId().aggregateId().value().equals("a")) {
        evolvedA.incrementAndGet();
        return new FlowState(SagaStatus.RUNNING, note, amount);
      }
      return new FlowState(
          SagaStatus.RUNNING, event.event().getClass().getSimpleName(), BigDecimal.ONE);
    }

    @Override
    public List<SagaCommand> handle(FlowState state, EventEnvelope event) {
      return event.event() instanceof Noted noted
          ? List.of(SagaCommand.of(new Ship(noted.id()), AggregateId.of(noted.id())))
          : List.of();
    }

    @Override
    public List<SagaCommand> compensate(
        FlowState state, Throwable failure, SagaCommand failedCommand) {
      return List.of();
    }
  }

  static final class Shipping implements Decider<Ship, Empty, DomainEvent> {
    @Override
    public Empty initialState() {
      return new Empty();
    }

    @Override
    public List<DomainEvent> decide(Ship command, Empty state) {
      return List.of(new Shipped(command.id()));
    }

    @Override
    public Empty evolve(Empty state, DomainEvent event) {
      return state;
    }
  }

  @Container
  static final PostgreSQLContainer PG =
      PostgresTestImage.container().withDatabaseName("saga_state_no_store_holds");

  @TempDir Path dir;

  private final Deque<AutoCloseable> open = new ArrayDeque<>();
  private EventStore events;
  private CommandInbox inbox;
  private OffsetStore offsets;
  private SagaStore sagas;
  private SagaDeadLetterStore deadLetters;

  @AfterEach
  void close() throws Exception {
    while (!open.isEmpty()) {
      open.pop().close();
    }
  }

  private HikariDataSource pool(String url) {
    HikariConfig config = new HikariConfig();
    config.setJdbcUrl(url);
    config.setMaximumPoolSize(6);
    HikariDataSource pool = new HikariDataSource(config);
    open.push(pool);
    return pool;
  }

  private void openPostgres(ObjectMapper mapper) throws SQLException {
    String credentials =
        (PG.getJdbcUrl().contains("?") ? "&" : "?")
            + "user="
            + PG.getUsername()
            + "&password="
            + PG.getPassword();
    HikariDataSource pool = pool(PG.getJdbcUrl() + credentials);
    var postgresInbox = new PostgresCommandInbox(pool);
    PostgresEventStore store =
        new PostgresEventStoreFactory(pool, TYPES).commandInbox(postgresInbox).create();
    open.push(store);
    try (Connection connection = pool.getConnection();
        Statement statement = connection.createStatement()) {
      statement.execute(
          "TRUNCATE event_stream, command_inbox, saga_state, saga_dead_letters,"
              + " subscription_checkpoint");
      statement.execute("ALTER SEQUENCE IF EXISTS event_stream_global_offset_seq RESTART");
    }
    events = store;
    inbox = postgresInbox;
    offsets = new PostgresOffsetStore(pool);
    sagas = new PostgresSagaStore(pool, mapper);
    deadLetters = new PostgresSagaDeadLetterStore(pool);
  }

  private void openSqlite(ObjectMapper mapper) {
    HikariDataSource pool =
        pool(
            "jdbc:sqlite:file:"
                + dir.resolve("saga.db")
                + "?journal_mode=WAL&synchronous=FULL&foreign_keys=true&busy_timeout=5000"
                + "&transaction_mode=IMMEDIATE&secure_delete=true");
    SqliteDatabase database = SqliteDatabase.open(pool);
    open.push(database);
    var sqliteInbox = new SqliteCommandInbox(database);
    events = new SqliteEventStoreFactory(database, TYPES).commandInbox(sqliteInbox).create();
    inbox = sqliteInbox;
    offsets = new SqliteOffsetStore(database);
    sagas = new SqliteSagaStore(database, mapper);
    deadLetters = new SqliteSagaDeadLetterStore(database);
  }

  private SagaRunner<FlowState> runner(Flow flow) {
    VirtualThreadCommandBus bus =
        VirtualThreadCommandBus.builder()
            .eventTypeRegistry(TYPES)
            .eventStore(events)
            .commandInbox(inbox)
            .register(SHIPMENTS, Ship.class, c -> AggregateId.of(c.id()), new Shipping())
            .build();
    open.push(bus);
    return SagaRunner.<FlowState>builder()
        .orchestrator(flow)
        .sagaStore(sagas)
        .commandBus(bus)
        .sagaDeadLetterStore(deadLetters)
        .build();
  }

  private SagaDeadLetterReplayer replayer(SagaRunner<FlowState> runner, Clock clock) {
    return SagaDeadLetterReplayer.builder()
        .sagaDeadLetterStore(deadLetters)
        .sagaStore(sagas)
        .eventStore(events)
        .sagaRunner(runner)
        .inboxRetentionMaxAge(Duration.ofDays(7))
        .clock(clock)
        .build();
  }

  private PollingEventSubscription subscribe(SagaRunner<FlowState> runner) {
    PollingEventSubscription subscription =
        PollingEventSubscription.builder()
            .subscriptionName(SUBSCRIPTION)
            .eventStore(events)
            .offsetStore(offsets)
            .sagaRunner(runner)
            .startAt(StartPosition.BEGINNING)
            .config(SubscriptionConfig.pollingOnly(Duration.ofMillis(20)))
            .fetchSize(PAGE)
            .build();
    subscription.start();
    return subscription;
  }

  private void append(String id, int version, DomainEvent event) {
    StreamId stream = StreamId.of(ORDERS, AggregateId.of(id));
    events.append(
        stream,
        List.of(
            EventStoreFixture.event(
                stream,
                new Version(version + 1),
                EventType.of(event.getClass().getSimpleName()),
                event)),
        new Version(version));
  }

  private static boolean within(Duration limit, BooleanSupplier condition)
      throws InterruptedException {
    long deadline = System.nanoTime() + limit.toNanos();
    while (!condition.getAsBoolean()) {
      if (System.nanoTime() > deadline) {
        return false;
      }
      Thread.sleep(10);
    }
    return true;
  }

  private SagaStatus status(SagaId id) {
    return sagas.load(id, SAGA_TYPE, FlowState.class).map(l -> l.status()).orElse(null);
  }

  /** Whether the saga applied its second event. */
  private boolean noted(SagaId id) {
    return sagas
        .load(id, SAGA_TYPE, FlowState.class)
        .filter(l -> l.state().note().equals("Noted"))
        .isPresent();
  }

  private int shipments(String id) {
    return events
        .readStream(StreamId.of(SHIPMENTS, AggregateId.of(id)), Version.initial(), 10)
        .size();
  }

  @ParameterizedTest(name = "{1} in the state of {2} on {0}")
  @CsvSource({
    "POSTGRES, NUL, CORRELATED",
    "POSTGRES, NUL, START",
    "POSTGRES, NUMBER, CORRELATED",
    "POSTGRES, ESCAPED_HALF, CORRELATED",
    "POSTGRES, ESCAPED_HALF, START",
    "SQLITE, NUL, CORRELATED",
    "SQLITE, NUL, START",
    "SQLITE, NUMBER, CORRELATED",
    "SQLITE, ESCAPED_HALF, CORRELATED",
    "SQLITE, ESCAPED_HALF, START"
  })
  void theEventIsQuarantinedAtOnceAndTheSagaRecoversOnceTheOrchestratorIsFixed(
      String backend, String value, String at) throws Exception {
    ObjectMapper mapper = new ObjectMapper();
    if (value.equals("ESCAPED_HALF")) {
      mapper.getFactory().enable(JsonGenerator.Feature.ESCAPE_NON_ASCII);
    }
    if (backend.equals("POSTGRES")) {
      openPostgres(mapper);
    } else {
      openSqlite(mapper);
    }
    Class<? extends DomainEvent> on = at.equals("START") ? Placed.class : Noted.class;
    Flow broken =
        switch (value) {
          case "NUL" -> new Flow(on, "x\u0000", BigDecimal.ONE);
          case "NUMBER" -> new Flow(on, "x", new BigDecimal("1E+200000"));
          default -> new Flow(on, "x\uD83D", BigDecimal.ONE);
        };
    for (String id : List.of("a", "b", "c")) {
      append(id, 0, new Placed(id));
      append(id, 1, new Noted(id));
    }

    try (PollingEventSubscription subscription = subscribe(runner(broken))) {
      boolean passed = within(Duration.ofSeconds(10), () -> noted(C));
      String seen =
          "deliveries of the event="
              + broken.evolvedA.get()
              + ", a="
              + status(A)
              + ", c="
              + status(C)
              + ", checkpoint="
              + offsets.getLastOffset(ProjectionName.of(SUBSCRIPTION.value()))
              + ", entries="
              + deadLetters.findBySaga(A).size()
              + ", subscription="
              + subscription.state()
              + ", failures="
              + subscription.consecutiveFailures();
      assertThat(passed).as("the next page is delivered: " + seen).isTrue();
      assertThat(status(A)).as(seen).isEqualTo(SagaStatus.FAULTED);
      assertThat(broken.evolvedA).as(seen).hasValue(1);
    }
    assertThat(deadLetters.findBySaga(A))
        .filteredOn(e -> e.errorType().equals(SagaStateSerializationException.class.getName()))
        .hasSize(1);

    SagaRunner<FlowState> fixed = runner(new Flow(on, "Noted", BigDecimal.ONE));
    if (at.equals("CORRELATED")) {
      // The event sent a command before the refused write, and the inbox can have forgotten it.
      Clock later = Clock.offset(Clock.systemUTC(), Duration.ofDays(8));
      assertThat(replayer(fixed, later).replayAll(A))
          .containsExactly(ReplayOutcome.STALE_REDRIVE_BLOCKED);
      assertThat(status(A)).isEqualTo(SagaStatus.FAULTED);
    }
    SagaDeadLetterReplayer replayer = replayer(fixed, Clock.systemUTC());
    assertThat(replayer.replayAll(A)).containsOnly(ReplayOutcome.REPLAYED);
    assertThat(status(A)).isEqualTo(SagaStatus.RUNNING);
    assertThat(noted(A)).isTrue();
    assertThat(shipments("a")).as("the command runs once").isEqualTo(1);
    assertThat(deadLetters.findBySaga(A)).isEmpty();
  }
}
