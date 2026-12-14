package org.streamrune.postgres;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.within;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.streamrune.core.AggregateState;
import org.streamrune.core.Command;
import org.streamrune.core.Decider;
import org.streamrune.core.DomainEvent;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.EventTypeRegistry;
import org.streamrune.core.RetryPolicy;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.UnknownEventTypeException;
import org.streamrune.core.UnregisteredEventClassException;
import org.streamrune.core.backend.AppendMode;
import org.streamrune.core.saga.SagaCommand;
import org.streamrune.core.saga.SagaDeadLetterStore;
import org.streamrune.core.saga.SagaDeadLetterStore.SagaDeadLetterEntry;
import org.streamrune.core.saga.SagaId;
import org.streamrune.core.saga.SagaOrchestrator;
import org.streamrune.core.saga.SagaState;
import org.streamrune.core.saga.SagaStatus;
import org.streamrune.core.saga.SagaStore;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.SagaType;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.Version;
import org.streamrune.runtime.LocalStripedLocker;
import org.streamrune.runtime.SagaDeadLetterReplayer;
import org.streamrune.runtime.SagaDeadLetterReplayer.ReplayOutcome;
import org.streamrune.runtime.SagaRunner;
import org.streamrune.runtime.VirtualThreadCommandBus;
import org.streamrune.test.ForwardingSagaDeadLetterStore;
import org.streamrune.test.ForwardingSagaStore;
import org.streamrune.testsupport.PostgresTestImage;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * A saga's forward command refused for an event type name, on PostgreSQL with the event store in
 * either append mode: the step's first command committed with its inbox row, the second is refused,
 * and the runner's poison write — the saga dead-letter entry with the saga's shield, then the fault
 * of the genesis-pending row — lands after that commit. The saga is {@code FAULTED}, nothing is
 * compensated, and {@code replayAll} after the fix answers the first command from the inbox, runs
 * the rest once and completes the saga. A process stopped before or after either write of the
 * quarantine converges when the event is delivered again.
 */
@Testcontainers
class PostgresSagaNamingQuarantineTest {

  static final AggregateType ORDERS = AggregateType.of("nqp_order");
  static final AggregateType STOCK = AggregateType.of("nqp_stock");
  static final AggregateType SHIPMENTS = AggregateType.of("nqp_shipment");
  static final AggregateType CUSTOMERS = AggregateType.of("nqp_customer");
  static final AggregateType PAYMENTS = AggregateType.of("nqp_payment");
  static final SagaType SAGA_TYPE = SagaType.of("flow-state");

  /** The error types of the entries a hold writes behind a saga's poison. */
  static final Set<String> HOLD_ERROR_TYPES =
      Set.of(
          "org.streamrune.runtime.SagaEventHeldException",
          "org.streamrune.runtime.SagaSkippedWhileFaultedException");

  record PlaceOrder(String id) implements Command {}

  record OrderPlaced(String id) implements DomainEvent {}

  record ReserveStock(String id) implements Command {}

  record StockReserved(String id) implements DomainEvent {}

  record ShipOrder(String id) implements Command {}

  record OrderShipped(String id) implements DomainEvent {}

  record NotifyCustomer(String id) implements Command {}

  record CustomerNotified(String id) implements DomainEvent {}

  record RefundPayment(String id) implements Command {}

  record PaymentRefunded(String id) implements DomainEvent {}

  record Empty() implements AggregateState {}

  record FlowState(SagaStatus status, String id) implements SagaState {}

  /** The store's names, and the bus's after the fix. */
  static final EventTypeRegistry FIXED = registry(true, null);

  /** The bus's names before the fix: {@link OrderShipped} is forgotten. */
  static final EventTypeRegistry BROKEN = registry(false, null);

  /** A bus that names {@link OrderShipped} with a name the store does not know. */
  static final EventTypeRegistry MISMATCHED = registry(false, "order.shipped");

  static EventTypeRegistry registry(boolean shipped, String shippedName) {
    var builder =
        SimpleEventTypeRegistry.builder()
            .registerEvent(OrderPlaced.class)
            .registerEvent(StockReserved.class)
            .registerEvent(CustomerNotified.class)
            .registerEvent(PaymentRefunded.class)
            .registerState(Empty.class);
    if (shipped) {
      builder.registerEvent(OrderShipped.class);
    }
    if (shippedName != null) {
      builder.registerEvent(shippedName, OrderShipped.class);
    }
    return builder.build();
  }

  static final class Emit<C extends Command> implements Decider<C, Empty, DomainEvent> {
    final AtomicInteger decisions = new AtomicInteger();
    private final Function<C, DomainEvent> event;

    Emit(Function<C, DomainEvent> event) {
      this.event = event;
    }

    @Override
    public Empty initialState() {
      return new Empty();
    }

    @Override
    public List<DomainEvent> decide(C command, Empty state) {
      decisions.incrementAndGet();
      return List.of(event.apply(command));
    }

    @Override
    public Empty evolve(Empty state, DomainEvent event) {
      return state;
    }
  }

  static final class Flow implements SagaOrchestrator<FlowState> {
    @Override
    public SagaType sagaType() {
      return SagaType.of("flow-state");
    }

    @Override
    public Class<FlowState> stateType() {
      return FlowState.class;
    }

    @Override
    public FlowState initialState(SagaId sagaId) {
      return new FlowState(SagaStatus.STARTED, sagaId.value().substring("saga-".length()));
    }

    @Override
    public boolean isStartEvent(EventEnvelope event) {
      return event.event() instanceof OrderPlaced;
    }

    @Override
    public SagaId extractSagaId(EventEnvelope event) {
      return SagaId.of("saga-" + ((OrderPlaced) event.event()).id());
    }

    @Override
    public FlowState evolve(FlowState state, EventEnvelope event) {
      return switch (event.event()) {
        case OrderPlaced placed -> new FlowState(SagaStatus.RUNNING, placed.id());
        case OrderShipped _ -> new FlowState(SagaStatus.COMPLETED, state.id());
        default -> state;
      };
    }

    @Override
    public List<SagaCommand> handle(FlowState state, EventEnvelope event) {
      if (state.status() != SagaStatus.RUNNING || !(event.event() instanceof OrderPlaced)) {
        return List.of();
      }
      AggregateId id = AggregateId.of(state.id());
      return List.of(
          SagaCommand.of(new ReserveStock(state.id()), id),
          SagaCommand.of(new ShipOrder(state.id()), id),
          SagaCommand.of(new NotifyCustomer(state.id()), id));
    }

    @Override
    public List<SagaCommand> compensate(
        FlowState state, Throwable failure, SagaCommand failedCommand) {
      return List.of(SagaCommand.of(new RefundPayment(state.id()), AggregateId.of(state.id())));
    }
  }

  /** A process stopping at a point. */
  static final class Crash extends Error {
    Crash(String point) {
      super("crash " + point);
    }
  }

  @Container
  static final PostgreSQLContainer PG =
      new PostgreSQLContainer(PostgresTestImage.NAME).withDatabaseName("saga_naming_quarantine");

  private static HikariDataSource pool;

  private PostgresEventStore events;
  private SagaStore sagas;
  private SagaDeadLetterStore sagaDeadLetters;
  private PostgresCommandInbox inbox;
  private PostgresDeadLetterQueue deadLetters;
  private final Emit<PlaceOrder> place = new Emit<>(c -> new OrderPlaced(c.id()));
  private final Emit<ReserveStock> reserve = new Emit<>(c -> new StockReserved(c.id()));
  private final Emit<ShipOrder> ship = new Emit<>(c -> new OrderShipped(c.id()));
  private final Emit<NotifyCustomer> notify = new Emit<>(c -> new CustomerNotified(c.id()));
  private final Emit<RefundPayment> refund = new Emit<>(c -> new PaymentRefunded(c.id()));
  private final List<VirtualThreadCommandBus> buses = new ArrayList<>();
  private long checkpoint;

  @BeforeAll
  static void schema() {
    HikariConfig config = new HikariConfig();
    config.setJdbcUrl(PG.getJdbcUrl());
    config.setUsername(PG.getUsername());
    config.setPassword(PG.getPassword());
    config.setMaximumPoolSize(10);
    pool = new HikariDataSource(config);
    new PostgresEventStoreFactory(pool, FIXED).create().close();
  }

  @AfterAll
  static void closePool() {
    pool.close();
  }

  /** Empty tables and the stores of one test, the event store in {@code mode}. */
  private void open(AppendMode mode) throws SQLException {
    try (Connection connection = pool.getConnection();
        Statement statement = connection.createStatement()) {
      statement.execute(
          "TRUNCATE event_stream, command_inbox, saga_state, saga_dead_letters,"
              + " dead_letter_queue");
    }
    inbox = new PostgresCommandInbox(pool);
    events =
        new PostgresEventStoreFactory(pool, FIXED).appendMode(mode).commandInbox(inbox).create();
    sagas = new PostgresSagaStore(pool, new ObjectMapper().registerModule(new JavaTimeModule()));
    sagaDeadLetters = new PostgresSagaDeadLetterStore(pool);
    deadLetters = new PostgresDeadLetterQueue(pool);
  }

  @AfterEach
  void close() {
    buses.forEach(VirtualThreadCommandBus::close);
    if (events != null) {
      events.close();
    }
  }

  @ParameterizedTest
  @EnumSource(AppendMode.class)
  void aForwardCommandRefusedAfterACommittedOneQuarantinesTheSagaAndTheReplayCompletesIt(
      AppendMode mode) throws SQLException {
    open(mode);
    Process broken = process(BROKEN, sagas, sagaDeadLetters);
    broken.bus.execute(new PlaceOrder("a"));

    broken.deliver();

    assertQuarantined("a", UnregisteredEventClassException.class);
    assertThat(inboxRows()).as("the first command's inbox row is committed").isEqualTo(1);

    Process fixed = process(FIXED, sagas, sagaDeadLetters);
    assertThat(fixed.replayer.replayAll(SagaId.of("saga-a"))).containsOnly(ReplayOutcome.REPLAYED);
    fixed.deliver();

    assertCompletedOnce("a");
    assertThat(ship.decisions).as("refused once, then committed").hasValue(2);
    assertThat(inboxRows()).isEqualTo(3);
  }

  @ParameterizedTest
  @EnumSource(AppendMode.class)
  void aForwardCommandWhoseEventNameTheStoreDoesNotKnowIsQuarantined(AppendMode mode)
      throws SQLException {
    open(mode);
    Process mismatched = process(MISMATCHED, sagas, sagaDeadLetters);
    mismatched.bus.execute(new PlaceOrder("a"));

    mismatched.deliver();

    assertQuarantined("a", UnknownEventTypeException.class);
    assertThat(sagaDeadLetters.findBySaga(SagaId.of("saga-a")))
        .anySatisfy(e -> assertThat(e.errorMessage()).contains("'order.shipped'"));

    Process fixed = process(FIXED, sagas, sagaDeadLetters);
    assertThat(fixed.replayer.replayAll(SagaId.of("saga-a"))).containsOnly(ReplayOutcome.REPLAYED);
    fixed.deliver();
    assertCompletedOnce("a");
  }

  /** Where the first delivery stops. */
  enum PoisonWritePoint {
    BEFORE_POISON_ENTRY,
    AFTER_POISON_ENTRY,
    AFTER_FAULT_WRITE
  }

  @ParameterizedTest
  @EnumSource(PoisonWritePoint.class)
  void aDeliveryStoppedAroundThePoisonWriteConvergesWhenTheEventIsDeliveredAgain(
      PoisonWritePoint point) throws SQLException {
    open(AppendMode.SINGLE_FLIGHT);
    SagaStore crashingSagas =
        point == PoisonWritePoint.AFTER_FAULT_WRITE
            ? new ForwardingSagaStore(sagas) {
              @Override
              public boolean markFaulted(SagaId sagaId, SagaType sagaType, long expectedVersion) {
                super.markFaulted(sagaId, sagaType, expectedVersion);
                throw new Crash("after markFaulted");
              }
            }
            : sagas;
    SagaDeadLetterStore crashingEntries =
        point == PoisonWritePoint.AFTER_FAULT_WRITE
            ? sagaDeadLetters
            : new ForwardingSagaDeadLetterStore(sagaDeadLetters) {
              @Override
              public void publishShielded(SagaDeadLetterEntry entry) {
                if (point == PoisonWritePoint.AFTER_POISON_ENTRY) {
                  super.publishShielded(entry);
                }
                throw new Crash(point.name());
              }
            };
    Process crashing = process(BROKEN, crashingSagas, crashingEntries);
    crashing.bus.execute(new PlaceOrder("a"));

    assertThatThrownBy(crashing::deliver).isInstanceOf(Crash.class);

    process(BROKEN, sagas, sagaDeadLetters).deliver();
    assertQuarantined("a", UnregisteredEventClassException.class);

    Process fixed = process(FIXED, sagas, sagaDeadLetters);
    assertThat(fixed.replayer.replayAll(SagaId.of("saga-a"))).containsOnly(ReplayOutcome.REPLAYED);
    fixed.deliver();
    assertCompletedOnce("a");
  }

  private void assertQuarantined(String orderId, Class<? extends Throwable> refusal) {
    SagaId sagaId = SagaId.of("saga-" + orderId);
    var row = sagas.load(sagaId, SAGA_TYPE, FlowState.class).orElseThrow();
    assertThat(row.status()).isEqualTo(SagaStatus.FAULTED);
    assertThat(row.preFaultStatus()).isNull();
    List<SagaDeadLetterEntry> entries = sagaDeadLetters.findBySaga(sagaId);
    assertThat(entries)
        .filteredOn(e -> e.eventType().value().equals("OrderPlaced"))
        .singleElement()
        .satisfies(
            e -> {
              assertThat(e.errorType()).isEqualTo(refusal.getName());
              assertThat(e.firstReplayStartedAt())
                  .as("anchored at the trigger, to the column's microsecond")
                  .isCloseTo(placedAt(orderId), within(1, ChronoUnit.MICROS));
            });
    assertThat(entries)
        .filteredOn(e -> !e.eventType().value().equals("OrderPlaced"))
        .as("a later event of the saga delivered with it is held")
        .allMatch(e -> HOLD_ERROR_TYPES.contains(e.errorType()));
    assertThat(refund.decisions).as("nothing compensated").hasValue(0);
    assertThat(stored(PAYMENTS, orderId)).isEmpty();
    assertThat(stored(STOCK, orderId)).containsExactly("StockReserved");
    assertThat(stored(SHIPMENTS, orderId)).isEmpty();
    assertThat(reserve.decisions).hasValue(1);
    assertThat(deadLetters.read(10)).as("a saga's command is not dead-lettered").isEmpty();
  }

  private void assertCompletedOnce(String orderId) {
    SagaId sagaId = SagaId.of("saga-" + orderId);
    assertThat(sagas.load(sagaId, SAGA_TYPE, FlowState.class).orElseThrow().status())
        .isEqualTo(SagaStatus.COMPLETED);
    assertThat(sagaDeadLetters.findBySaga(sagaId)).isEmpty();
    assertThat(stored(STOCK, orderId)).containsExactly("StockReserved");
    assertThat(stored(SHIPMENTS, orderId)).containsExactly("OrderShipped");
    assertThat(stored(CUSTOMERS, orderId)).containsExactly("CustomerNotified");
    assertThat(stored(PAYMENTS, orderId)).isEmpty();
    assertThat(reserve.decisions).hasValue(1);
    assertThat(notify.decisions).hasValue(1);
    assertThat(refund.decisions).hasValue(0);
  }

  private java.time.Instant placedAt(String orderId) {
    return events
        .readStream(StreamId.of(ORDERS, AggregateId.of(orderId)), Version.initial(), 1)
        .getFirst()
        .metadata()
        .timestamp();
  }

  private List<String> stored(AggregateType type, String orderId) {
    return events
        .readStream(StreamId.of(type, AggregateId.of(orderId)), Version.initial(), 100)
        .stream()
        .map(e -> e.eventType().value())
        .toList();
  }

  private int inboxRows() throws SQLException {
    try (Connection connection = pool.getConnection();
        PreparedStatement count =
            connection.prepareStatement(
                "SELECT COUNT(*) FROM command_inbox WHERE idempotency_key LIKE 'saga:%'");
        ResultSet rows = count.executeQuery()) {
      rows.next();
      return rows.getInt(1);
    }
  }

  private Process process(
      EventTypeRegistry busNames, SagaStore sagaStore, SagaDeadLetterStore sagaDeadLetterStore) {
    VirtualThreadCommandBus bus =
        VirtualThreadCommandBus.builder()
            .eventTypeRegistry(busNames)
            .eventStore(events)
            .locker(new LocalStripedLocker(16))
            .retryPolicy(new RetryPolicy(1, Duration.ofMillis(1), 1.0))
            .objectMapper(new ObjectMapper())
            .deadLetterQueue(deadLetters)
            .commandInbox(inbox)
            .register(ORDERS, PlaceOrder.class, c -> AggregateId.of(c.id()), place)
            .register(STOCK, ReserveStock.class, c -> AggregateId.of(c.id()), reserve)
            .register(SHIPMENTS, ShipOrder.class, c -> AggregateId.of(c.id()), ship)
            .register(CUSTOMERS, NotifyCustomer.class, c -> AggregateId.of(c.id()), notify)
            .register(PAYMENTS, RefundPayment.class, c -> AggregateId.of(c.id()), refund)
            .build();
    buses.add(bus);
    SagaRunner<FlowState> runner =
        SagaRunner.<FlowState>builder()
            .orchestrator(new Flow())
            .sagaStore(sagaStore)
            .commandBus(bus)
            .sagaDeadLetterStore(sagaDeadLetterStore)
            .build();
    SagaDeadLetterReplayer replayer =
        SagaDeadLetterReplayer.builder()
            .sagaDeadLetterStore(sagaDeadLetterStore)
            .sagaStore(sagaStore)
            .eventStore(events)
            .sagaRunner(runner)
            .inboxRetentionMaxAge(Duration.ofDays(7))
            .build();
    return new Process(bus, runner, replayer);
  }

  /** One process over the database. */
  private final class Process {
    final VirtualThreadCommandBus bus;
    final SagaRunner<FlowState> runner;
    final SagaDeadLetterReplayer replayer;

    Process(
        VirtualThreadCommandBus bus,
        SagaRunner<FlowState> runner,
        SagaDeadLetterReplayer replayer) {
      this.bus = bus;
      this.runner = runner;
      this.replayer = replayer;
    }

    /** Delivers every event after the checkpoint as one page, then moves the checkpoint. */
    void deliver() {
      List<EventEnvelope> page = events.readGlobalStream(GlobalOffset.of(checkpoint), 1000);
      if (page.isEmpty()) {
        return;
      }
      runner.asEventListener().onEvents(page);
      checkpoint = page.getLast().globalOffset().value();
    }
  }
}
