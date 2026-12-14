package org.streamrune.sqlite;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.streamrune.core.AggregateState;
import org.streamrune.core.Command;
import org.streamrune.core.CommandNames;
import org.streamrune.core.Decider;
import org.streamrune.core.DomainEvent;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.EventStore;
import org.streamrune.core.EventTypeRegistry;
import org.streamrune.core.OptimisticLockException;
import org.streamrune.core.RetryPolicy;
import org.streamrune.core.SimpleEventTypeRegistry;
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
import org.streamrune.core.types.IdempotencyKey;
import org.streamrune.core.types.SagaType;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.Version;
import org.streamrune.runtime.LocalStripedLocker;
import org.streamrune.runtime.SagaDeadLetterReplayer;
import org.streamrune.runtime.SagaRunner;
import org.streamrune.runtime.VirtualThreadCommandBus;
import org.streamrune.test.FaultInjectingSagaDeadLetterStore;

/**
 * A saga's forward command renamed between two releases, on SQLite: committed as {@code ShipOrder}
 * by release N, dispatched as {@code Dispatch} by a release that does not keep the stored name. The
 * key conflict quarantines the saga, also when the process stops between the dead-letter entry and
 * the fault and the event is delivered again; a replay without the name answers {@code
 * STILL_POISON}, and a replay after the pin completes the saga with each command decided once.
 */
class SqliteSagaCommandRenameTest {

  static final AggregateType ORDERS = AggregateType.of("p_order");
  static final AggregateType STOCK = AggregateType.of("p_stock");
  static final AggregateType SHIPMENTS = AggregateType.of("p_shipment");
  static final AggregateType CUSTOMERS = AggregateType.of("p_customer");
  static final AggregateType PAYMENTS = AggregateType.of("p_payment");
  static final SagaType SAGA_TYPE = SagaType.of("flow-state");

  public record PlaceOrder(String id) implements Command {}

  public record OrderPlaced(String id) implements DomainEvent {}

  public record ReserveStock(String id) implements Command {}

  public record StockReserved(String id) implements DomainEvent {}

  public record ShipOrder(String id) implements Command {}

  public record Dispatch(String id) implements Command {}

  public record OrderShipped(String id) implements DomainEvent {}

  public record NotifyCustomer(String id) implements Command {}

  public record CustomerNotified(String id) implements DomainEvent {}

  public record RefundPayment(String id) implements Command {}

  public record PaymentRefunded(String id) implements DomainEvent {}

  public record Empty() implements AggregateState {}

  public record FlowState(SagaStatus status, String id) implements SagaState {}

  static final EventTypeRegistry NAMES =
      SimpleEventTypeRegistry.builder()
          .registerEvent(OrderPlaced.class)
          .registerEvent(StockReserved.class)
          .registerEvent(OrderShipped.class)
          .registerEvent(CustomerNotified.class)
          .registerEvent(PaymentRefunded.class)
          .registerState(Empty.class)
          .build();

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
    final boolean renamed;

    Flow(boolean renamed) {
      this.renamed = renamed;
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
        case CustomerNotified _ -> new FlowState(SagaStatus.COMPLETED, state.id());
        default -> state;
      };
    }

    @Override
    public List<SagaCommand> handle(FlowState state, EventEnvelope event) {
      if (state.status() != SagaStatus.RUNNING || !(event.event() instanceof OrderPlaced)) {
        return List.of();
      }
      AggregateId id = AggregateId.of(state.id());
      Command ship = renamed ? new Dispatch(state.id()) : new ShipOrder(state.id());
      return List.of(
          SagaCommand.of(new ReserveStock(state.id()), id),
          SagaCommand.of(ship, id),
          SagaCommand.of(new NotifyCustomer(state.id()), id));
    }

    @Override
    public List<SagaCommand> compensate(FlowState state, Throwable failure, SagaCommand failed) {
      return List.of(SagaCommand.of(new RefundPayment(state.id()), AggregateId.of(state.id())));
    }
  }

  static final class Crash extends Error {
    Crash(String point) {
      super("crash " + point);
    }
  }

  static EventStore events;
  static SagaStore sagas;
  static SagaDeadLetterStore sagaDeadLetters;
  static SqliteCommandInbox inbox;
  static SqliteDeadLetterQueue deadLetters;
  static final Emit<PlaceOrder> place = new Emit<>(c -> new OrderPlaced(c.id()));
  static final Emit<ReserveStock> reserve = new Emit<>(c -> new StockReserved(c.id()));
  static final AtomicInteger shipped = new AtomicInteger();
  static final AtomicBoolean customersBusy = new AtomicBoolean(true);
  static final Emit<RefundPayment> refund = new Emit<>(c -> new PaymentRefunded(c.id()));
  static final AtomicInteger notified = new AtomicInteger();
  static long checkpoint;

  record Process(
      VirtualThreadCommandBus bus, SagaRunner<FlowState> runner, SagaDeadLetterReplayer replayer) {
    void deliver() {
      List<EventEnvelope> page = events.readGlobalStream(GlobalOffset.of(checkpoint), 1000);
      if (page.isEmpty()) {
        return;
      }
      runner.asEventListener().onEvents(page);
      checkpoint = page.getLast().globalOffset().value();
    }
  }

  static <C extends Command> Decider<C, Empty, DomainEvent> ship() {
    return new Decider<>() {
      @Override
      public Empty initialState() {
        return new Empty();
      }

      @Override
      public List<DomainEvent> decide(C command, Empty state) {
        shipped.incrementAndGet();
        return List.of(new OrderShipped("a"));
      }

      @Override
      public Empty evolve(Empty state, DomainEvent event) {
        return state;
      }
    };
  }

  static Process process(boolean renamed, CommandNames names, SagaDeadLetterStore entries) {
    var builder =
        VirtualThreadCommandBus.builder()
            .eventTypeRegistry(NAMES)
            .eventStore(events)
            .locker(new LocalStripedLocker(16))
            .retryPolicy(new RetryPolicy(1, Duration.ofMillis(1), 1.0))
            .objectMapper(new ObjectMapper())
            .deadLetterQueue(deadLetters)
            .commandInbox(inbox)
            .commandNames(names)
            .register(ORDERS, PlaceOrder.class, c -> AggregateId.of(c.id()), place)
            .register(STOCK, ReserveStock.class, c -> AggregateId.of(c.id()), reserve)
            .register(
                CUSTOMERS,
                NotifyCustomer.class,
                c -> AggregateId.of(c.id()),
                new Decider<NotifyCustomer, Empty, DomainEvent>() {
                  @Override
                  public Empty initialState() {
                    return new Empty();
                  }

                  @Override
                  public List<DomainEvent> decide(NotifyCustomer c, Empty s) {
                    if (customersBusy.get()) {
                      throw new OptimisticLockException("customer stream busy");
                    }
                    notified.incrementAndGet();
                    return List.of(new CustomerNotified(c.id()));
                  }

                  @Override
                  public Empty evolve(Empty s, DomainEvent e) {
                    return s;
                  }
                })
            .register(PAYMENTS, RefundPayment.class, c -> AggregateId.of(c.id()), refund);
    if (renamed) {
      builder.register(
          SHIPMENTS,
          Dispatch.class,
          c -> AggregateId.of(c.id()),
          SqliteSagaCommandRenameTest.<Dispatch>ship());
    } else {
      builder.register(
          SHIPMENTS,
          ShipOrder.class,
          c -> AggregateId.of(c.id()),
          SqliteSagaCommandRenameTest.<ShipOrder>ship());
    }
    VirtualThreadCommandBus bus = builder.build();
    SagaRunner<FlowState> runner =
        SagaRunner.<FlowState>builder()
            .orchestrator(new Flow(renamed))
            .sagaStore(sagas)
            .commandBus(bus)
            .sagaDeadLetterStore(entries)
            .build();
    SagaDeadLetterReplayer replayer =
        SagaDeadLetterReplayer.builder()
            .sagaDeadLetterStore(entries)
            .sagaStore(sagas)
            .eventStore(events)
            .sagaRunner(runner)
            .inboxRetentionMaxAge(Duration.ofDays(7))
            .build();
    return new Process(bus, runner, replayer);
  }

  static List<String> stored(AggregateType type) {
    return events
        .readStream(StreamId.of(type, AggregateId.of("a")), Version.initial(), 100)
        .stream()
        .map(e -> e.eventType().value())
        .toList();
  }

  @TempDir Path dir;

  @Test
  void aRenamedForwardCommandIsQuarantinedAndCompletedByAReplayAfterThePin() {
    SqliteDatabase database =
        SqliteDatabase.open(TestDatabases.dataSource(dir.resolve("rename.db")));
    try {
      inbox = new SqliteCommandInbox(database);
      events = new SqliteEventStoreFactory(database, NAMES).commandInbox(inbox).create();
      sagas =
          new SqliteSagaStore(database, new ObjectMapper().registerModule(new JavaTimeModule()));
      sagaDeadLetters = new SqliteSagaDeadLetterStore(database);
      deadLetters = new SqliteDeadLetterQueue(database);
      CommandNames none = CommandNames.builder().build();

      // Release N: ShipOrder commits, NotifyCustomer meets a retry-later failure.
      Process n = process(false, none, sagaDeadLetters);
      n.bus().execute(new PlaceOrder("a"));
      assertThatThrownBy(n::deliver).isInstanceOf(RuntimeException.class);
      long offset =
          events
              .readStream(StreamId.of(ORDERS, AggregateId.of("a")), Version.initial(), 1)
              .getFirst()
              .globalOffset()
              .value();
      assertThat(
              inbox
                  .find(new IdempotencyKey("saga:flow-state:saga-a:" + offset + ":1"))
                  .orElseThrow()
                  .commandType())
          .isEqualTo("ShipOrder");
      n.bus().close();
      customersBusy.set(false);

      // Release N+1 lost the name; its first delivery stops between the entry and the fault.
      var crashing =
          new FaultInjectingSagaDeadLetterStore(sagaDeadLetters) {
            @Override
            public void publishShielded(SagaDeadLetterEntry entry) {
              super.publishShielded(entry);
              throw new Crash("after the poison entry");
            }
          };
      Process lostCrashing = process(true, none, crashing);
      assertThatThrownBy(lostCrashing::deliver).isInstanceOf(Crash.class);
      assertThat(row().status()).isEqualTo(SagaStatus.RUNNING);
      lostCrashing.bus().close();

      Process lost = process(true, none, sagaDeadLetters);
      lost.deliver();
      assertThat(row().status()).isEqualTo(SagaStatus.FAULTED);
      assertThat(sagaDeadLetters.findBySaga(SagaId.of("saga-a")))
          .anySatisfy(
              e ->
                  assertThat(e.errorType())
                      .isEqualTo("org.streamrune.core.IdempotencyKeyConflictException"));
      assertThat(lost.replayer().replayAll(SagaId.of("saga-a")))
          .containsExactly(SagaDeadLetterReplayer.ReplayOutcome.STILL_POISON);
      assertThat(stored(PAYMENTS)).as("nothing is compensated").isEmpty();
      lost.bus().close();

      Process pinned =
          process(
              true,
              CommandNames.builder().name("ShipOrder", Dispatch.class).build(),
              sagaDeadLetters);
      assertThat(pinned.replayer().replayAll(SagaId.of("saga-a")))
          .containsOnly(SagaDeadLetterReplayer.ReplayOutcome.REPLAYED);
      pinned.deliver();
      assertThat(row().status()).isEqualTo(SagaStatus.COMPLETED);
      assertThat(sagaDeadLetters.findBySaga(SagaId.of("saga-a"))).isEmpty();
      assertThat(stored(SHIPMENTS)).containsExactly("OrderShipped");
      assertThat(stored(PAYMENTS)).isEmpty();
      assertThat(shipped).as("the renamed command is decided once").hasValue(1);
      assertThat(reserve.decisions).hasValue(1);
      assertThat(notified).hasValue(1);
      assertThat(deadLetters.read(10)).isEmpty();
      pinned.bus().close();
    } finally {
      database.close();
    }
  }

  private static org.streamrune.core.saga.LoadedSaga<FlowState> row() {
    return sagas.load(SagaId.of("saga-a"), SAGA_TYPE, FlowState.class).orElseThrow();
  }
}
