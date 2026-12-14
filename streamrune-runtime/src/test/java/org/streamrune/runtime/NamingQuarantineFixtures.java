package org.streamrune.runtime;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import org.streamrune.core.AggregateState;
import org.streamrune.core.Command;
import org.streamrune.core.CommandBus;
import org.streamrune.core.Decider;
import org.streamrune.core.DomainEvent;
import org.streamrune.core.DomainException;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.EventStore;
import org.streamrune.core.EventTypeRegistry;
import org.streamrune.core.RetryPolicy;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.saga.LoadedSaga;
import org.streamrune.core.saga.SagaCommand;
import org.streamrune.core.saga.SagaDeadLetterStore;
import org.streamrune.core.saga.SagaDeadLetterStore.SagaDeadLetterEntry;
import org.streamrune.core.saga.SagaDecider;
import org.streamrune.core.saga.SagaId;
import org.streamrune.core.saga.SagaOrchestrator;
import org.streamrune.core.saga.SagaState;
import org.streamrune.core.saga.SagaStatus;
import org.streamrune.core.saga.SagaStore;
import org.streamrune.core.subscription.SubscriptionLeadership;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.EventType;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.SagaType;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.Version;
import org.streamrune.test.InMemoryCommandInbox;
import org.streamrune.test.InMemoryDeadLetterQueue;
import org.streamrune.test.InMemoryEventStore;
import org.streamrune.test.InMemorySagaDeadLetterStore;
import org.streamrune.test.InMemorySagaStore;
import org.streamrune.test.MutableClock;

/**
 * The saga of the naming-quarantine tests and the processes that run it over one set of in-memory
 * stores.
 *
 * <p>A {@link PlaceOrder} request stores {@link OrderPlaced}, which starts the saga {@code
 * saga-<id>}. Its step dispatches three forward commands: {@link ReserveStock} (index 0), {@link
 * ShipOrder} (index 1) and {@link NotifyCustomer} (index 2), each on an aggregate of its own named
 * by the order id. {@link ShipOrder} stores {@link OrderShipped}, or {@link ExpressShipped} for an
 * express order; the reply {@code OrderShipped} or {@code ExpressShipped} completes the saga. A
 * rejected step is compensated by {@link RefundPayment}.
 *
 * <p>{@link #BROKEN} forgets {@code ExpressShipped}: an express order's {@code ShipOrder} fails
 * with an {@link org.streamrune.core.UnregisteredEventClassException} after its {@code
 * ReserveStock} committed, while a standard order completes. {@link #FIXED} names every class.
 */
final class NamingQuarantineFixtures {

  static final AggregateType ORDERS = AggregateType.of("nq_order");
  static final AggregateType STOCK = AggregateType.of("nq_stock");
  static final AggregateType SHIPMENTS = AggregateType.of("nq_shipment");
  static final AggregateType CUSTOMERS = AggregateType.of("nq_customer");
  static final AggregateType PAYMENTS = AggregateType.of("nq_payment");

  static final SagaType SAGA_TYPE = SagaType.of("flow-state");

  record PlaceOrder(String id, boolean express) implements Command {}

  record OrderPlaced(String id, boolean express) implements DomainEvent {}

  record ReserveStock(String id) implements Command {}

  record StockReserved(String id) implements DomainEvent {}

  record ShipOrder(String id, boolean express) implements Command {}

  record OrderShipped(String id) implements DomainEvent {}

  record ExpressShipped(String id) implements DomainEvent {}

  /** A command that stores a {@link ShipmentOpened} on a shipment. */
  record OpenShipment(String id) implements Command {}

  /** An event stored on a shipment under a name a later registry does not resolve. */
  record ShipmentOpened(String id) implements DomainEvent {}

  record NotifyCustomer(String id) implements Command {}

  record CustomerNotified(String id) implements DomainEvent {}

  record RefundPayment(String id) implements Command {}

  record PaymentRefunded(String id) implements DomainEvent {}

  record Empty() implements AggregateState {}

  record FlowState(SagaStatus status, String id, boolean express) implements SagaState {}

  /** Every class but {@link ExpressShipped}. */
  static final EventTypeRegistry BROKEN = registry(false, false, true);

  /** Every class. */
  static final EventTypeRegistry FIXED = registry(true, false, true);

  /** Every class but {@link PaymentRefunded}, the event of the compensation command. */
  static final EventTypeRegistry REFUND_UNNAMED = registry(true, false, true, false);

  /**
   * A registry over the classes of this saga.
   *
   * @param express whether {@link ExpressShipped} is named by the default rule
   * @param expressUnderAnotherName whether it is named {@code express.shipped}
   * @param shipmentOpened whether {@link ShipmentOpened} is named
   */
  static EventTypeRegistry registry(
      boolean express, boolean expressUnderAnotherName, boolean shipmentOpened) {
    return registry(express, expressUnderAnotherName, shipmentOpened, true);
  }

  /** {@link #registry(boolean, boolean, boolean)}, naming {@link PaymentRefunded} or not. */
  static EventTypeRegistry registry(
      boolean express, boolean expressUnderAnotherName, boolean shipmentOpened, boolean refunded) {
    var builder =
        SimpleEventTypeRegistry.builder()
            .registerEvent(OrderPlaced.class)
            .registerEvent(StockReserved.class)
            .registerEvent(OrderShipped.class)
            .registerEvent(CustomerNotified.class)
            .registerState(Empty.class);
    if (refunded) {
      builder.registerEvent(PaymentRefunded.class);
    }
    if (express) {
      builder.registerEvent(ExpressShipped.class);
    }
    if (expressUnderAnotherName) {
      builder.registerEvent("express.shipped", ExpressShipped.class);
    }
    if (shipmentOpened) {
      builder.registerEvent(ShipmentOpened.class);
    }
    return builder.build();
  }

  /** A registry whose answers a test switches; the in-memory store reads through it. */
  static final class SwitchableRegistry implements EventTypeRegistry {
    volatile EventTypeRegistry current;

    SwitchableRegistry(EventTypeRegistry initial) {
      this.current = initial;
    }

    @Override
    public Class<?> resolveEventType(EventType eventType) {
      return current.resolveEventType(eventType);
    }

    @Override
    public Class<?> resolveStateType(String stateType) {
      return current.resolveStateType(stateType);
    }

    @Override
    public EventType eventTypeOf(Class<?> eventClass) {
      return current.eventTypeOf(eventClass);
    }

    @Override
    public String stateTypeOf(Class<?> stateClass) {
      return current.stateTypeOf(stateClass);
    }

    @Override
    public Collection<Class<?>> registeredTypes() {
      return current.registeredTypes();
    }
  }

  /**
   * A registry that throws {@link UnsupportedOperationException} for {@link ExpressShipped} and
   * names every other class as its delegate does. A class the delegate does not hold is refused
   * with {@link org.streamrune.core.UnregisteredEventClassException}, so a command bus's build-time
   * probe of {@code eventTypeOf} with a class of its own sees an implemented method.
   */
  static final class CannotNameExpress implements EventTypeRegistry {
    private final EventTypeRegistry delegate;

    CannotNameExpress(EventTypeRegistry delegate) {
      this.delegate = delegate;
    }

    @Override
    public Class<?> resolveEventType(EventType eventType) {
      return delegate.resolveEventType(eventType);
    }

    @Override
    public Class<?> resolveStateType(String stateType) {
      return delegate.resolveStateType(stateType);
    }

    @Override
    public EventType eventTypeOf(Class<?> eventClass) {
      if (eventClass == ExpressShipped.class) {
        throw new UnsupportedOperationException("generated metadata has no write side");
      }
      return delegate.eventTypeOf(eventClass);
    }

    @Override
    public Collection<Class<?>> registeredTypes() {
      return delegate.registeredTypes();
    }
  }

  /** A decider that stores one event per command and counts its decisions. */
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

  /** The deciders of one world, shared by its processes so their decisions are counted once. */
  static final class Deciders {
    /** When set, {@link ShipOrder} is rejected by its decider: the saga compensates. */
    volatile boolean rejectShipping;

    final Emit<PlaceOrder> place = new Emit<>(c -> new OrderPlaced(c.id(), c.express()));
    final Emit<ReserveStock> reserve = new Emit<>(c -> new StockReserved(c.id()));
    final Emit<ShipOrder> ship =
        new Emit<>(
            c -> {
              if (rejectShipping) {
                throw new DomainException("no carrier for " + c.id());
              }
              return c.express() ? new ExpressShipped(c.id()) : new OrderShipped(c.id());
            });
    final Emit<OpenShipment> open = new Emit<>(c -> new ShipmentOpened(c.id()));
    final Emit<NotifyCustomer> notify = new Emit<>(c -> new CustomerNotified(c.id()));
    final Emit<RefundPayment> refund = new Emit<>(c -> new PaymentRefunded(c.id()));
  }

  /** The saga, as an orchestrator for its runner and as a decider for its timeout runner. */
  static class Flow implements SagaOrchestrator<FlowState>, SagaDecider<FlowState> {
    @Override
    public SagaType sagaType() {
      return SagaType.of("flow-state");
    }

    /** When set, {@code handle} throws it for the start event: an orchestrator poison. */
    volatile RuntimeException handleFailure;

    @Override
    public Class<FlowState> stateType() {
      return FlowState.class;
    }

    @Override
    public FlowState initialState(SagaId sagaId) {
      return new FlowState(SagaStatus.STARTED, sagaId.value().substring("saga-".length()), false);
    }

    @Override
    public boolean isStartEvent(EventEnvelope event) {
      return event.event() instanceof OrderPlaced;
    }

    @Override
    public SagaId extractSagaId(EventEnvelope event) {
      return sagaId(((OrderPlaced) event.event()).id());
    }

    @Override
    public FlowState evolve(FlowState state, EventEnvelope event) {
      return switch (event.event()) {
        case OrderPlaced placed -> new FlowState(SagaStatus.RUNNING, placed.id(), placed.express());
        case OrderShipped _, ExpressShipped _ ->
            new FlowState(SagaStatus.COMPLETED, state.id(), state.express());
        default -> state;
      };
    }

    @Override
    public List<SagaCommand> handle(FlowState state, EventEnvelope event) {
      if (state.status() != SagaStatus.RUNNING || !(event.event() instanceof OrderPlaced)) {
        return List.of();
      }
      RuntimeException failure = handleFailure;
      if (failure != null) {
        throw failure;
      }
      AggregateId id = AggregateId.of(state.id());
      return List.of(
          SagaCommand.of(new ReserveStock(state.id()), id),
          SagaCommand.of(new ShipOrder(state.id(), state.express()), id),
          SagaCommand.of(new NotifyCustomer(state.id()), id));
    }

    @Override
    public List<SagaCommand> compensate(
        FlowState state, Throwable failure, SagaCommand failedCommand) {
      return List.of(SagaCommand.of(new RefundPayment(state.id()), AggregateId.of(state.id())));
    }

    @Override
    public Optional<Duration> timeout() {
      return Optional.of(Duration.ofMinutes(5));
    }
  }

  /**
   * The saga with a correlated step: the start event dispatches {@link ReserveStock}; its reply
   * {@link StockReserved} dispatches {@link NotifyCustomer} (index 0), {@link ShipOrder} (index 1)
   * and {@link OpenShipment} (index 2); the shipping reply completes the saga.
   */
  static final class CorrelatedFlow extends Flow {
    @Override
    public List<SagaCommand> handle(FlowState state, EventEnvelope event) {
      if (state.status() != SagaStatus.RUNNING) {
        return List.of();
      }
      AggregateId id = AggregateId.of(state.id());
      if (event.event() instanceof OrderPlaced) {
        return List.of(SagaCommand.of(new ReserveStock(state.id()), id));
      }
      if (event.event() instanceof StockReserved) {
        return List.of(
            SagaCommand.of(new NotifyCustomer(state.id()), id),
            SagaCommand.of(new ShipOrder(state.id(), state.express()), id),
            SagaCommand.of(new OpenShipment(state.id()), id));
      }
      return List.of();
    }
  }

  /** The stores every process of a test shares, and the clock they all read. */
  static final class World {
    final MutableClock clock = MutableClock.startingAt(Instant.parse("2026-01-05T10:00:00Z"));
    final InMemorySagaStore sagas = new InMemorySagaStore(clock);
    final InMemorySagaDeadLetterStore sagaDeadLetters = new InMemorySagaDeadLetterStore(sagas);
    final InMemoryDeadLetterQueue deadLetters = new InMemoryDeadLetterQueue();
    final InMemoryCommandInbox inbox = new InMemoryCommandInbox();
    final SwitchableRegistry storeNames;
    final EventStore events;
    final Deciders deciders = new Deciders();
    final Flow flow;

    /** The checkpoint of the saga's subscription: the last offset delivered to a runner. */
    long checkpoint;

    World() {
      this(FIXED);
    }

    World(EventTypeRegistry storeNames) {
      this(storeNames, new Flow());
    }

    World(EventTypeRegistry storeNames, Flow flow) {
      this.flow = flow;
      this.storeNames = new SwitchableRegistry(storeNames);
      this.events =
          new InMemoryEventStore(this.storeNames).withCommandInbox(inbox).withSagaStore(sagas);
    }

    /** A process whose bus names events with {@code busNames}. */
    Node node(EventTypeRegistry busNames) {
      return node(busNames, bus -> bus, sagas, sagaDeadLetters);
    }

    /**
     * A process whose bus names events with {@code busNames}, whose runner and replayer dispatch
     * through {@code decorate} of that bus and write through the given stores.
     */
    Node node(
        EventTypeRegistry busNames,
        Function<CommandBus, CommandBus> decorate,
        SagaStore sagaStore,
        SagaDeadLetterStore sagaDeadLetterStore) {
      return node(busNames, decorate, sagaStore, sagaDeadLetterStore, sagaStore);
    }

    /** As above, with the timeout runner reading and writing through {@code timeoutStore}. */
    Node node(
        EventTypeRegistry busNames,
        Function<CommandBus, CommandBus> decorate,
        SagaStore sagaStore,
        SagaDeadLetterStore sagaDeadLetterStore,
        SagaStore timeoutStore) {
      VirtualThreadCommandBus bus =
          VirtualThreadCommandBus.builder()
              .eventTypeRegistry(busNames)
              .eventStore(events)
              .locker(new LocalStripedLocker(16))
              .retryPolicy(new RetryPolicy(1, Duration.ofMillis(1), 1.0))
              .objectMapper(new ObjectMapper())
              .deadLetterQueue(deadLetters)
              .commandInbox(inbox)
              .clock(clock)
              .register(ORDERS, PlaceOrder.class, c -> AggregateId.of(c.id()), deciders.place)
              .register(STOCK, ReserveStock.class, c -> AggregateId.of(c.id()), deciders.reserve)
              .register(SHIPMENTS, ShipOrder.class, c -> AggregateId.of(c.id()), deciders.ship)
              .register(SHIPMENTS, OpenShipment.class, c -> AggregateId.of(c.id()), deciders.open)
              .register(
                  CUSTOMERS, NotifyCustomer.class, c -> AggregateId.of(c.id()), deciders.notify)
              .register(PAYMENTS, RefundPayment.class, c -> AggregateId.of(c.id()), deciders.refund)
              .build();
      CommandBus sagaBus = decorate.apply(bus);
      SagaRunner<FlowState> runner =
          SagaRunner.<FlowState>builder()
              .orchestrator(flow)
              .sagaStore(sagaStore)
              .commandBus(sagaBus)
              .sagaDeadLetterStore(sagaDeadLetterStore)
              .clock(clock)
              .build();
      SagaDeadLetterReplayer replayer =
          SagaDeadLetterReplayer.builder()
              .sagaDeadLetterStore(sagaDeadLetterStore)
              .sagaStore(sagaStore)
              .eventStore(events)
              .sagaRunner(runner)
              .inboxRetentionMaxAge(Duration.ofDays(7))
              .clock(clock)
              .build();
      SagaTimeoutRunner<FlowState> timeouts =
          SagaTimeoutRunner.<FlowState>builder()
              .decider(flow)
              .sagaStore(timeoutStore)
              .commandBus(sagaBus)
              .stepLock(new SagaStepLock())
              .clock(clock)
              .build();
      SagaCompensationRetrySweeper<FlowState> sweeper =
          SagaCompensationRetrySweeper.<FlowState>builder()
              .sagaRunner(runner)
              .sagaStore(sagaStore)
              .leadership(SubscriptionLeadership.NOOP)
              .retryInterval(Duration.ofSeconds(30))
              .giveUpAfter(Duration.ofHours(1))
              .clock(clock)
              .build();
      return new Node(this, bus, runner, replayer, timeouts, sweeper);
    }

    /** The saga's row. */
    LoadedSaga<FlowState> row(String orderId) {
      return sagas.load(sagaId(orderId), SAGA_TYPE, FlowState.class).orElseThrow();
    }

    /** The saga's dead-letter entries. */
    List<SagaDeadLetterEntry> entries(String orderId) {
      return sagaDeadLetters.findBySaga(sagaId(orderId));
    }

    /** The timestamp of the order's {@link OrderPlaced}, the trigger of its saga's step. */
    Instant placedAt(String orderId) {
      return events
          .readStream(StreamId.of(ORDERS, AggregateId.of(orderId)), Version.initial(), 1)
          .getFirst()
          .metadata()
          .timestamp();
    }

    /** The names of the events stored on {@code type}'s aggregate {@code orderId}. */
    List<String> stored(AggregateType type, String orderId) {
      return events
          .readStream(StreamId.of(type, AggregateId.of(orderId)), Version.initial(), 100)
          .stream()
          .map(e -> e.eventType().value())
          .toList();
    }
  }

  /** One process: a bus, the saga's runner over it, its replayer and its timeout runner. */
  record Node(
      World world,
      VirtualThreadCommandBus bus,
      SagaRunner<FlowState> runner,
      SagaDeadLetterReplayer replayer,
      SagaTimeoutRunner<FlowState> timeouts,
      SagaCompensationRetrySweeper<FlowState> sweeper) {

    /** Stores the order's {@link OrderPlaced} through a request. */
    void place(String orderId, boolean express) {
      bus.execute(new PlaceOrder(orderId, express));
    }

    /**
     * Delivers the events after the world's checkpoint to the runner as one page and moves the
     * checkpoint past them when the delivery returns, as a subscription does.
     */
    void deliver() {
      List<EventEnvelope> page = new ArrayList<>();
      GlobalOffset after = GlobalOffset.of(world.checkpoint);
      List<EventEnvelope> read;
      while (!(read = world.events.readGlobalStream(after, 100)).isEmpty()) {
        page.addAll(read);
        after = read.getLast().globalOffset();
      }
      if (page.isEmpty()) {
        return;
      }
      runner.asEventListener().onEvents(page);
      world.checkpoint = page.getLast().globalOffset().value();
    }
  }

  static SagaId sagaId(String orderId) {
    return SagaId.of("saga-" + orderId);
  }

  private NamingQuarantineFixtures() {}
}
