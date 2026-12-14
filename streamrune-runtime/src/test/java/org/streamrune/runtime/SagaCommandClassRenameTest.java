package org.streamrune.runtime;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.streamrune.core.AggregateState;
import org.streamrune.core.Command;
import org.streamrune.core.CommandNames;
import org.streamrune.core.DeciderFactory;
import org.streamrune.core.DomainEvent;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.EventMetadata;
import org.streamrune.core.EventTypeRegistry;
import org.streamrune.core.IdempotencyKeyConflictException;
import org.streamrune.core.OptimisticLockException;
import org.streamrune.core.RetryPolicy;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.saga.SagaCommand;
import org.streamrune.core.saga.SagaId;
import org.streamrune.core.saga.SagaOrchestrator;
import org.streamrune.core.saga.SagaState;
import org.streamrune.core.saga.SagaStatus;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.CommandId;
import org.streamrune.core.types.CorrelationId;
import org.streamrune.core.types.EventId;
import org.streamrune.core.types.EventType;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.SagaType;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.Version;
import org.streamrune.test.InMemoryCommandInbox;
import org.streamrune.test.InMemoryEventStore;
import org.streamrune.test.InMemorySagaDeadLetterStore;
import org.streamrune.test.InMemorySagaStore;

/**
 * A saga's forward command that committed under one class and is dispatched again, after a
 * retry-later redelivery, by a release that renamed the class. With the stored name kept (a pin)
 * the redelivery is answered from the command inbox and the saga completes; without it the key
 * conflict is stamped {@code UNKNOWN} and the saga is quarantined, not compensated, and a replay
 * after the pin completes it with the renamed command decided once. A key recorded for another
 * registered command (a changed {@code handle}) still compensates.
 */
class SagaCommandClassRenameTest {

  static final AggregateType ORDER = AggregateType.of("order");
  static final AggregateType PAYMENT = AggregateType.of("payment");

  public record Start(String id) implements DomainEvent {}

  /** Release N: the name the forward command has when it commits. */
  public record ShipOrder(String orderId) implements Command {}

  /** Release N+1: the same command after a rename. */
  public record ShipOrderV2(String orderId) implements Shipping {}

  /** A non-sealed root of shipping commands: its implementations are named one by one. */
  public interface Shipping extends Command {}

  public record Charge(String orderId) implements Command {}

  public record Unship(String orderId) implements Command {}

  public record OrderShipped(String orderId) implements DomainEvent {}

  public record Charged(String orderId) implements DomainEvent {}

  public record OrderUnshipped(String orderId) implements DomainEvent {}

  public record OrderState(int n) implements AggregateState {}

  public record PaymentState(int n) implements AggregateState {}

  public record FlowState(SagaStatus status, String id) implements SagaState {}

  /** The flow; {@code renamed} switches the class the first forward command is dispatched as. */
  static final class Flow implements SagaOrchestrator<FlowState> {
    @Override
    public SagaType sagaType() {
      return SagaType.of("flow-state");
    }

    private final boolean renamed;

    Flow(boolean renamed) {
      this.renamed = renamed;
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
    public boolean isStartEvent(EventEnvelope event) {
      return event.event() instanceof Start;
    }

    @Override
    public SagaId extractSagaId(EventEnvelope event) {
      return SagaId.of("saga-" + ((Start) event.event()).id());
    }

    @Override
    public FlowState evolve(FlowState state, EventEnvelope event) {
      if (event.event() instanceof Start s) {
        return new FlowState(SagaStatus.RUNNING, "saga-" + s.id());
      }
      if (event.event() instanceof Charged) {
        return new FlowState(SagaStatus.COMPLETED, state.id());
      }
      return state;
    }

    @Override
    public List<SagaCommand> handle(FlowState state, EventEnvelope event) {
      if (state.status() == SagaStatus.RUNNING && event.event() instanceof Start) {
        AggregateId id = AggregateId.of(state.id());
        Command ship = renamed ? new ShipOrderV2(state.id()) : new ShipOrder(state.id());
        return List.of(SagaCommand.of(ship, id), SagaCommand.of(new Charge(state.id()), id));
      }
      return List.of();
    }

    @Override
    public List<SagaCommand> compensate(
        FlowState state, Throwable failure, SagaCommand failedCommand) {
      return List.of(SagaCommand.of(new Unship(state.id()), AggregateId.of(state.id())));
    }
  }

  static EventEnvelope start(String id, long offset) {
    return new EventEnvelope(
        GlobalOffset.of(offset),
        StreamId.of(ORDER, AggregateId.of("start-stream")),
        Version.initial(),
        new EventType("Start"),
        new Start(id),
        new EventMetadata(
            EventId.of("evt-" + UUID.randomUUID()),
            CommandId.of("cmd-1"),
            null,
            CorrelationId.of("corr-rename"),
            null,
            null,
            Instant.now()));
  }

  static final EventTypeRegistry NAMES =
      SimpleEventTypeRegistry.builder()
          .registerEvent(Start.class)
          .registerEvent(OrderShipped.class)
          .registerEvent(Charged.class)
          .registerEvent(OrderUnshipped.class)
          .registerState(OrderState.class)
          .registerState(PaymentState.class)
          .build();

  static final SagaId SAGA = SagaId.of("saga-r");
  static final StreamId ORDER_STREAM = StreamId.of(ORDER, AggregateId.of("saga-r"));
  static final StreamId PAYMENT_STREAM = StreamId.of(PAYMENT, AggregateId.of("saga-r"));

  private InMemorySagaStore sagas;
  private InMemorySagaDeadLetterStore sagaDeadLetters;
  private InMemoryCommandInbox inbox;
  private InMemoryEventStore events;
  private final AtomicInteger shipped = new AtomicInteger();
  private final AtomicInteger unshipped = new AtomicInteger();
  private final AtomicBoolean paymentBusy = new AtomicBoolean(true);
  private EventEnvelope startEvent;

  @BeforeEach
  void stores() {
    sagas = new InMemorySagaStore();
    sagaDeadLetters = new InMemorySagaDeadLetterStore(sagas);
    inbox = new InMemoryCommandInbox();
    events = new InMemoryEventStore(NAMES).withCommandInbox(inbox).withSagaStore(sagas);
    // The trigger is a stored event: a replay reads it back at its offset.
    var unstored = start("r", 1L);
    events.append(
        unstored.streamId(),
        List.of(
            new EventEnvelope(
                unstored.globalOffset(),
                unstored.streamId(),
                new Version(1),
                unstored.eventType(),
                unstored.event(),
                unstored.metadata())),
        Version.initial());
    startEvent = events.readStream(unstored.streamId(), Version.initial(), 1).getFirst();
  }

  private <C extends Command> void ship(VirtualThreadCommandBus.Builder builder, Class<C> type) {
    builder.register(
        ORDER,
        type,
        c -> AggregateId.of(c instanceof ShipOrder s ? s.orderId() : ((ShipOrderV2) c).orderId()),
        DeciderFactory.<C, OrderState, DomainEvent>of(
            () -> new OrderState(0),
            (c, s) -> {
              shipped.incrementAndGet();
              return List.of(new OrderShipped(ORDER_STREAM.aggregateId().value()));
            },
            (s, e) -> new OrderState(s.n() + 1)));
  }

  /** A release: its bus routes {@code shipClasses}, Unship and Charge. */
  @SafeVarargs
  private VirtualThreadCommandBus release(
      CommandNames names, Class<? extends Command>... shipClasses) {
    var builder =
        VirtualThreadCommandBus.builder()
            .eventTypeRegistry(NAMES)
            .eventStore(events)
            .locker(new LocalStripedLocker(16))
            .retryPolicy(new RetryPolicy(1, Duration.ofMillis(1), 1.0))
            .objectMapper(new ObjectMapper())
            .commandInbox(inbox)
            .commandNames(names)
            .register(
                ORDER,
                Unship.class,
                c -> AggregateId.of(c.orderId()),
                DeciderFactory.<Unship, OrderState, DomainEvent>of(
                    () -> new OrderState(0),
                    (c, s) -> {
                      unshipped.incrementAndGet();
                      return List.of(new OrderUnshipped(c.orderId()));
                    },
                    (s, e) -> new OrderState(s.n() + 1)))
            .register(
                PAYMENT,
                Charge.class,
                c -> AggregateId.of(c.orderId()),
                DeciderFactory.<Charge, PaymentState, DomainEvent>of(
                    () -> new PaymentState(0),
                    (c, s) -> {
                      if (paymentBusy.get()) {
                        throw new OptimisticLockException("payment stream busy");
                      }
                      return List.of(new Charged(c.orderId()));
                    },
                    (s, e) -> new PaymentState(s.n() + 1)));
    for (Class<? extends Command> type : shipClasses) {
      ship(builder, type);
    }
    return builder.build();
  }

  private SagaRunner<FlowState> runner(VirtualThreadCommandBus bus, boolean renamed) {
    return SagaRunner.<FlowState>builder()
        .orchestrator(new Flow(renamed))
        .sagaStore(sagas)
        .commandBus(bus)
        .sagaDeadLetterStore(sagaDeadLetters)
        .build();
  }

  /** Release N: ShipOrder commits, Charge meets a retry-later failure and the event stays. */
  private void releaseNShipsAndIsRedelivered() {
    try (var releaseN = release(CommandNames.builder().build(), ShipOrder.class)) {
      SagaRunner<FlowState> runnerN = runner(releaseN, false);
      assertThrows(
          RuntimeException.class, () -> runnerN.asEventListener().onEvents(List.of(startEvent)));
    }
    assertThat(shipped.get()).isEqualTo(1);
    assertThat(inbox.find(forwardKeyOfShip()).orElseThrow().commandType()).isEqualTo("ShipOrder");
    paymentBusy.set(false);
  }

  private org.streamrune.core.types.IdempotencyKey forwardKeyOfShip() {
    return new org.streamrune.core.types.IdempotencyKey(
        "saga:flow-state:saga-r:" + startEvent.globalOffset().value() + ":0");
  }

  private SagaStatus status() {
    return sagas.load(SAGA, SagaType.of("flow-state"), FlowState.class).orElseThrow().status();
  }

  private List<String> orderEvents() {
    return events.readStream(ORDER_STREAM, Version.initial(), 9).stream()
        .map(e -> e.eventType().value())
        .toList();
  }

  /** Delivers the payment stream's events to the saga, as its subscription would. */
  private void deliverPaymentEvents(SagaRunner<FlowState> runner) {
    runner.asEventListener().onEvents(events.readStream(PAYMENT_STREAM, Version.initial(), 9));
  }

  @Test
  void withThePinnedNameTheRedeliveryIsAnsweredFromTheInboxAndTheSagaCompletes() {
    releaseNShipsAndIsRedelivered();

    try (var releaseN1 =
        release(
            CommandNames.builder().name("ShipOrder", ShipOrderV2.class).build(),
            ShipOrderV2.class)) {
      var runnerN1 = runner(releaseN1, true);
      runnerN1.asEventListener().onEvents(List.of(startEvent));
      deliverPaymentEvents(runnerN1);
    }

    assertThat(status()).isEqualTo(SagaStatus.COMPLETED);
    assertThat(orderEvents()).containsExactly("OrderShipped");
    assertThat(shipped.get()).as("the renamed command is decided once").isEqualTo(1);
    assertThat(unshipped.get()).isZero();
    assertThat(sagaDeadLetters.findAll(10)).isEmpty();
  }

  @Test
  void withoutThePinTheSagaIsQuarantinedAndAReplayAfterThePinCompletesIt() {
    releaseNShipsAndIsRedelivered();

    try (var unpinned = release(CommandNames.builder().build(), ShipOrderV2.class)) {
      runner(unpinned, true).asEventListener().onEvents(List.of(startEvent));
    }

    assertThat(status()).isEqualTo(SagaStatus.FAULTED);
    assertThat(sagaDeadLetters.findAll(10))
        .singleElement()
        .satisfies(
            entry ->
                assertThat(entry.errorType())
                    .isEqualTo(IdempotencyKeyConflictException.class.getName()));
    assertThat(orderEvents()).as("nothing is compensated").containsExactly("OrderShipped");
    assertThat(unshipped.get()).isZero();

    try (var pinned =
        release(
            CommandNames.builder().name("ShipOrder", ShipOrderV2.class).build(),
            ShipOrderV2.class)) {
      var runner = runner(pinned, true);
      var replayer =
          SagaDeadLetterReplayer.builder()
              .sagaDeadLetterStore(sagaDeadLetters)
              .sagaStore(sagas)
              .eventStore(events)
              .sagaRunner(runner)
              .build();
      assertThat(replayer.replayAll(SAGA))
          .containsExactly(SagaDeadLetterReplayer.ReplayOutcome.REPLAYED);
      deliverPaymentEvents(runner);
    }

    assertThat(status()).isEqualTo(SagaStatus.COMPLETED);
    assertThat(orderEvents()).containsExactly("OrderShipped");
    assertThat(shipped.get()).as("the renamed command is decided once").isEqualTo(1);
    assertThat(unshipped.get()).isZero();
    assertThat(events.readStream(PAYMENT_STREAM, Version.initial(), 9)).hasSize(1);
  }

  /** Replays the saga's dead letters on {@code release} and delivers the payment events. */
  private void replayOn(VirtualThreadCommandBus release, boolean renamed) {
    var runner = runner(release, renamed);
    var replayer =
        SagaDeadLetterReplayer.builder()
            .sagaDeadLetterStore(sagaDeadLetters)
            .sagaStore(sagas)
            .eventStore(events)
            .sagaRunner(runner)
            .build();
    assertThat(replayer.replayAll(SAGA))
        .containsExactly(SagaDeadLetterReplayer.ReplayOutcome.REPLAYED);
    deliverPaymentEvents(runner);
  }

  private void assertQuarantinedBy(Class<?> failure) {
    assertThat(status()).isEqualTo(SagaStatus.FAULTED);
    assertThat(sagaDeadLetters.findAll(10))
        .singleElement()
        .satisfies(entry -> assertThat(entry.errorType()).isEqualTo(failure.getName()));
    assertThat(orderEvents()).as("nothing is compensated").containsExactly("OrderShipped");
    assertThat(unshipped.get()).isZero();
  }

  @Test
  void aForwardCommandWithoutADeciderIsQuarantinedAndAReplayAfterTheFixCompletesTheSaga() {
    releaseNShipsAndIsRedelivered();

    try (var withoutShipping = release(CommandNames.builder().build())) {
      runner(withoutShipping, false).asEventListener().onEvents(List.of(startEvent));
    }
    assertQuarantinedBy(org.streamrune.core.NoDeciderException.class);

    try (var fixed = release(CommandNames.builder().build(), ShipOrder.class)) {
      replayOn(fixed, false);
    }
    assertThat(status()).isEqualTo(SagaStatus.COMPLETED);
    assertThat(shipped.get()).as("ShipOrder decided once").isEqualTo(1);
  }

  @Test
  void aForwardCommandWithoutANameIsQuarantinedAndAReplayAfterThePinCompletesTheSaga() {
    releaseNShipsAndIsRedelivered();

    // Release N+1 routes shipping through a non-sealed root and names none of its classes.
    try (var unnamed = release(CommandNames.builder().build(), Shipping.class)) {
      runner(unnamed, true).asEventListener().onEvents(List.of(startEvent));
    }
    assertQuarantinedBy(org.streamrune.core.UnregisteredCommandClassException.class);

    try (var pinned =
        release(
            CommandNames.builder().name("ShipOrder", ShipOrderV2.class).build(), Shipping.class)) {
      replayOn(pinned, true);
    }
    assertThat(status()).isEqualTo(SagaStatus.COMPLETED);
    assertThat(orderEvents()).containsExactly("OrderShipped");
    assertThat(shipped.get()).as("the renamed command is decided once").isEqualTo(1);
  }

  @Test
  void aKeyRecordedForAnotherRegisteredCommandStillCompensates() {
    // Release N+1 still routes ShipOrder and gives the first command of the step to another class:
    // the recorded name is known, so this is a changed handle, not a lost name.
    releaseNShipsAndIsRedelivered();

    try (var changed =
        release(CommandNames.builder().build(), ShipOrder.class, ShipOrderV2.class)) {
      runner(changed, true).asEventListener().onEvents(List.of(startEvent));
    }

    assertThat(status()).isEqualTo(SagaStatus.COMPENSATED);
    assertThat(orderEvents()).containsExactly("OrderShipped", "OrderUnshipped");
    assertThat(sagaDeadLetters.findAll(10)).isEmpty();
  }
}
