package org.streamrune.runtime;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.streamrune.core.AggregateState;
import org.streamrune.core.Command;
import org.streamrune.core.Decider;
import org.streamrune.core.DomainEvent;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.EventMetadata;
import org.streamrune.core.EventTypeRegistry;
import org.streamrune.core.RetryPolicy;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.saga.SagaCommand;
import org.streamrune.core.saga.SagaDecider;
import org.streamrune.core.saga.SagaId;
import org.streamrune.core.saga.SagaState;
import org.streamrune.core.saga.SagaStatus;
import org.streamrune.core.saga.SagaStore;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.CommandId;
import org.streamrune.core.types.CorrelationId;
import org.streamrune.core.types.EventId;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.SagaType;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.Version;
import org.streamrune.runtime.SagaForwardFenceDispatchTest.MarkerCapturingBus;
import org.streamrune.test.FaultInjectingCommandBus;
import org.streamrune.test.InMemoryCommandInbox;
import org.streamrune.test.InMemoryEventStore;
import org.streamrune.test.InMemorySagaDeadLetterStore;
import org.streamrune.test.InMemorySagaStore;
import org.streamrune.test.TestEventTypes;

/**
 * A runner fences its forward commands unless its builder switches the fence off; {@link
 * SagaRunner.Builder#build()} refuses a bus that cannot fence against the runner's saga rows; and
 * an integration's default reaches only the runners whose builder named nothing.
 */
class SagaForwardFenceBuilderTest {

  private static final EventTypeRegistry TYPES =
      SimpleEventTypeRegistry.builder()
          .registerEvent(Opened.class)
          .registerEvent(Reserved.class)
          .registerState("Untouched", Untouched.class)
          .build();

  record Opened(String orderId) implements DomainEvent {}

  record Reserve(String orderId) implements Command {}

  record Reserved(String orderId) implements DomainEvent {}

  record Untouched() implements AggregateState {}

  record State(SagaStatus status, String orderId) implements SagaState {}

  private static final String TYPE = "state";

  /** Reserve on the start event; nothing else. */
  static final class OrderSaga implements SagaDecider<State> {
    @Override
    public SagaType sagaType() {
      return SagaType.of("state");
    }

    @Override
    public Class<State> stateType() {
      return State.class;
    }

    @Override
    public State initialState(SagaId sagaId) {
      return new State(SagaStatus.STARTED, sagaId.value());
    }

    @Override
    public State evolve(State state, EventEnvelope event) {
      return new State(SagaStatus.RUNNING, state.orderId());
    }

    @Override
    public List<SagaCommand> handle(State state, EventEnvelope event) {
      return event.event() instanceof Opened opened
          ? List.of(SagaCommand.of(new Reserve(opened.orderId()), AggregateId.of(opened.orderId())))
          : List.of();
    }

    @Override
    public List<SagaCommand> compensate(State state, Throwable failure, SagaCommand failedCommand) {
      return List.of();
    }
  }

  static final class ReserveDecider implements Decider<Reserve, Untouched, DomainEvent> {
    @Override
    public Untouched initialState() {
      return new Untouched();
    }

    @Override
    public List<DomainEvent> decide(Reserve command, Untouched state) {
      return List.of(new Reserved(command.orderId()));
    }

    @Override
    public Untouched evolve(Untouched state, DomainEvent event) {
      return state;
    }
  }

  private final InMemorySagaStore rows = new InMemorySagaStore();
  private final List<VirtualThreadCommandBus> buses = new ArrayList<>();

  @AfterEach
  void closeBuses() {
    buses.forEach(VirtualThreadCommandBus::close);
  }

  /** A bus over an in-memory event store wired, or not, with the saga rows it fences against. */
  private VirtualThreadCommandBus busFencingAgainst(InMemorySagaStore fencedRows) {
    var inbox = new InMemoryCommandInbox();
    var eventStore = new InMemoryEventStore(TYPES).withCommandInbox(inbox);
    if (fencedRows != null) {
      eventStore.withSagaStore(fencedRows);
    }
    var bus =
        VirtualThreadCommandBus.builder()
            .eventTypeRegistry(TestEventTypes.simpleNames())
            .eventStore(eventStore)
            .locker(new LocalStripedLocker(16))
            .retryPolicy(new RetryPolicy(1, Duration.ofMillis(1), 1.0))
            .objectMapper(new ObjectMapper())
            .commandInbox(inbox)
            .register(
                AggregateType.of("reservation"),
                Reserve.class,
                c -> AggregateId.of(c.orderId()),
                new ReserveDecider())
            .build();
    buses.add(bus);
    return bus;
  }

  private static SagaRunner.Builder<State> runner(
      SagaStore store, org.streamrune.core.CommandBus bus) {
    return SagaRunner.<State>builder()
        .decider(new OrderSaga())
        .startWhen(e -> e.event() instanceof Opened)
        .extractSagaId(e -> SagaId.of("order-saga-" + ((Opened) e.event()).orderId()))
        .sagaStore(store)
        .commandBus(bus)
        .sagaDeadLetterStore(new InMemorySagaDeadLetterStore(new InMemorySagaStore()));
  }

  @Test
  void aRunnerFencesByDefault() {
    SagaRunner<State> runner = runner(rows, busFencingAgainst(rows)).build();

    assertThat(SagaForwardFenceDefault.effectiveOf(runner)).isTrue();
  }

  @Test
  void forwardFenceFalseSwitchesItOff() {
    SagaRunner<State> runner = runner(rows, busFencingAgainst(rows)).forwardFence(false).build();

    assertThat(SagaForwardFenceDefault.effectiveOf(runner)).isFalse();
  }

  @Test
  void aBusThatCannotFenceIsRefused_namingTheBusAndTheOptOut() {
    var builder = runner(rows, busFencingAgainst(null));

    assertThatThrownBy(builder::build)
        .isInstanceOf(IllegalStateException.class)
        .hasMessage(
            "The SagaRunner for '"
                + TYPE
                + "' fences its forward commands at their commit, and its command bus cannot:"
                + " org.streamrune.runtime.VirtualThreadCommandBus reports no saga rows to fence"
                + " against (CommandBus.sagaFenceStorageIdentity() is null). Without the fence a"
                + " forward command of a saga can be stored after a compensation that another"
                + " process claimed, and nothing undoes it. Build the bus over an event store that"
                + " fences (PostgresEventStore; in tests InMemoryEventStore.withSagaStore("
                + "theSagaStore)), or switch the fence off for this runner with"
                + " SagaRunner.Builder.forwardFence(false). A decorator in front of a bus that"
                + " fences forwards sagaFenceStorageIdentity() to it; one that extends"
                + " org.streamrune.core.ForwardingCommandBus does.");
  }

  /** Forwards both execute methods and leaves the two wiring probes to their defaults. */
  static final class ProbeHidingDecorator implements org.streamrune.core.CommandBus {
    private final org.streamrune.core.CommandBus delegate;

    ProbeHidingDecorator(org.streamrune.core.CommandBus delegate) {
      this.delegate = delegate;
    }

    @Override
    public <C extends Command> CommandResult execute(C command) {
      return delegate.execute(command);
    }

    @Override
    public <C extends Command> CommandResult execute(
        C command, org.streamrune.core.types.IdempotencyKey key) {
      return delegate.execute(command, key);
    }
  }

  @Test
  void aDecoratorThatHidesTheInboxProbe_isRefusedNamingItAndTheDecoratorDuty() {
    var builder = runner(rows, new ProbeHidingDecorator(busFencingAgainst(rows)));

    assertThatThrownBy(builder::build)
        .isInstanceOf(IllegalStateException.class)
        .hasMessage(
            "saga command dispatch requires idempotent execution, and "
                + ProbeHidingDecorator.class.getName()
                + " reports none (CommandBus.supportsIdempotentExecution() is false). Configure a"
                + " CommandInbox on the CommandBus (VirtualThreadCommandBus.builder()"
                + ".commandInbox(...)). A decorator in front of such a bus forwards"
                + " supportsIdempotentExecution() and sagaFenceStorageIdentity() to it; one that"
                + " extends org.streamrune.core.ForwardingCommandBus does.");
  }

  @Test
  void aTimeoutRunnerRefusesTheSameDecorator_withTheSameMessage() {
    var decorator = new ProbeHidingDecorator(busFencingAgainst(rows));
    var builder =
        SagaTimeoutRunner.<State>builder()
            .decider(new OrderSaga())
            .sagaStore(rows)
            .commandBus(decorator)
            .stepLock(new SagaStepLock());

    assertThatThrownBy(builder::build)
        .isInstanceOf(IllegalStateException.class)
        .hasMessageStartingWith(
            "saga command dispatch requires idempotent execution, and "
                + ProbeHidingDecorator.class.getName())
        .hasMessageContaining("org.streamrune.core.ForwardingCommandBus");
  }

  @Test
  void aForwardingCommandBus_isAcceptedWhereverItsDelegateIs() {
    SagaRunner<State> runner =
        runner(rows, new FaultInjectingCommandBus(busFencingAgainst(rows))).build();

    assertThat(SagaForwardFenceDefault.effectiveOf(runner)).isTrue();
  }

  @Test
  void aDecoratorExtendingTheCoreForwardingBase_isAcceptedWhereverItsDelegateIs() {
    // A production decorator's base class, with nothing overridden: the probes reach the delegate.
    var decorator = new org.streamrune.core.ForwardingCommandBus(busFencingAgainst(rows)) {};

    SagaRunner<State> runner = runner(rows, decorator).build();

    assertThat(SagaForwardFenceDefault.effectiveOf(runner)).isTrue();
  }

  @Test
  void aBusWithoutAnInboxIsRefusedForTheInboxFirst() {
    var neither =
        new org.streamrune.core.CommandBus() {
          @Override
          public <C extends Command> CommandResult execute(C command) {
            throw new UnsupportedOperationException();
          }

          @Override
          public <C extends Command> CommandResult execute(
              C command, org.streamrune.core.types.IdempotencyKey key) {
            throw new UnsupportedOperationException();
          }

          @Override
          public boolean supportsIdempotentExecution() {
            return false;
          }
        };
    var builder = runner(rows, neither);

    assertThatThrownBy(builder::build)
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("requires idempotent execution")
        .hasMessageNotContaining("fences");
  }

  @Test
  void aBusFencingOtherRowsIsRefused() {
    var builder = runner(rows, busFencingAgainst(new InMemorySagaStore())).forwardFence(true);

    assertThatThrownBy(builder::build)
        .isInstanceOf(IllegalStateException.class)
        .hasMessage(
            "The SagaRunner for '"
                + TYPE
                + "' fences its forward commands at their commit, and its command bus fences"
                + " against other saga rows than its SagaStore keeps"
                + " (CommandBus.sagaFenceStorageIdentity() does not equal"
                + " SagaStore.storageIdentity()). The saga row is read in the transaction of the"
                + " forward command's append: keep the saga rows in the database of the event"
                + " stream and build the PostgresSagaStore and the PostgresEventStore over the same"
                + " DataSource object (in tests InMemoryEventStore.withSagaStore(theSagaStore)), or"
                + " switch the fence off for this runner with"
                + " SagaRunner.Builder.forwardFence(false).");
  }

  @Test
  void aRunnerThatOptedOutBuildsOverAnyBus() {
    SagaRunner<State> overABusThatCannotFence =
        runner(rows, busFencingAgainst(null)).forwardFence(false).build();
    SagaRunner<State> overOtherRows =
        runner(rows, busFencingAgainst(new InMemorySagaStore())).forwardFence(false).build();

    assertThat(SagaForwardFenceDefault.effectiveOf(overABusThatCannotFence)).isFalse();
    assertThat(SagaForwardFenceDefault.effectiveOf(overOtherRows)).isFalse();
  }

  @Test
  void aWrappedSagaStoreIsTheRowsItWraps() {
    SagaRunner<State> runner =
        runner(new ForwardingSagaStore(rows), busFencingAgainst(rows)).build();

    assertThat(SagaForwardFenceDefault.effectiveOf(runner)).isTrue();
  }

  @Test
  void theDefaultReachesOnlyRunnersThatNamedNothing() {
    SagaRunner<State> namedNothing = runner(rows, busFencingAgainst(rows)).build();
    SagaRunner<State> namedOn = runner(rows, busFencingAgainst(rows)).forwardFence(true).build();

    assertThat(SagaForwardFenceDefault.applyDefault(List.of(namedNothing, namedOn), false))
        .isEqualTo(1);

    assertThat(SagaForwardFenceDefault.effectiveOf(namedNothing)).isFalse();
    assertThat(SagaForwardFenceDefault.effectiveOf(namedOn))
        .as("the explicit value is kept")
        .isTrue();

    SagaRunner<State> namedOff = runner(rows, busFencingAgainst(rows)).forwardFence(false).build();
    assertThat(SagaForwardFenceDefault.applyDefault(List.of(namedOff), true)).isZero();
    assertThat(SagaForwardFenceDefault.effectiveOf(namedOff)).isFalse();
    assertThat(SagaForwardFenceDefault.applyDefault(null, false)).isZero();
    assertThat(SagaForwardFenceDefault.applyDefault(List.of(), false)).isZero();
    assertThat(SagaForwardFenceDefault.applyDefault(Arrays.asList(null, namedNothing), true))
        .isEqualTo(1);
    assertThat(SagaForwardFenceDefault.effectiveOf(namedNothing)).isTrue();
  }

  @Test
  void aDefaultAppliedLateTakesEffectOnTheNextDispatch() {
    var bus = new MarkerCapturingBus(busFencingAgainst(rows));
    SagaRunner<State> runner = runner(rows, bus).build();
    runner.asEventListener().onEvents(List.of(opened("1", 1)));

    SagaForwardFenceDefault.applyDefault(List.of(runner), false);
    runner.asEventListener().onEvents(List.of(opened("2", 2)));

    assertThat(bus.of(Reserve.class)).hasSize(2);
    assertThat(bus.of(Reserve.class).getFirst().marker()).as("built fenced").isNotNull();
    assertThat(bus.of(Reserve.class).get(1).marker()).as("the default, from then on").isNull();
  }

  private static EventEnvelope opened(String orderId, long offset) {
    StreamId streamId =
        StreamId.of(AggregateType.of("trigger"), AggregateId.of("t-" + UUID.randomUUID()));
    return new EventEnvelope(
        GlobalOffset.of(offset),
        streamId,
        Version.initial(),
        TestEventTypes.simpleName(Opened.class),
        new Opened(orderId),
        new EventMetadata(
            EventId.of("evt-" + UUID.randomUUID()),
            CommandId.of("cmd-" + UUID.randomUUID()),
            null,
            CorrelationId.of("request-" + UUID.randomUUID()),
            null,
            null,
            Instant.now()));
  }
}
