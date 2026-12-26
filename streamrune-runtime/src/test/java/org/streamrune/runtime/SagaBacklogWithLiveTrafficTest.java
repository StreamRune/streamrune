package org.streamrune.runtime;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

import ch.qos.logback.classic.Level;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import org.junit.jupiter.api.Test;
import org.streamrune.core.CircuitBreakerOpenException;
import org.streamrune.core.Command;
import org.streamrune.core.CommandBus;
import org.streamrune.core.DomainEvent;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.saga.LoadedSaga;
import org.streamrune.core.saga.SagaCommand;
import org.streamrune.core.saga.SagaDeadLetterStore.SagaDeadLetterEntry;
import org.streamrune.core.saga.SagaDecider;
import org.streamrune.core.saga.SagaId;
import org.streamrune.core.saga.SagaState;
import org.streamrune.core.saga.SagaStatus;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.IdempotencyKey;
import org.streamrune.core.types.SagaType;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.Version;
import org.streamrune.runtime.SagaDeadLetterReplayer.ReplayOutcome;
import org.streamrune.test.InMemoryEventStore;
import org.streamrune.test.InMemorySagaDeadLetterStore;
import org.streamrune.test.InMemorySagaStore;
import org.streamrune.test.MutableClock;

/**
 * Dead letters of a saga whose events keep arriving: a drain leaves none of them behind, and an
 * entry replayed while its page is still being redelivered costs the saga none of its earlier
 * events.
 */
class SagaBacklogWithLiveTrafficTest {

  private static final SagaType TYPE = SagaType.of("shipping");
  private static final SagaId SAGA = SagaId.of("shipping-1");

  record Placed(String id) implements DomainEvent {}

  record Paid(String id) implements DomainEvent {}

  record AddressChanged(String id) implements DomainEvent {}

  record Shipped(String id) implements DomainEvent {}

  record Ship(String id) implements Command {}

  record Cancel(String id) implements Command {}

  record ShippingState(SagaStatus status, List<String> seen) implements SagaState {}

  /** {@code Placed}, then {@code Paid} dispatches {@code Ship}, whose {@code Shipped} ends it. */
  static final class ShippingSaga implements SagaDecider<ShippingState> {
    final Set<Class<?>> failing = ConcurrentHashMap.newKeySet();

    @Override
    public SagaType sagaType() {
      return TYPE;
    }

    @Override
    public Class<ShippingState> stateType() {
      return ShippingState.class;
    }

    @Override
    public ShippingState initialState(SagaId sagaId) {
      return new ShippingState(SagaStatus.STARTED, List.of());
    }

    @Override
    public ShippingState evolve(ShippingState state, EventEnvelope event) {
      if (failing.contains(event.event().getClass())) {
        throw new IllegalStateException("bug in evolve");
      }
      var seen = new ArrayList<>(state.seen());
      seen.add(event.event().getClass().getSimpleName());
      return new ShippingState(
          event.event() instanceof Shipped ? SagaStatus.COMPLETED : SagaStatus.RUNNING, seen);
    }

    @Override
    public List<SagaCommand> handle(ShippingState state, EventEnvelope event) {
      return event.event() instanceof Paid paid
          ? List.of(SagaCommand.of(new Ship(paid.id()), AggregateId.of(paid.id())))
          : List.of();
    }

    @Override
    public List<SagaCommand> compensate(
        ShippingState state, Throwable failure, SagaCommand failedCommand) {
      return List.of(SagaCommand.of(new Cancel("1"), AggregateId.of("1")));
    }

    @Override
    public Optional<Duration> timeout() {
      return Optional.of(Duration.ofHours(1));
    }
  }

  /** Executes a keyed command once; {@link #onExecute} runs before the call returns. */
  static final class Bus implements CommandBus {
    final List<Command> executed = new CopyOnWriteArrayList<>();
    private final Set<IdempotencyKey> keys = ConcurrentHashMap.newKeySet();
    volatile boolean breakerOpen;
    volatile Consumer<Command> onExecute = command -> {};

    @Override
    public boolean supportsIdempotentExecution() {
      return true;
    }

    @Override
    public <C extends Command> CommandResult execute(C command) {
      throw new UnsupportedOperationException("use keyed execute");
    }

    @Override
    public <C extends Command> CommandResult execute(C command, IdempotencyKey key) {
      if (breakerOpen) {
        throw new CircuitBreakerOpenException("the shipment service is down");
      }
      if (keys.add(key)) {
        executed.add(command);
        onExecute.accept(command);
      }
      return new CommandResult(
          List.of(),
          StreamId.of(AggregateType.of("shipment"), AggregateId.of("1")),
          Version.initial(),
          List.of());
    }
  }

  private final MutableClock clock = MutableClock.startingAt(Instant.parse("2026-01-01T00:00:00Z"));
  private final InMemoryEventStore eventStore =
      new InMemoryEventStore(
          SimpleEventTypeRegistry.builder()
              .registerEvent(Placed.class)
              .registerEvent(Paid.class)
              .registerEvent(AddressChanged.class)
              .registerEvent(Shipped.class)
              .build());
  private final InMemorySagaStore sagaStore = new InMemorySagaStore(clock);
  private final ForwardingSagaDeadLetterStore deadLetters =
      new ForwardingSagaDeadLetterStore(new InMemorySagaDeadLetterStore(sagaStore)) {
        @Override
        public void publish(SagaDeadLetterEntry entry) {
          if (entry.sagaId() == null) {
            nullSagaWrites.incrementAndGet();
          }
          super.publish(entry);
        }

        @Override
        public boolean discard(SagaId sagaId, SagaType sagaType, GlobalOffset eventOffset) {
          beforeDiscard.run();
          return super.discard(sagaId, sagaType, eventOffset);
        }
      };
  private final AtomicInteger nullSagaWrites = new AtomicInteger();
  private volatile Runnable beforeDiscard = () -> {};
  private final Bus bus = new Bus();
  private final ShippingSaga saga = new ShippingSaga();
  private final Set<Class<?>> unroutable = ConcurrentHashMap.newKeySet();
  private final SagaRunner<ShippingState> runner = runner();
  private final SagaDeadLetterReplayer replayer =
      SagaDeadLetterReplayer.builder()
          .sagaDeadLetterStore(deadLetters)
          .sagaStore(sagaStore)
          .eventStore(eventStore)
          .sagaRunner(runner)
          .clock(clock)
          .build();

  /** A runner over the shared stores; two of them stand for two processes. */
  private SagaRunner<ShippingState> runner() {
    return SagaRunner.<ShippingState>builder()
        .decider(saga)
        .startWhen(event -> event.event() instanceof Placed)
        .extractSagaId(event -> SAGA)
        .correlateByEventData(
            (stream, event) -> {
              if (unroutable.contains(event.getClass())) {
                throw new IllegalStateException("bug in the routing");
              }
              return Optional.of(SAGA);
            })
        .sagaStore(sagaStore)
        .sagaDeadLetterStore(deadLetters)
        .commandBus(bus)
        .clock(clock)
        .parallelism(1)
        .forwardFence(false) // the bus stores nothing
        .build();
  }

  private EventEnvelope stored(DomainEvent event) {
    return SagaStartFixtures.append(eventStore, event);
  }

  private static void deliver(SagaRunner<ShippingState> runner, EventEnvelope... page) {
    runner.asEventListener().onEvents(List.of(page));
  }

  private LoadedSaga<ShippingState> row() {
    return sagaStore.load(SAGA, TYPE, ShippingState.class).orElseThrow();
  }

  /** {@code Paid} is the saga's one dead letter, and the bug that made it one is fixed. */
  private void aFaultedSagaWhoseBugIsFixed() {
    deliver(runner, stored(new Placed("1")));
    saga.failing.add(Paid.class);
    deliver(runner, stored(new Paid("1")));
    assertThat(row().status()).isEqualTo(SagaStatus.FAULTED);
    assertThat(deadLetters.findBySaga(SAGA)).hasSize(1);
    saga.failing.clear();
  }

  /** The reply reaches the subscription of another process before the replayed command returns. */
  private void theReplyArrivesInAnotherProcess() {
    var other = runner();
    bus.onExecute =
        command -> {
          if (command instanceof Ship) {
            deliver(other, stored(new Shipped("1")));
          }
        };
  }

  @Test
  void aDrainWithoutTrafficLeavesTheSagaRunning() {
    aFaultedSagaWhoseBugIsFixed();

    assertThat(replayer.replayAll(SAGA)).containsExactly(ReplayOutcome.REPLAYED);

    assertThat(row().status()).isEqualTo(SagaStatus.RUNNING);
    assertThat(row().deadLetterPending()).isFalse();
  }

  @Test
  void aDrainAlsoFeedsAReplyThatAnotherProcessHeldMeanwhile() {
    aFaultedSagaWhoseBugIsFixed();
    theReplyArrivesInAnotherProcess();

    replayer.replayAll(SAGA);

    assertThat(deadLetters.findBySaga(SAGA)).as("entries left by the drain").isEmpty();
    assertThat(row().deadLetterPending()).as("events of the saga are held").isFalse();
    assertThat(row().status()).isEqualTo(SagaStatus.COMPLETED);
  }

  /**
   * The subscription of the same process waits for the replayed step, then delivers the reply
   * before the drain has deleted the entry.
   */
  @Test
  void aDrainAlsoFeedsAReplyThatThisProcessHeldMeanwhile() throws Exception {
    aFaultedSagaWhoseBugIsFixed();
    var delivery = new Thread[1];
    bus.onExecute =
        command -> {
          if (command instanceof Ship) {
            var shipped = stored(new Shipped("1"));
            delivery[0] = Thread.ofVirtual().start(() -> deliver(runner, shipped));
          }
        };
    beforeDiscard = () -> joinQuietly(delivery[0]);

    replayer.replayAll(SAGA);

    assertThat(deadLetters.findBySaga(SAGA)).as("entries left by the drain").isEmpty();
    assertThat(row().deadLetterPending()).as("events of the saga are held").isFalse();
  }

  @Test
  void aDrainedSagaWhoseEventsAllArrivedIsNotCompensatedAtItsDeadline() {
    aFaultedSagaWhoseBugIsFixed();
    theReplyArrivesInAnotherProcess();
    replayer.replayAll(SAGA);

    clock.advance(Duration.ofHours(2));
    timeouts().pollOnce();

    assertThat(bus.executed).as("executed commands").containsExactly(new Ship("1"));
    assertThat(row().status()).isEqualTo(SagaStatus.COMPLETED);
  }

  @Test
  void aSecondDrainFindsNothingLeft() {
    aFaultedSagaWhoseBugIsFixed();
    theReplyArrivesInAnotherProcess();
    replayer.replayAll(SAGA);

    assertThat(replayer.replayAll(SAGA)).isEmpty();

    assertThat(deadLetters.findBySaga(SAGA)).isEmpty();
    assertThat(row().status()).isEqualTo(SagaStatus.COMPLETED);
  }

  @Test
  void replayingAnEventOfAPageStillBeingRedeliveredKeepsTheEarlierEvents() {
    deliver(runner, stored(new Placed("1")));
    var paid = stored(new Paid("1"));
    var changed = stored(new AddressChanged("1"));
    unroutable.add(AddressChanged.class);
    bus.breakerOpen = true;
    assertThat(catchThrowable(() -> deliver(runner, paid, changed)))
        .as("the page is delivered again")
        .isNotNull();
    unroutable.clear();

    var outcomes = new ArrayList<ReplayOutcome>();
    deadLetters
        .findAll(10)
        .forEach(entry -> outcomes.add(replayer.replay(entry.sagaId(), entry.eventOffset())));
    bus.breakerOpen = false;
    deliver(runner, paid, changed);
    replayer.replayAll(SAGA);

    assertThat(row().state().seen())
        .as("events the saga applied, replay outcomes %s", outcomes)
        .containsExactly("Placed", "Paid", "AddressChanged");
    assertThat(bus.executed).containsExactly(new Ship("1"));
  }

  @Test
  void aReplayOfTheOnlyEntryAlsoFeedsAReplyThatWasHeldMeanwhile() {
    aFaultedSagaWhoseBugIsFixed();
    theReplyArrivesInAnotherProcess();
    var paid = deadLetters.findBySaga(SAGA).getFirst().eventOffset();

    assertThat(replayer.replay(SAGA, paid)).isEqualTo(ReplayOutcome.REPLAYED);

    assertThat(deadLetters.findBySaga(SAGA)).as("entries left by the replay").isEmpty();
    assertThat(row().deadLetterPending()).as("events of the saga are held").isFalse();
    clock.advance(Duration.ofHours(2));
    timeouts().pollOnce();
    assertThat(bus.executed).containsExactly(new Ship("1"));
    assertThat(row().status()).isEqualTo(SagaStatus.COMPLETED);
  }

  /** A null-saga entry shields its target itself; only its own replay can take it. */
  @Test
  void aReplayOfANullSagaEntryAlsoFeedsAReplyThatWasHeldMeanwhile() {
    deliver(runner, stored(new Placed("1")));
    unroutable.add(Paid.class);
    var paid = stored(new Paid("1"));
    deliver(runner, paid);
    unroutable.clear();
    theReplyArrivesInAnotherProcess();

    assertThat(replayer.replay(null, paid.globalOffset())).isEqualTo(ReplayOutcome.REPLAYED);

    assertThat(deadLetters.findAll(10)).isEmpty();
    assertThat(row().status()).isEqualTo(SagaStatus.COMPLETED);
  }

  @Test
  void aReplayLeavesTheOtherEntriesOfTheSaga() {
    aFaultedSagaWhoseBugIsFixed();
    var paid = deadLetters.findBySaga(SAGA).getFirst().eventOffset();
    deliver(runner, stored(new AddressChanged("1"))); // held behind the fault

    try (var log = new CapturedLog(SagaDeadLetterReplayer.class, Level.INFO)) {
      assertThat(replayer.replay(SAGA, paid)).isEqualTo(ReplayOutcome.REPLAYED);

      assertThat(log.messages(Level.INFO))
          .anyMatch(line -> line.contains("still owns 1 dead-letter entry"));
    }
    assertThat(deadLetters.findBySaga(SAGA)).hasSize(1);
    assertThat(row().deadLetterPending()).isTrue();
  }

  /** The replay is done when the look at the backlog fails: its outcome stands. */
  @Test
  void aReplayWhoseHeldReplyCannotBeFedReportsItsOwnOutcome() {
    aFaultedSagaWhoseBugIsFixed();
    saga.failing.add(Shipped.class);
    theReplyArrivesInAnotherProcess();
    var paid = deadLetters.findBySaga(SAGA).getFirst().eventOffset();

    assertThat(replayer.replay(SAGA, paid)).isEqualTo(ReplayOutcome.REPLAYED);

    assertThat(deadLetters.findBySaga(SAGA)).hasSize(1);
    assertThat(row().status()).isEqualTo(SagaStatus.FAULTED);
  }

  /** Another process holds a new event of the saga while the drain deletes each entry. */
  @Test
  void aDrainThatEventsKeepOvertakingEndsAndSaysWhatIsLeft() {
    aFaultedSagaWhoseBugIsFixed();
    var other = runner();
    beforeDiscard = () -> deliver(other, stored(new AddressChanged("1")));

    try (var log = new CapturedLog(SagaDeadLetterReplayer.class)) {
      assertThat(replayer.replayAll(SAGA)).hasSize(SagaDeadLetterReplayer.MAX_DRAIN_PASSES);

      assertThat(log.warnings())
          .singleElement()
          .asString()
          .contains("ends after 10 passes with 1 entry left")
          .contains("run replayAll again");
    }
    assertThat(row().deadLetterPending()).as("the entry left keeps its shield").isTrue();

    beforeDiscard = () -> {};
    assertThat(replayer.replayAll(SAGA)).containsExactly(ReplayOutcome.REPLAYED);
    assertThat(deadLetters.findBySaga(SAGA)).isEmpty();
    assertThat(row().deadLetterPending()).isFalse();
  }

  /** An entry that arrives during the drain and cannot be fed stops it like any other entry. */
  @Test
  void aDrainStopsAtAPoisonThatArrivedMeanwhile() {
    aFaultedSagaWhoseBugIsFixed();
    saga.failing.add(Shipped.class);
    theReplyArrivesInAnotherProcess();

    assertThat(replayer.replayAll(SAGA))
        .containsExactly(ReplayOutcome.REPLAYED, ReplayOutcome.STILL_POISON);

    assertThat(deadLetters.findBySaga(SAGA)).hasSize(1);
    assertThat(row().status()).isEqualTo(SagaStatus.FAULTED);
  }

  @Test
  void anUnroutableEventIsRecordedOnceItsPageSucceeds_andOnce() {
    deliver(runner, stored(new Placed("1")));
    var paid = stored(new Paid("1"));
    var changed = stored(new AddressChanged("1"));
    unroutable.add(AddressChanged.class);
    bus.breakerOpen = true;

    try (var log = new CapturedLog(SagaRunner.class)) {
      for (int i = 0; i < 3; i++) {
        assertThat(catchThrowable(() -> deliver(runner, paid, changed))).isNotNull();
      }

      assertThat(deadLetters.findAll(10)).as("nothing to replay ahead of its page").isEmpty();
      assertThat(log.warnings().stream().filter(w -> w.contains("cannot be routed to a saga")))
          .as("one line for the page that is delivered again")
          .singleElement()
          .asString()
          .contains("1 event(s)")
          .contains("offset " + changed.globalOffset().value());
    }

    bus.breakerOpen = false;
    deliver(runner, paid, changed);
    var recorded = deadLetters.findAll(10);
    assertThat(recorded).hasSize(1);

    deliver(runner, paid, changed); // the checkpoint was not saved

    assertThat(deadLetters.findAll(10))
        .as("the entry is kept, not written again")
        .isEqualTo(recorded);
    assertThat(nullSagaWrites).hasValue(1);
  }

  /**
   * The entry was recorded, the process stopped before the checkpoint, and the restart brought the
   * fixed routing: the redelivery applies the event, and the entry replayed afterwards is moot.
   */
  @Test
  void anEntryWhoseEventTheRedeliveryAppliedIsNotAppliedAgain() {
    deliver(runner, stored(new Placed("1")));
    var changed = stored(new AddressChanged("1"));
    unroutable.add(AddressChanged.class);
    deliver(runner, changed);
    unroutable.clear();
    deliver(runner, changed);

    assertThat(replayer.replay(null, changed.globalOffset())).isEqualTo(ReplayOutcome.REPLAYED);

    assertThat(row().state().seen()).containsExactly("Placed", "AddressChanged");
    assertThat(deadLetters.findAll(10)).isEmpty();
  }

  private SagaTimeoutRunner<ShippingState> timeouts() {
    return SagaTimeoutRunner.<ShippingState>builder()
        .decider(saga)
        .sagaStore(sagaStore)
        .commandBus(bus)
        .sagaRunner(runner)
        .clock(clock)
        .build();
  }

  private static void joinQuietly(Thread thread) {
    try {
      if (thread != null) {
        thread.join(Duration.ofSeconds(10));
      }
    } catch (InterruptedException _) {
      Thread.currentThread().interrupt();
    }
  }
}
