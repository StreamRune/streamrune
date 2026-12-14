package org.streamrune.runtime;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;

import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.Test;
import org.streamrune.core.Command;
import org.streamrune.core.CommandBus;
import org.streamrune.core.DomainEvent;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.EventMetadata;
import org.streamrune.core.EventTypeRegistry;
import org.streamrune.core.SimpleEventTypeRegistry;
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
import org.streamrune.test.FaultInjectingSagaDeadLetterStore;
import org.streamrune.test.FaultSchedule;
import org.streamrune.test.InMemoryEventStore;
import org.streamrune.test.InMemorySagaDeadLetterStore;
import org.streamrune.test.InMemorySagaStore;
import org.streamrune.test.TestEventTypes;

/**
 * A start event whose saga id is held by a row of another saga type — a saga that ended under a
 * former name and was not retyped, or two saga types that derive one saga id — is quarantined as a
 * null-saga entry of the starting saga's type, and the subscription moves on. The saga store keys
 * rows by saga id alone and refuses the create with {@link SagaTypeCollisionException}; delivered
 * again, it would refuse again without end.
 */
class SagaTypeCollisionRunnerTest {

  private static final AggregateType TYPE = AggregateType.of("test");
  private static final SagaType FORMER = SagaType.of("order-fulfillment");
  private static final SagaType FULFILLMENT = SagaType.of("fulfillment");
  private static final SagaId SHARED = SagaId.of("shared-x");

  record Start(String id) implements DomainEvent {}

  record State(SagaStatus status, String id) implements SagaState {}

  private static final EventTypeRegistry TYPES =
      SimpleEventTypeRegistry.builder().registerEvent(Start.class).build();

  /**
   * A saga started by {@link Start}: its start evolves to {@code evolved} with no forward command;
   * {@code poison} makes its {@code evolve} throw.
   */
  static final class Saga implements SagaOrchestrator<State> {
    private final SagaType name;
    private final SagaStatus evolved;
    final AtomicBoolean poison = new AtomicBoolean();

    Saga(SagaType name, SagaStatus evolved) {
      this.name = name;
      this.evolved = evolved;
    }

    @Override
    public SagaType sagaType() {
      return name;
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
    public boolean isStartEvent(EventEnvelope event) {
      return event.event() instanceof Start;
    }

    @Override
    public SagaId extractSagaId(EventEnvelope event) {
      return SagaId.of("shared-" + ((Start) event.event()).id());
    }

    @Override
    public State evolve(State state, EventEnvelope event) {
      if (poison.get()) {
        throw new IllegalStateException("evolve refuses the start");
      }
      return new State(evolved, state.id());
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

  static final class NoopBus implements CommandBus {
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
  }

  /** The stores, a runner of {@link #FULFILLMENT} and its replayer. */
  static final class Process {
    final InMemoryEventStore eventStore = new InMemoryEventStore(TYPES);
    final InMemorySagaStore sagaStore = new InMemorySagaStore();
    final FaultSchedule faults = FaultSchedule.none();
    final FaultInjectingSagaDeadLetterStore deadLetters =
        new FaultInjectingSagaDeadLetterStore(new InMemorySagaDeadLetterStore(sagaStore), faults);
    final Saga saga;
    final SagaRunner<State> runner;
    final SagaDeadLetterReplayer replayer;

    Process(SagaStatus evolved) {
      saga = new Saga(FULFILLMENT, evolved);
      runner =
          SagaRunner.<State>builder()
              .orchestrator(saga)
              .sagaStore(sagaStore)
              .commandBus(new NoopBus())
              .sagaDeadLetterStore(deadLetters)
              // The bus stores nothing; the fence is tested in SagaForwardFence*Test.
              .forwardFence(false)
              .build();
      replayer =
          SagaDeadLetterReplayer.builder()
              .sagaDeadLetterStore(deadLetters)
              .sagaStore(sagaStore)
              .eventStore(eventStore)
              .sagaRunner(runner)
              .build();
    }

    /** A saga of the former name that ended under {@link #SHARED} and was not retyped. */
    Process withAnEndedSagaOfTheFormerName() {
      sagaStore.create(
          SHARED, FORMER, new State(SagaStatus.COMPLETED, SHARED.value()), SagaStatus.COMPLETED);
      return this;
    }

    EventEnvelope start(String id) {
      var streamId = StreamId.of(TYPE, AggregateId.of("stream-" + UUID.randomUUID()));
      var appended =
          eventStore.append(
              streamId,
              List.of(
                  new EventEnvelope(
                      GlobalOffset.initial(),
                      streamId,
                      Version.initial(),
                      TestEventTypes.simpleName(Start.class),
                      new Start(id),
                      new EventMetadata(
                          EventId.of("evt-" + UUID.randomUUID()),
                          CommandId.of("cmd-1"),
                          null,
                          CorrelationId.of("unrelated"),
                          null,
                          null,
                          Instant.now()))),
              Version.initial());
      return eventStore
          .readGlobalStream(GlobalOffset.of(appended.globalOffsets().getFirst().value() - 1), 1)
          .getFirst();
    }

    void deliver(EventEnvelope... events) {
      runner.asEventListener().onEvents(List.of(events));
    }

    List<SagaDeadLetterEntry> entries() {
      return deadLetters.findAll(100);
    }

    /** The retype of the drain-and-switch: the ended row of the former name under the new one. */
    void retype() {
      sagaStore.delete(SHARED, FORMER);
      sagaStore.create(
          SHARED,
          FULFILLMENT,
          new State(SagaStatus.COMPLETED, SHARED.value()),
          SagaStatus.COMPLETED);
    }
  }

  private static void assertTheCollisionEntry(Process p, EventEnvelope start) {
    assertThat(p.entries())
        .singleElement()
        .satisfies(
            e -> {
              assertThat(e.sagaId()).as("a null-saga entry").isNull();
              assertThat(e.targetSagaId()).as("its target, stamped").isEqualTo(SHARED);
              assertThat(e.sagaType()).isEqualTo(FULFILLMENT);
              assertThat(e.eventOffset()).isEqualTo(start.globalOffset());
              assertThat(e.errorType()).isEqualTo(SagaTypeCollisionException.class.getName());
              assertThat(e.errorMessage())
                  .contains("'shared-x'")
                  .contains("saga type 'order-fulfillment'")
                  .contains("saga type 'fulfillment'");
            });
  }

  @Test
  void aStartEventOverARowOfAnotherType_isQuarantinedAsANullSagaEntry_andThePageGoesOn() {
    var p = new Process(SagaStatus.RUNNING).withAnEndedSagaOfTheFormerName();
    EventEnvelope colliding = p.start("x");
    EventEnvelope another = p.start("y");

    assertThatCode(() -> p.deliver(colliding, another)).doesNotThrowAnyException();

    assertTheCollisionEntry(p, colliding);
    assertThat(p.sagaStore.load(SHARED, FULFILLMENT, State.class))
        .as("no row of its own")
        .isEmpty();
    assertThat(p.sagaStore.load(SHARED, FORMER, State.class).orElseThrow().status())
        .as("the other type's row is untouched")
        .isEqualTo(SagaStatus.COMPLETED);
    assertThat(p.sagaStore.load(SagaId.of("shared-y"), FULFILLMENT, State.class).orElseThrow())
        .as("the next saga of the page started")
        .extracting(r -> r.status())
        .isEqualTo(SagaStatus.RUNNING);
  }

  /** The complete create of a start whose evolve is terminal collides the same way. */
  @Test
  void aTerminalStartOverARowOfAnotherType_isQuarantinedTheSameWay() {
    var p = new Process(SagaStatus.COMPLETED).withAnEndedSagaOfTheFormerName();
    EventEnvelope colliding = p.start("x");

    assertThatCode(() -> p.deliver(colliding)).doesNotThrowAnyException();

    assertTheCollisionEntry(p, colliding);
  }

  /** Two saga types that derive one saga id: the second is quarantined, the first is unharmed. */
  @Test
  void twoTypesThatDeriveOneSagaId_quarantineTheSecondStart() {
    var p = new Process(SagaStatus.RUNNING);
    p.sagaStore.create(
        SHARED, SagaType.of("refund"), new State(SagaStatus.RUNNING, "x"), SagaStatus.RUNNING);
    EventEnvelope colliding = p.start("x");

    assertThatCode(() -> p.deliver(colliding)).doesNotThrowAnyException();

    assertThat(p.entries()).singleElement().extracting(SagaDeadLetterEntry::sagaId).isNull();
    assertThat(p.sagaStore.load(SHARED, SagaType.of("refund"), State.class).orElseThrow().status())
        .isEqualTo(SagaStatus.RUNNING);
  }

  // ==== crash points ====

  /** Nothing is written before the entry: a crash before it leaves the redelivery the same work. */
  @Test
  void aCrashBeforeTheEntryWrite_isRedelivered_andQuarantinedOnce() {
    var p = new Process(SagaStatus.RUNNING).withAnEndedSagaOfTheFormerName();
    EventEnvelope colliding = p.start("x");
    p.faults.failOnce("publish");

    assertThat(org.assertj.core.api.Assertions.catchThrowable(() -> p.deliver(colliding)))
        .isNotNull();
    assertThat(p.entries()).isEmpty();
    assertThat(p.sagaStore.load(SHARED, FULFILLMENT, State.class)).isEmpty();

    p.deliver(colliding);

    assertTheCollisionEntry(p, colliding);
  }

  /** The entry is keyed by type and offset: a redelivery after it refreshes the same entry. */
  @Test
  void aRedeliveryAfterTheEntryWrite_keepsOneEntry() {
    var p = new Process(SagaStatus.RUNNING).withAnEndedSagaOfTheFormerName();
    EventEnvelope colliding = p.start("x");

    p.deliver(colliding);
    p.deliver(colliding);

    assertTheCollisionEntry(p, colliding);
  }

  // ==== the replay feed ====

  /**
   * Replayed before the repair, the entry still meets the other type's row: it is refreshed, no
   * named entry is written (it would have no row of its type, never be pruned and hold this type's
   * events for the id), and nothing is thrown out of the replay.
   */
  @Test
  void aReplayBeforeTheRepair_isStillPoison_writesNoNamedEntry_andThrowsNothing() {
    var p = new Process(SagaStatus.RUNNING).withAnEndedSagaOfTheFormerName();
    EventEnvelope colliding = p.start("x");
    p.deliver(colliding);

    assertThat(p.replayer.replay(null, colliding.globalOffset()))
        .isEqualTo(SagaDeadLetterReplayer.ReplayOutcome.STILL_POISON);
    assertThatCode(() -> p.replayer.replayAll(SHARED)).doesNotThrowAnyException();
    assertThat(p.replayer.replay(null, colliding.globalOffset()))
        .isEqualTo(SagaDeadLetterReplayer.ReplayOutcome.STILL_POISON);

    assertTheCollisionEntry(p, colliding);
    assertThat(p.sagaStore.load(SHARED, FULFILLMENT, State.class)).isEmpty();
  }

  /** After the retype the replay finds the row of its own type, terminal: the entry is moot. */
  @Test
  void aReplayAfterTheRetype_discardsTheEntryAsMoot() {
    var p = new Process(SagaStatus.RUNNING).withAnEndedSagaOfTheFormerName();
    EventEnvelope colliding = p.start("x");
    p.deliver(colliding);

    p.retype();

    assertThat(p.replayer.replay(null, colliding.globalOffset()))
        .isEqualTo(SagaDeadLetterReplayer.ReplayOutcome.REPLAYED);
    assertThat(p.entries()).isEmpty();
  }

  /** A crash of the replay before its discard: the next replay discards the entry. */
  @Test
  void aCrashOfTheReplayBeforeTheDiscard_isFinishedByTheNextReplay() {
    var p = new Process(SagaStatus.RUNNING).withAnEndedSagaOfTheFormerName();
    EventEnvelope colliding = p.start("x");
    p.deliver(colliding);
    p.retype();
    p.faults.failOnce("discard");

    assertThat(
            org.assertj.core.api.Assertions.catchThrowable(
                () -> p.replayer.replay(null, colliding.globalOffset())))
        .isNotNull();
    assertThat(p.entries()).hasSize(1);

    assertThat(p.replayer.replay(null, colliding.globalOffset()))
        .isEqualTo(SagaDeadLetterReplayer.ReplayOutcome.REPLAYED);
    assertThat(p.entries()).isEmpty();
  }

  // ==== the fault create of a poison start ====

  /**
   * A start event that is poison before its row exists faults a row created for it; over another
   * type's row that create collides. The collision is logged, the saga stays row-less for this type
   * — the residual shape — with its entry written, and the page goes on.
   */
  @Test
  void aPoisonStartOverARowOfAnotherType_staysRowless_withItsEntry_andThePageGoesOn() {
    var p = new Process(SagaStatus.RUNNING).withAnEndedSagaOfTheFormerName();
    p.saga.poison.set(true);
    EventEnvelope colliding = p.start("x");

    assertThatCode(() -> p.deliver(colliding)).doesNotThrowAnyException();

    assertThat(p.entries())
        .singleElement()
        .satisfies(
            e -> {
              assertThat(e.sagaId()).isEqualTo(SHARED);
              assertThat(e.sagaType()).isEqualTo(FULFILLMENT);
              assertThat(e.errorType()).isEqualTo(IllegalStateException.class.getName());
            });
    assertThat(p.sagaStore.load(SHARED, FULFILLMENT, State.class)).isEmpty();
    assertThat(p.sagaStore.load(SHARED, FORMER, State.class).orElseThrow().status())
        .isEqualTo(SagaStatus.COMPLETED);
  }

  /**
   * The collision entry names its target: retention keeps it and the faulted backlog gauge counts
   * it, like the entry of any saga that waits for an operator, from the first delivery on.
   */
  @Test
  void theCollisionEntryIsKeptByRetention_andCountedByTheFaultedBacklog() {
    var p = new Process(SagaStatus.RUNNING).withAnEndedSagaOfTheFormerName();
    EventEnvelope colliding = p.start("x");
    p.deliver(colliding);

    assertThat(p.deadLetters.countFaultedBacklog()).isEqualTo(1);
    int deleted =
        p.deadLetters.deleteOlderThan(
            Instant.now().plus(java.time.Duration.ofDays(30)),
            org.streamrune.core.StopSignal.NEVER);
    assertThat(deleted).isZero();
    assertTheCollisionEntry(p, colliding);
  }

  /**
   * A named entry of a poison start over another type's row, replayed once the poison is fixed and
   * before the row is repaired: the replay records the collision on that entry and writes no
   * null-saga twin.
   */
  @Test
  void aNamedEntryReplayedOverTheCollision_recordsTheCollisionOnThatEntry_andWritesNoTwin() {
    var p = new Process(SagaStatus.RUNNING).withAnEndedSagaOfTheFormerName();
    p.saga.poison.set(true);
    EventEnvelope colliding = p.start("x");
    p.deliver(colliding);
    p.saga.poison.set(false);

    assertThat(p.replayer.replay(SHARED, colliding.globalOffset()))
        .isEqualTo(SagaDeadLetterReplayer.ReplayOutcome.STILL_POISON);

    assertThat(p.entries())
        .singleElement()
        .satisfies(
            e -> {
              assertThat(e.sagaId()).isEqualTo(SHARED);
              assertThat(e.errorType()).isEqualTo(SagaTypeCollisionException.class.getName());
            });
  }

  /** Another saga's state class. */
  record OtherState(SagaStatus status, int attempts) implements SagaState {}

  /** Another saga's decider that declares the runner's name over its own state class. */
  static final class OtherDecider implements org.streamrune.core.saga.SagaDecider<OtherState> {
    @Override
    public SagaType sagaType() {
      return FULFILLMENT;
    }

    @Override
    public Class<OtherState> stateType() {
      return OtherState.class;
    }

    @Override
    public OtherState initialState(SagaId sagaId) {
      return new OtherState(SagaStatus.STARTED, 0);
    }

    @Override
    public OtherState evolve(OtherState state, EventEnvelope event) {
      return state;
    }

    @Override
    public List<SagaCommand> handle(OtherState state, EventEnvelope event) {
      return List.of();
    }

    @Override
    public java.util.Optional<java.time.Duration> timeout() {
      return java.util.Optional.of(java.time.Duration.ofSeconds(1));
    }
  }

  /**
   * A timeout runner built from another saga's decider that declares the runner's name is refused
   * at build: it would claim the runner's sagas and apply its own timeout and compensation to them.
   * The saga is left as it was.
   */
  @Test
  void aTimeoutRunnerOfAnotherStateClassUnderTheRunnersName_isRefusedAtBuild() {
    var p = new Process(SagaStatus.RUNNING);
    p.deliver(p.start("x"));

    var builder =
        SagaTimeoutRunner.<OtherState>builder()
            .decider(new OtherDecider())
            .sagaStore(p.sagaStore)
            .commandBus(new NoopBus())
            .sagaRunner(p.runner);

    assertThat(org.assertj.core.api.Assertions.catchThrowable(builder::build))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("over the state class " + State.class.getName())
        .hasMessageContaining("over the state class " + OtherState.class.getName())
        .hasMessageContaining("A saga type name belongs to one saga");
    assertThat(p.sagaStore.load(SHARED, FULFILLMENT, State.class).orElseThrow().status())
        .isEqualTo(SagaStatus.RUNNING);
  }
}
