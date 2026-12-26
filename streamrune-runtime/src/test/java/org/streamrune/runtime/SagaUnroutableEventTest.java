package org.streamrune.runtime;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.streamrune.core.CircuitBreakerOpenException;
import org.streamrune.core.Command;
import org.streamrune.core.CommandBus;
import org.streamrune.core.DomainEvent;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.saga.SagaCommand;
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
import org.streamrune.test.InMemoryEventStore;
import org.streamrune.test.InMemorySagaDeadLetterStore;
import org.streamrune.test.InMemorySagaStore;

/**
 * A page with events no routing method can name a saga for, stopped at every point and delivered
 * again with the routing still broken or repaired: every event is applied or recorded, each is
 * recorded once, and the events of a saga are applied in order.
 */
class SagaUnroutableEventTest {

  private static final SagaType TYPE = SagaType.of("work");

  record Opened(String id) implements DomainEvent {}

  /** The event at position {@code n} of the page. */
  record Worked(String id, int n) implements DomainEvent {}

  record Act(String id, int n) implements Command {}

  record WorkState(SagaStatus status, List<Integer> seen) implements SagaState {}

  static final class WorkSaga implements SagaDecider<WorkState> {
    @Override
    public SagaType sagaType() {
      return TYPE;
    }

    @Override
    public Class<WorkState> stateType() {
      return WorkState.class;
    }

    @Override
    public WorkState initialState(SagaId sagaId) {
      return new WorkState(SagaStatus.STARTED, List.of());
    }

    @Override
    public WorkState evolve(WorkState state, EventEnvelope event) {
      var seen = new ArrayList<>(state.seen());
      if (event.event() instanceof Worked worked) {
        seen.add(worked.n());
      }
      return new WorkState(SagaStatus.RUNNING, seen);
    }

    @Override
    public List<SagaCommand> handle(WorkState state, EventEnvelope event) {
      return event.event() instanceof Worked worked
          ? List.of(SagaCommand.of(new Act(worked.id(), worked.n()), AggregateId.of(worked.id())))
          : List.of();
    }

    @Override
    public List<SagaCommand> compensate(
        WorkState state, Throwable failure, SagaCommand failedCommand) {
      return List.of();
    }
  }

  /** Where the first delivery of the page stops. */
  enum Stop {
    /** The step of an event fails and is tried again later. */
    STEP,
    /** The process ends, or the dead-letter store fails, before an event is recorded. */
    BEFORE_RECORD,
    /** The process ends right after an event is recorded. */
    AFTER_RECORD,
    /** The page ran to its end and its checkpoint was not saved. */
    BEFORE_CHECKPOINT
  }

  /**
   * @param unroutable the positions of the events that cannot be routed
   * @param at the position the first delivery stops at; 0 for the end of the page
   * @param repaired whether the routing answers when the page is delivered again
   * @param takenOver whether another instance delivers it again
   */
  record Schedule(
      int parallelism,
      Set<Integer> unroutable,
      Stop stop,
      int at,
      boolean repaired,
      boolean takenOver) {}

  /** The saga of each event of the page, by position from 1. */
  private static final List<String> PAGE = List.of("a", "a", "b", "a", "b", "a");

  static Stream<Schedule> schedules() {
    return Stream.of(1, 4)
        .flatMap(
            parallelism ->
                Stream.of(
                        Set.of(1),
                        Set.of(6),
                        Set.of(2),
                        Set.of(2, 3),
                        Set.of(2, 5),
                        Set.of(1, 6),
                        Set.of(1, 2, 3, 4, 5, 6))
                    .flatMap(
                        unroutable ->
                            Stream.of(true, false)
                                .flatMap(
                                    repaired ->
                                        Stream.of(true, false)
                                            .flatMap(
                                                takenOver ->
                                                    stops(
                                                        parallelism,
                                                        unroutable,
                                                        repaired,
                                                        takenOver)))));
  }

  private static Stream<Schedule> stops(
      int parallelism, Set<Integer> unroutable, boolean repaired, boolean takenOver) {
    List<Schedule> schedules = new ArrayList<>();
    for (int n = 1; n <= PAGE.size(); n++) {
      for (Stop stop :
          unroutable.contains(n)
              ? List.of(Stop.BEFORE_RECORD, Stop.AFTER_RECORD)
              : List.of(Stop.STEP)) {
        schedules.add(new Schedule(parallelism, unroutable, stop, n, repaired, takenOver));
      }
    }
    schedules.add(
        new Schedule(parallelism, unroutable, Stop.BEFORE_CHECKPOINT, 0, repaired, takenOver));
    return schedules.stream();
  }

  private final Set<Integer> broken = ConcurrentHashMap.newKeySet();
  private final Set<Integer> failingSteps = ConcurrentHashMap.newKeySet();
  private final Map<GlobalOffset, Integer> positions = new ConcurrentHashMap<>();
  private final Map<Integer, Integer> records = new ConcurrentHashMap<>();
  private final AtomicInteger lookUps = new AtomicInteger();
  private volatile int stopBeforeRecord;
  private volatile int stopAfterRecord;

  private final InMemoryEventStore events =
      new InMemoryEventStore(
          SimpleEventTypeRegistry.builder()
              .registerEvent(Opened.class)
              .registerEvent(Worked.class)
              .build());
  private final InMemorySagaStore rows = new InMemorySagaStore();
  private final ForwardingSagaDeadLetterStore deadLetters =
      new ForwardingSagaDeadLetterStore(new InMemorySagaDeadLetterStore(rows)) {
        @Override
        public void publish(SagaDeadLetterEntry entry) {
          int n = positions.get(entry.eventOffset());
          if (stopBeforeRecord == n) {
            throw new IllegalStateException("stopped before the record of " + n);
          }
          super.publish(entry);
          records.merge(n, 1, Integer::sum);
          if (stopAfterRecord == n) {
            throw new IllegalStateException("stopped after the record of " + n);
          }
        }

        @Override
        public Optional<SagaDeadLetterEntry> findNullSagaEntry(
            SagaType sagaType, GlobalOffset eventOffset) {
          lookUps.incrementAndGet();
          return super.findNullSagaEntry(sagaType, eventOffset);
        }
      };

  private final CommandBus bus =
      new CommandBus() {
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
          if (command instanceof Act act && failingSteps.contains(act.n())) {
            throw new CircuitBreakerOpenException("the service is down");
          }
          return new CommandResult(
              List.of(),
              StreamId.of(AggregateType.of("work"), AggregateId.of("1")),
              Version.initial(),
              List.of());
        }
      };

  private SagaRunner<WorkState> runner(int parallelism) {
    return SagaRunner.<WorkState>builder()
        .decider(new WorkSaga())
        .startWhen(event -> event.event() instanceof Opened)
        .extractSagaId(event -> SagaId.of(((Opened) event.event()).id()))
        .correlateByEventData(
            (stream, event) -> {
              var worked = (Worked) event;
              if (broken.contains(worked.n())) {
                throw new IllegalStateException("bug in the routing");
              }
              return Optional.of(SagaId.of(worked.id()));
            })
        .sagaStore(rows)
        .sagaDeadLetterStore(deadLetters)
        .commandBus(bus)
        .parallelism(parallelism)
        .forwardFence(false) // the bus stores nothing
        .build();
  }

  private List<EventEnvelope> page(SagaRunner<WorkState> runner) {
    for (String id : Set.copyOf(PAGE)) {
      runner.asEventListener().onEvents(List.of(SagaStartFixtures.append(events, new Opened(id))));
    }
    List<EventEnvelope> page = new ArrayList<>();
    for (int n = 1; n <= PAGE.size(); n++) {
      var event = SagaStartFixtures.append(events, new Worked(PAGE.get(n - 1), n));
      positions.put(event.globalOffset(), n);
      page.add(event);
    }
    return page;
  }

  private List<Integer> seen(String id) {
    return rows.load(SagaId.of(id), TYPE, WorkState.class).orElseThrow().state().seen();
  }

  private List<Integer> applied() {
    return Stream.of("a", "b").flatMap(id -> seen(id).stream()).toList();
  }

  private List<Integer> recorded() {
    return deadLetters.findAll(100).stream()
        .map(entry -> positions.get(entry.eventOffset()))
        .sorted()
        .toList();
  }

  @ParameterizedTest
  @MethodSource("schedules")
  void everyEventIsAppliedOrRecorded(Schedule schedule) {
    var runner = runner(schedule.parallelism());
    var page = page(runner);
    broken.addAll(schedule.unroutable());
    switch (schedule.stop()) {
      case STEP -> failingSteps.add(schedule.at());
      case BEFORE_RECORD -> stopBeforeRecord = schedule.at();
      case AFTER_RECORD -> stopAfterRecord = schedule.at();
      case BEFORE_CHECKPOINT -> {}
    }

    var failure = catchThrowable(() -> runner.asEventListener().onEvents(page));

    if (schedule.stop() == Stop.BEFORE_CHECKPOINT) {
      assertThat(failure).isNull();
    } else {
      assertThat(failure).as("the page is not acknowledged").isNotNull();
    }
    // An entry can be replayed as soon as it exists: every event before it that routes is applied.
    assertThat(recorded())
        .allSatisfy(
            n ->
                assertThat(applied())
                    .containsAll(
                        IntStream.range(1, n).filter(i -> !broken.contains(i)).boxed().toList()));
    // No event is applied ahead of one that is neither applied nor recorded.
    int firstUnroutableWithoutRecord =
        schedule.unroutable().stream()
            .filter(n -> !recorded().contains(n))
            .sorted()
            .findFirst()
            .orElse(Integer.MAX_VALUE);
    assertThat(applied()).allMatch(n -> n < firstUnroutableWithoutRecord);

    failingSteps.clear();
    stopBeforeRecord = 0;
    stopAfterRecord = 0;
    if (schedule.repaired()) {
      broken.clear();
    }
    var next = schedule.takenOver() ? runner(schedule.parallelism()) : runner;
    next.asEventListener().onEvents(page);

    assertThat(seen("a")).isSorted().doesNotHaveDuplicates();
    assertThat(seen("b")).isSorted().doesNotHaveDuplicates();
    assertThat(Stream.concat(applied().stream(), recorded().stream()).distinct())
        .as("applied or recorded")
        .containsExactlyInAnyOrder(1, 2, 3, 4, 5, 6);
    assertThat(records.values()).as("records per event").allMatch(count -> count == 1);

    // The operator repairs the routing, discards the entries whose event a redelivery applied, as
    // the runbook says, and replays the others.
    broken.clear();
    var replayer =
        SagaDeadLetterReplayer.builder()
            .sagaDeadLetterStore(deadLetters)
            .sagaStore(rows)
            .eventStore(events)
            .sagaRunner(next)
            .build();
    for (EventEnvelope event : page) {
      int n = positions.get(event.globalOffset());
      if (recorded().contains(n)) {
        if (applied().contains(n)) {
          replayer.discard(null, event.globalOffset());
        } else {
          assertThat(replayer.replay(null, event.globalOffset()))
              .isEqualTo(SagaDeadLetterReplayer.ReplayOutcome.REPLAYED);
        }
      }
    }
    assertThat(applied()).as("each applied once").containsExactlyInAnyOrder(1, 2, 3, 4, 5, 6);
    assertThat(deadLetters.findAll(100)).isEmpty();
  }

  @ParameterizedTest
  @ValueSource(ints = {1, 4})
  void aPageWhoseEventsAllRouteAsksTheDeadLetterStoreForNoNullSagaEntry(int parallelism) {
    var runner = runner(parallelism);
    var page = page(runner);

    runner.asEventListener().onEvents(page);

    assertThat(lookUps).hasValue(0);
    assertThat(seen("a")).containsExactly(1, 2, 4, 6);
    assertThat(seen("b")).containsExactly(3, 5);
  }

  /** The routing fails for another reason on the redelivery: the entry stays the only one. */
  @Test
  void anotherRoutingFailureKeepsTheEntry() {
    var runner = runner(1);
    var page = page(runner);
    broken.add(2);
    runner.asEventListener().onEvents(page);
    var other =
        SagaRunner.<WorkState>builder()
            .decider(new WorkSaga())
            .startWhen(event -> event.event() instanceof Opened)
            .extractSagaId(event -> SagaId.of("none"))
            .correlateByEventData(
                (stream, event) -> {
                  if (((Worked) event).n() == 2) {
                    throw new UnsupportedOperationException("another failure");
                  }
                  return Optional.of(SagaId.of(((Worked) event).id()));
                })
            .sagaStore(rows)
            .sagaDeadLetterStore(deadLetters)
            .commandBus(bus)
            .forwardFence(false)
            .build();

    other.asEventListener().onEvents(page);

    assertThat(records).containsExactly(Map.entry(2, 1));
  }
}
