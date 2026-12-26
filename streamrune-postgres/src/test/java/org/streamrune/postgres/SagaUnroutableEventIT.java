package org.streamrune.postgres;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.postgresql.ds.PGSimpleDataSource;
import org.streamrune.core.CircuitBreakerOpenException;
import org.streamrune.core.Command;
import org.streamrune.core.CommandBus;
import org.streamrune.core.DomainEvent;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.EventMetadata;
import org.streamrune.core.EventStore;
import org.streamrune.core.EventStoreException;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.saga.SagaCommand;
import org.streamrune.core.saga.SagaDecider;
import org.streamrune.core.saga.SagaId;
import org.streamrune.core.saga.SagaState;
import org.streamrune.core.saga.SagaStatus;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.CommandId;
import org.streamrune.core.types.CorrelationId;
import org.streamrune.core.types.EventId;
import org.streamrune.core.types.EventType;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.IdempotencyKey;
import org.streamrune.core.types.SagaType;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.Version;
import org.streamrune.runtime.SagaDeadLetterReplayer;
import org.streamrune.runtime.SagaRunner;
import org.streamrune.test.FaultInjectingSagaDeadLetterStore;
import org.streamrune.testsupport.PostgresTestImage;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * On PostgreSQL, a page {@code [a1, u, a3, b4]} whose event {@code u} of saga a cannot be routed is
 * stopped once and delivered again: {@code u} is applied or recorded, and recorded in one row.
 */
@Testcontainers
class SagaUnroutableEventIT {

  @Container static final PostgreSQLContainer PG = PostgresTestImage.container();

  record Opened(String id) implements DomainEvent {}

  record Worked(String id, int n) implements DomainEvent {}

  record Act(String id, int n) implements Command {}

  record WorkState(SagaStatus status, List<Integer> seen) implements SagaState {}

  record WorkSaga(SagaType sagaType) implements SagaDecider<WorkState> {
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

  enum Stop {
    STEP_BEFORE,
    BEFORE_RECORD,
    AFTER_RECORD,
    STEP_BEHIND,
    BEFORE_CHECKPOINT
  }

  private static PGSimpleDataSource dataSource;
  private static EventStore events;

  private final String run = UUID.randomUUID().toString();
  private final SagaType type = SagaType.of("work-" + run);
  private final PostgresSagaStore rows = new PostgresSagaStore(dataSource, new ObjectMapper());
  private final Set<Integer> failingSteps = ConcurrentHashMap.newKeySet();
  private volatile boolean broken = true;
  private volatile boolean stopBeforeRecord;
  private volatile boolean stopAfterRecord;

  private final FaultInjectingSagaDeadLetterStore deadLetters =
      new FaultInjectingSagaDeadLetterStore(new PostgresSagaDeadLetterStore(dataSource)) {
        @Override
        public void publish(SagaDeadLetterEntry entry) {
          if (stopBeforeRecord) {
            throw new EventStoreException("stopped before the record");
          }
          super.publish(entry);
          if (stopAfterRecord) {
            throw new EventStoreException("stopped after the record");
          }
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

  @BeforeAll
  static void schema() {
    dataSource = new PGSimpleDataSource();
    dataSource.setUrl(PG.getJdbcUrl());
    dataSource.setUser(PG.getUsername());
    dataSource.setPassword(PG.getPassword());
    events =
        new PostgresEventStoreFactory(
                dataSource,
                SimpleEventTypeRegistry.builder()
                    .registerEvent(Opened.class)
                    .registerEvent(Worked.class)
                    .build())
            .create();
  }

  private SagaId saga(String id) {
    return SagaId.of(id + "-" + run);
  }

  private SagaRunner<WorkState> runner(int parallelism) {
    return SagaRunner.<WorkState>builder()
        .decider(new WorkSaga(type))
        .startWhen(event -> event.event() instanceof Opened)
        .extractSagaId(event -> saga(((Opened) event.event()).id()))
        .correlateByEventData(
            (stream, event) -> {
              var worked = (Worked) event;
              if (broken && worked.n() == 2) {
                throw new IllegalStateException("bug in the routing");
              }
              return Optional.of(saga(worked.id()));
            })
        .sagaStore(rows)
        .sagaDeadLetterStore(deadLetters)
        .commandBus(bus)
        .parallelism(parallelism)
        .forwardFence(false) // the bus stores nothing
        .build();
  }

  private EventEnvelope stored(DomainEvent event) {
    var stream =
        StreamId.of(AggregateType.of("work"), AggregateId.of(UUID.randomUUID().toString()));
    var appended =
        events.append(
            stream,
            List.of(
                new EventEnvelope(
                    GlobalOffset.initial(),
                    stream,
                    Version.initial(),
                    EventType.of(event.getClass().getSimpleName()),
                    event,
                    new EventMetadata(
                        EventId.of(UUID.randomUUID().toString()),
                        CommandId.of(UUID.randomUUID().toString()),
                        null,
                        CorrelationId.of(run),
                        null,
                        null,
                        Instant.now()))),
            Version.initial());
    return events
        .readGlobalStream(GlobalOffset.of(appended.globalOffsets().getFirst().value() - 1), 1)
        .getFirst();
  }

  private List<Integer> seen(String id) {
    return rows.load(saga(id), type, WorkState.class).orElseThrow().state().seen();
  }

  private long records() {
    return deadLetters.findAll(1000).stream()
        .filter(entry -> type.equals(entry.sagaType()))
        .count();
  }

  @ParameterizedTest
  @CsvSource({
    "1, STEP_BEFORE, true", "1, STEP_BEFORE, false",
    "1, BEFORE_RECORD, true", "1, BEFORE_RECORD, false",
    "1, AFTER_RECORD, true", "1, AFTER_RECORD, false",
    "1, STEP_BEHIND, true", "1, STEP_BEHIND, false",
    "1, BEFORE_CHECKPOINT, true", "1, BEFORE_CHECKPOINT, false",
    "4, STEP_BEFORE, true", "4, STEP_BEFORE, false",
    "4, BEFORE_RECORD, true", "4, BEFORE_RECORD, false",
    "4, AFTER_RECORD, true", "4, AFTER_RECORD, false",
    "4, STEP_BEHIND, true", "4, STEP_BEHIND, false",
    "4, BEFORE_CHECKPOINT, true", "4, BEFORE_CHECKPOINT, false"
  })
  void anUnroutableEventIsAppliedOrRecordedInOneRow(int parallelism, Stop stop, boolean repaired) {
    var runner = runner(parallelism);
    runner.asEventListener().onEvents(List.of(stored(new Opened("a")), stored(new Opened("b"))));
    var first = stored(new Worked("a", 1));
    var unroutable = stored(new Worked("a", 2));
    var page = List.of(first, unroutable, stored(new Worked("a", 3)), stored(new Worked("b", 4)));
    switch (stop) {
      case STEP_BEFORE -> failingSteps.add(1);
      case BEFORE_RECORD -> stopBeforeRecord = true;
      case AFTER_RECORD -> stopAfterRecord = true;
      case STEP_BEHIND -> failingSteps.add(4);
      case BEFORE_CHECKPOINT -> {}
    }
    var failure = catchThrowable(() -> runner.asEventListener().onEvents(page));
    assertThat(failure == null).isEqualTo(stop == Stop.BEFORE_CHECKPOINT);

    failingSteps.clear();
    stopBeforeRecord = false;
    stopAfterRecord = false;
    broken = !repaired;
    var next = runner(parallelism);
    next.asEventListener().onEvents(page);

    assertThat(seen("a")).isSorted().doesNotHaveDuplicates().contains(1, 3);
    assertThat(seen("b")).containsExactly(4);
    assertThat(records()).isLessThanOrEqualTo(1);
    if (!seen("a").contains(2)) {
      assertThat(records()).as("not applied, so recorded").isEqualTo(1);
      broken = false;
      var replayer =
          SagaDeadLetterReplayer.builder()
              .sagaDeadLetterStore(deadLetters)
              .sagaStore(rows)
              .eventStore(events)
              .sagaRunner(next)
              .build();
      assertThat(replayer.replay(null, unroutable.globalOffset()))
          .isEqualTo(SagaDeadLetterReplayer.ReplayOutcome.REPLAYED);
      assertThat(records()).isZero();
    }
    assertThat(seen("a")).containsExactlyInAnyOrder(1, 2, 3);
  }
}
