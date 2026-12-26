package org.streamrune.runtime;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import org.junit.jupiter.api.Test;
import org.streamrune.core.Command;
import org.streamrune.core.CommandBus;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.saga.LoadedSaga;
import org.streamrune.core.saga.SagaCommand;
import org.streamrune.core.saga.SagaDecider;
import org.streamrune.core.saga.SagaId;
import org.streamrune.core.saga.SagaState;
import org.streamrune.core.saga.SagaStateSerializationException;
import org.streamrune.core.saga.SagaStatus;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.IdempotencyKey;
import org.streamrune.core.types.SagaType;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.Version;
import org.streamrune.test.InMemorySagaDeadLetterStore;
import org.streamrune.test.InMemorySagaStore;
import org.streamrune.test.MutableClock;

/**
 * Sagas whose stored state the running release cannot read, in front of sagas it can: the timeout
 * runner and the compensation-retry sweeper read past them, load a bounded number of them per
 * cycle, act on each once it is readable, and show them in the log and the health check.
 */
class UnreadableSagasTest {

  private static final SagaType TYPE = SagaType.of("order");
  private static final int BATCH = 4;

  /** The loads one cycle may spend on unreadable sagas: a batch again, and the new ones. */
  private static final int LOADS_PER_CYCLE =
      BATCH + UnreadableSagas.NEW_BATCHES_PER_CYCLE * BATCH + 3 * BATCH;

  record OrderState(SagaStatus status) implements SagaState {}

  record Cancel(String id) implements Command {}

  static final class OrderSaga implements SagaDecider<OrderState> {
    @Override
    public SagaType sagaType() {
      return TYPE;
    }

    @Override
    public Class<OrderState> stateType() {
      return OrderState.class;
    }

    @Override
    public OrderState initialState(SagaId sagaId) {
      return new OrderState(SagaStatus.STARTED);
    }

    @Override
    public OrderState evolve(OrderState state, EventEnvelope event) {
      return state;
    }

    @Override
    public List<SagaCommand> handle(OrderState state, EventEnvelope event) {
      return List.of();
    }

    @Override
    public List<SagaCommand> compensate(
        OrderState state, Throwable failure, SagaCommand failedCommand) {
      return List.of(SagaCommand.of(new Cancel("1"), AggregateId.of("1")));
    }

    @Override
    public Optional<Duration> timeout() {
      return Optional.of(Duration.ofHours(1));
    }
  }

  private static final CommandBus ACCEPTING_BUS =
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
          return new CommandResult(
              List.of(),
              StreamId.of(AggregateType.of("order"), AggregateId.of("1")),
              Version.initial(),
              List.of());
        }
      };

  private final MutableClock clock = MutableClock.startingAt(Instant.parse("2026-01-01T00:00:00Z"));
  private final InMemorySagaStore rows = new InMemorySagaStore(clock);
  private final Set<SagaId> unreadable = ConcurrentHashMap.newKeySet();
  private final AtomicInteger failedLoads = new AtomicInteger();
  private Supplier<Throwable> cause = () -> new IOException("no enum constant PICKUP");

  private final ForwardingSagaStore store =
      new ForwardingSagaStore(rows) {
        @Override
        public <S extends SagaState> Optional<LoadedSaga<S>> load(
            SagaId sagaId, SagaType sagaType, Class<S> stateType) {
          if (unreadable.contains(sagaId)) {
            failedLoads.incrementAndGet();
            throw new SagaStateSerializationException("cannot read the state", sagaId, cause.get());
          }
          return super.load(sagaId, sagaType, stateType);
        }
      };

  private final SagaTimeoutRunner<OrderState> timeouts =
      SagaTimeoutRunner.<OrderState>builder()
          .decider(new OrderSaga())
          .sagaStore(store)
          .commandBus(ACCEPTING_BUS)
          .stepLock(new SagaStepLock())
          .batchSize(BATCH)
          .clock(clock)
          .build();

  private final SagaCompensationRetrySweeper<OrderState> sweeper =
      SagaCompensationRetrySweeper.<OrderState>builder()
          .sagaRunner(
              SagaRunner.<OrderState>builder()
                  .decider(new OrderSaga())
                  .startWhen(event -> false)
                  .extractSagaId(event -> SagaId.of("none"))
                  .sagaStore(store)
                  .sagaDeadLetterStore(new InMemorySagaDeadLetterStore(rows))
                  .commandBus(ACCEPTING_BUS)
                  .clock(clock)
                  .forwardFence(false) // the bus stores nothing
                  .build())
          .sagaStore(store)
          .retryInterval(Duration.ofMinutes(1))
          .giveUpAfter(Duration.ofHours(1))
          .batchSize(BATCH)
          .clock(clock)
          .build();

  private List<SagaId> sagas(String name, int count, SagaStatus status) {
    List<SagaId> ids = new ArrayList<>();
    for (int i = 0; i < count; i++) {
      var id = SagaId.of(name + "-" + i);
      rows.create(id, TYPE, new OrderState(status), status);
      clock.advance(Duration.ofMillis(1));
      ids.add(id);
    }
    return ids;
  }

  private List<SagaId> unreadableSagas(int count, SagaStatus status) {
    return unreadableSagas("unreadable-" + status, count, status);
  }

  private List<SagaId> unreadableSagas(String name, int count, SagaStatus status) {
    var ids = sagas(name, count, status);
    unreadable.addAll(ids);
    return ids;
  }

  private SagaStatus status(SagaId id) {
    return rows.load(id, TYPE, OrderState.class).orElseThrow().status();
  }

  private long compensated(List<SagaId> ids) {
    return ids.stream().filter(id -> status(id) == SagaStatus.COMPENSATED).count();
  }

  /** Runs cycles and checks that none of them loads more unreadable sagas than its bound. */
  private void cycles(int count, Runnable cycle) {
    for (int i = 0; i < count; i++) {
      failedLoads.set(0);
      cycle.run();
      assertThat(failedLoads)
          .as("unreadable loads of cycle " + i)
          .hasValueLessThan(LOADS_PER_CYCLE);
    }
  }

  @Test
  void deadlinesBehindManyBatchesOfUnreadableSagasAreActedOn() {
    var broken = unreadableSagas(25 * BATCH, SagaStatus.RUNNING);
    var overdue = sagas("readable", 5 * BATCH, SagaStatus.RUNNING);
    var stuck = sagas("stuck", 2 * BATCH, SagaStatus.COMPENSATING);
    clock.advance(Duration.ofHours(2));

    cycles(1, timeouts::pollOnce);
    assertThat(compensated(stuck)).as("the other population goes on at once").isEqualTo(2 * BATCH);

    cycles(4, timeouts::pollOnce);

    assertThat(compensated(overdue)).isEqualTo(overdue.size());
    assertThat(broken).allSatisfy(id -> assertThat(status(id)).isEqualTo(SagaStatus.RUNNING));
    assertThat(timeouts.unreadableSagas()).isEqualTo(broken.size());
    failedLoads.set(0);
    timeouts.pollOnce();
    assertThat(failedLoads).as("a poll loads one batch of the known ones").hasValue(BATCH);
  }

  @Test
  void compensationsBehindManyBatchesOfUnreadableSagasAreRetried() {
    var broken = unreadableSagas(25 * BATCH, SagaStatus.COMPENSATING);
    var stuck = sagas("readable", 5 * BATCH, SagaStatus.COMPENSATING);
    clock.advance(Duration.ofMinutes(2));

    cycles(5, sweeper::sweepOnce);

    assertThat(compensated(stuck)).isEqualTo(stuck.size());
    assertThat(broken).allSatisfy(id -> assertThat(status(id)).isEqualTo(SagaStatus.COMPENSATING));
    assertThat(sweeper.unreadableSagas()).isEqualTo(broken.size());
  }

  @Test
  void aSagaThatBecomesReadableIsActedOnWithinARoundOfTheKnownOnes() {
    var broken = unreadableSagas(5 * BATCH, SagaStatus.RUNNING);
    clock.advance(Duration.ofHours(2));
    cycles(2, timeouts::pollOnce);
    assertThat(timeouts.unreadableSagas()).isEqualTo(broken.size());

    unreadable.clear();
    cycles(6, timeouts::pollOnce);

    assertThat(compensated(broken)).isEqualTo(broken.size());
    assertThat(timeouts.unreadableSagas()).isZero();
  }

  @Test
  void anUnreadableCompensationIsNotGivenUp_andIsRetriedOnceReadable() {
    var broken = unreadableSagas(1, SagaStatus.COMPENSATING).getFirst();
    for (int i = 0; i < 5; i++) {
      clock.advance(Duration.ofMinutes(30));
      sweeper.sweepOnce();
    }
    assertThat(status(broken)).as("past the give-up horizon").isEqualTo(SagaStatus.COMPENSATING);

    unreadable.clear();
    sweeper.sweepOnce();

    assertThat(status(broken)).isEqualTo(SagaStatus.COMPENSATED);
    assertThat(sweeper.unreadableSagas()).isZero();
  }

  @Test
  void aSagaAnotherWriterEndedIsForgotten() {
    var broken = unreadableSagas(2, SagaStatus.RUNNING);
    clock.advance(Duration.ofHours(2));
    timeouts.pollOnce();
    assertThat(timeouts.unreadableSagas()).isEqualTo(2);

    rows.delete(broken.getFirst(), TYPE);
    timeouts.pollOnce();

    assertThat(timeouts.unreadableSagas()).isEqualTo(1);
  }

  @Test
  void beyondTheBoundLoadsAndLogLinesStayBounded_andReadableSagasGoOn() {
    var early = sagas("early", BATCH, SagaStatus.RUNNING);
    unreadableSagas(UnreadableSagas.MAX_REMEMBERED + 3 * BATCH, SagaStatus.RUNNING);
    var among = sagas("among", BATCH, SagaStatus.RUNNING);
    var stuck = sagas("stuck", BATCH, SagaStatus.COMPENSATING);
    clock.advance(Duration.ofHours(2));

    try (var perSaga = new CapturedLog(SagaTimeoutRunner.class);
        var log = new CapturedLog(UnreadableSagas.class)) {
      cycles(UnreadableSagas.MAX_REMEMBERED / (10 * BATCH) + 5, timeouts::pollOnce);

      assertThat(perSaga.warnings()).as("no line per saga").isEmpty();
      assertThat(log.warnings()).hasSize(1);
    }
    assertThat(timeouts.unreadableSagas()).isEqualTo(UnreadableSagas.MAX_REMEMBERED);
    assertThat(compensated(early)).isEqualTo(BATCH);
    assertThat(compensated(stuck)).isEqualTo(BATCH);
    assertThat(compensated(among)).as("due after more than the bound").isEqualTo(BATCH);
  }

  @Test
  void compensationsBeyondTheBoundStayBounded() {
    var early = sagas("early", BATCH, SagaStatus.COMPENSATING);
    unreadableSagas(UnreadableSagas.MAX_REMEMBERED + 3 * BATCH, SagaStatus.COMPENSATING);
    clock.advance(Duration.ofMinutes(2));

    try (var perSaga = new CapturedLog(SagaCompensationRetrySweeper.class)) {
      cycles(UnreadableSagas.MAX_REMEMBERED / (10 * BATCH) + 5, sweeper::sweepOnce);

      assertThat(perSaga.warnings()).as("no line per saga").isEmpty();
    }
    assertThat(sweeper.unreadableSagas()).isEqualTo(UnreadableSagas.MAX_REMEMBERED);
    assertThat(compensated(early)).isEqualTo(BATCH);
  }

  @Test
  void anOutageIsNotAmplifiedWhileSagasAreRemembered() {
    unreadableSagas(20 * BATCH, SagaStatus.RUNNING);
    clock.advance(Duration.ofHours(2));
    cycles(3, timeouts::pollOnce);
    unreadableSagas("late", 20 * BATCH, SagaStatus.RUNNING);
    clock.advance(Duration.ofHours(2));
    cause = () -> new SQLException("the key store is down", "08006");

    failedLoads.set(0);
    timeouts.pollOnce();

    assertThat(failedLoads).as("one batch, as without remembered sagas").hasValue(BATCH);
  }

  /** A key store that does not answer is an outage of every saga, not a property of a few. */
  @Test
  void aFailureThatCanPassMakesNoSagaUnreadable() {
    cause = () -> new SQLException("the key store is down", "08006");
    var overdue = unreadableSagas(1, SagaStatus.RUNNING);
    clock.advance(Duration.ofHours(2));

    timeouts.pollOnce();
    assertThat(timeouts.unreadableSagas()).isZero();

    unreadable.clear();
    timeouts.pollOnce();
    assertThat(compensated(overdue)).isEqualTo(1);
  }

  @Test
  void unreadableSagasShowInTheLogAndInTheHealthCheck() {
    unreadableSagas(3, SagaStatus.RUNNING);
    unreadableSagas(2, SagaStatus.COMPENSATING);
    clock.advance(Duration.ofMinutes(2));
    var health = new BackgroundRelayHealthContributor();
    health.registerSagaCompensationRetrySweeper(sweeper);

    try (var log = new CapturedLog(UnreadableSagas.class)) {
      sweeper.sweepOnce();
      sweeper.sweepOnce();

      assertThat(log.warnings())
          .as("one line, not one per saga and cycle")
          .singleElement()
          .asString()
          .contains("2 saga(s) of type order cannot be read by this release")
          .contains("their compensations are not retried")
          .contains("of saga unreadable-COMPENSATING-");
    }
    sweeper.start();
    try {
      var component = health.components().getFirst();
      assertThat(component.status()).isEqualTo(BackgroundRelayHealthContributor.Status.DEGRADED);
      assertThat(component.details()).containsEntry("unreadableSagas", "2");
    } finally {
      sweeper.close();
    }

    health.registerSagaTimeoutRunner(timeouts);
    clock.advance(Duration.ofHours(2));
    timeouts.pollOnce();
    timeouts.start();
    try {
      var component = health.components().getLast();
      assertThat(component.status()).isEqualTo(BackgroundRelayHealthContributor.Status.DEGRADED);
      assertThat(component.details()).containsEntry("unreadableSagas", "5");
    } finally {
      timeouts.close();
    }
  }
}
