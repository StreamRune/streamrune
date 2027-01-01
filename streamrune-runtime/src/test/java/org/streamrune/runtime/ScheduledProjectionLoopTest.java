package org.streamrune.runtime;

import static org.assertj.core.api.Assertions.assertThat;
import static org.streamrune.core.projection.ProjectionDeliveryMode.AT_LEAST_ONCE_IDEMPOTENT;
import static org.streamrune.runtime.ProjectionPathFailedBatchTest.NEVER;
import static org.streamrune.runtime.ProjectionPathFailedBatchTest.awaitHalted;
import static org.streamrune.runtime.ProjectionPathFailedBatchTest.rowHeld;
import static org.streamrune.runtime.ProjectionPathReadTest.healthOf;
import static org.streamrune.runtime.ProjectionPathReadTest.oneByOne;
import static org.streamrune.runtime.ProjectionPathStartAndLeaseTest.sleepsUntilTheNextDay;

import ch.qos.logback.classic.Level;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.streamrune.core.projection.AtomicBatchProcessor;
import org.streamrune.core.projection.ProjectionCommitFencedException;
import org.streamrune.core.projection.ProjectionCommitFencedException.Guard;
import org.streamrune.core.projection.ProjectionEpochRegressionException;
import org.streamrune.core.projection.ProjectionErrorStrategy;
import org.streamrune.core.subscription.SubscriptionLeadership;
import org.streamrune.core.types.ProjectionName;
import org.streamrune.core.types.SubscriptionName;
import org.streamrune.runtime.PathHarness.Op;
import org.streamrune.runtime.ProjectionLoopTest.StaleView;
import org.streamrune.runtime.ProjectionPathFailedBatchTest.ForwardingLeadership;
import org.streamrune.test.InMemoryOffsetStore;
import org.streamrune.test.InMemoryProjectionRepository;

/**
 * The loop of a scheduled projection from fire to fire: which fire it sleeps to, the lease it keeps
 * between two of them, a stop from its own thread, and what one start leaves to the next.
 */
class ScheduledProjectionLoopTest {

  // ---- the fires --------------------------------------------------------------------------------

  /** The cron fires every minute, and the batch takes five of them. */
  @Test
  void theFiresDuringALongRound_areNotMadeUp() throws Exception {
    try (var harness = new PathHarness(Path.SCHEDULED).leased()) {
      harness.onBatch(delivery -> harness.clock.setInstant(Instant.parse("2026-01-02T00:05:10Z")));
      harness.startWith(1);
      harness.awaitThat("the round is over", () -> harness.status().lastFireAt() != null);
      harness.awaitThat("asleep", () -> harness.state().equals("SLEEPING"));
      harness.awaitThat(
          "the fire after the round",
          () -> harness.status().nextFireAt().equals(Instant.parse("2026-01-02T00:06:00Z")));

      assertThat(harness.status().lastFireAt()).isEqualTo("2026-01-02T00:05:10Z");
      assertThat(harness.calls(Op.STAMP)).as("one stamp per fire").hasSize(1);
    }
  }

  /** A fire that finds nothing says 0, whatever the fires before it applied. */
  @Test
  void theBatchesOfAFire_areThoseOfThatFire() throws Exception {
    try (var harness = new PathHarness(Path.SCHEDULED)) {
      harness.startWith(2);
      harness.awaitCheckpoint(2);
      harness.awaitThat(
          "an empty fire",
          () ->
              harness.calls(Op.READ_PAGE).size() >= 4
                  && harness.status().batchesProcessedLastFire() == 0);
    }
  }

  /** The end of the stream is read, and there is nothing to apply. */
  @Test
  void aFailedReadBeforeAnEmptyPage_isOver() throws Exception {
    try (var harness = new PathHarness(Path.SCHEDULED).firesOnce()) {
      harness.eventFaults.failOnce("readGlobalStream");
      harness.startWith(0);
      harness.awaitThat("asleep", () -> sleepsUntilTheNextDay(harness));

      assertThat(harness.calls(Op.READ_PAGE)).hasSize(2);
      assertThat(harness.lastError()).isNull();
    }
  }

  @Test
  void anInterruptWithoutAStop_endsTheRunBetweenTwoFires_andSaysSo() throws Exception {
    try (var harness = new PathHarness(Path.SCHEDULED).leased().firesOnce()) {
      harness.startWith(1);
      harness.awaitThat("asleep", () -> sleepsUntilTheNextDay(harness));

      harness.deliveries().getFirst().thread().interrupt();
      harness.awaitThat("the end", () -> harness.state().equals("STOPPED"));

      assertThat(harness.allCalls(Op.RESIGN)).hasSize(1);
      assertThat(harness.messages(Level.WARN))
          .singleElement()
          .asString()
          .contains("its thread was interrupted");
    }
  }

  // ---- the lease between two fires --------------------------------------------------------------

  /** The checkpoint row is discarded while the runner leads: its epoch is on the new row. */
  @Test
  void aDiscardedCheckpointRow_isStampedAgainAtTheNextFire() throws Exception {
    try (var harness = new PathHarness(Path.SCHEDULED).leased()) {
      harness.startWith(2);
      harness.awaitCheckpoint(2);
      harness.awaitThat("a second fire", () -> harness.calls(Op.STAMP).size() >= 2);

      rows(harness).remove(harness.name);
      int before = harness.calls(Op.STAMP).size();
      harness.awaitThat("two more", () -> harness.calls(Op.STAMP).size() >= before + 2);

      assertThat(harness.calls(Op.TRY_ACQUIRE)).as("it led all the time").hasSize(1);
      assertThat(rows(harness).get(harness.name).toString()).contains("epoch=1");
    }
  }

  /** The checkpoint rows of the store in memory, which has no call that deletes one. */
  @SuppressWarnings("unchecked")
  private static Map<ProjectionName, Object> rows(PathHarness harness) throws Exception {
    var store = PathHarness.class.getDeclaredField("readModel");
    store.setAccessible(true);
    var rows = InMemoryProjectionRepository.class.getDeclaredField("checkpoints");
    rows.setAccessible(true);
    return (Map<ProjectionName, Object>) rows.get(store.get(harness));
  }

  /**
   * One look at the lease throws: before a page, before a commit, after the last page, at the next
   * fire. The leadership of an application may do that.
   */
  @ParameterizedTest
  @ValueSource(ints = {1, 2, 3, 4, 5, 6, 7, 8})
  void aLookAtTheLeaseThatThrowsOnce_endsNothing(int failing) throws Exception {
    try (var harness = new PathHarness(Path.SCHEDULED).leased().bound(10)) {
      var looks = new AtomicInteger();
      harness.scheduled(
          builder -> builder.leadership(new ThrowingLook(harness.leadership, looks, failing)));
      harness.startWith(2);
      harness.awaitThat("the looks", () -> looks.get() >= 12 || harness.state().equals("ERROR"));
      harness.append(1);
      harness.awaitCheckpoint(3);

      assertThat(harness.applied()).isEqualTo(Map.of(1L, 1, 2L, 1, 3L, 1));
      assertThat(harness.messages(Level.ERROR))
          .allMatch(line -> line.contains("failed to read the event store (1 consecutive"));
    }
  }

  static Stream<Arguments> pathsAndStrategies() {
    return Stream.of(Path.CATCH_UP, Path.SCHEDULED)
        .flatMap(
            path ->
                Arrays.stream(ProjectionErrorStrategy.values())
                    .map(strategy -> Arguments.of(path, strategy)));
  }

  /**
   * The projection was not called, so nothing is wrong with the batch: more throws in a row than
   * the bound neither halt the projection nor give the batch up.
   */
  @ParameterizedTest
  @MethodSource("pathsAndStrategies")
  void aLookBeforeTheCommitThatThrows_isNoFailureOfTheBatch(
      Path path, ProjectionErrorStrategy strategy) throws Exception {
    try (var harness = new PathHarness(path).leased().strategy(strategy).bound(3).firesOnce()) {
      var thrown = new AtomicInteger();
      var leadership =
          new ForwardingLeadership(harness.leadership) {
            @Override
            public Optional<Lease> current(SubscriptionName consumerName) {
              // The first look after each read of a page is the one before the commit.
              if (thrown.get() < 5 && harness.calls(Op.READ_PAGE).size() > thrown.get()) {
                thrown.incrementAndGet();
                throw new IllegalStateException("the leases are away");
              }
              return super.current(consumerName);
            }
          };
      harness
          .scheduled(builder -> builder.leadership(leadership))
          .continuous(builder -> builder.leadership(leadership));
      harness.startWith(1);
      harness.awaitThat(
          "applied, or halted", () -> harness.checkpoint() == 1 || harness.state().equals("ERROR"));

      assertThat(thrown).hasValue(5);
      assertThat(harness.applied()).isEqualTo(Map.of(1L, 1));
      assertThat(harness.deadLetterEntries()).isEmpty();
      assertThat(harness.messages(Level.ERROR)).isEmpty();
      assertThat(harness.messages(Level.WARN))
          .hasSize(5)
          .allMatch(line -> line.contains("could not look at its lease before a batch"));
      harness.awaitThat("a healthy entry", () -> healthOf(harness).errorCount() == 0);
    }
  }

  /** The third look is the one before the batch is given up. */
  @ParameterizedTest
  @EnumSource(
      value = Path.class,
      names = {"CATCH_UP", "SCHEDULED"})
  void aLookBeforeAGiveUpThatThrows_isFollowedByAnotherTry(Path path) throws Exception {
    try (var harness =
        new PathHarness(path).leased().strategy(ProjectionErrorStrategy.SKIP).firesOnce()) {
      var leadership = new ThrowingLook(harness.leadership, new AtomicInteger(), 3);
      harness
          .scheduled(builder -> builder.leadership(leadership))
          .continuous(builder -> builder.leadership(leadership));
      harness.onBatch(
          delivery -> {
            throw new IllegalStateException("a bug");
          });
      harness.startWith(1);
      harness.awaitCheckpoint(1);

      assertThat(harness.deliveries()).hasSize(2);
      assertThat(harness.messages(Level.WARN))
          .filteredOn(
              line -> line.contains("could not look at its lease before it gives a batch up"))
          .singleElement()
          .asString()
          .contains("a bug");
    }
  }

  /** Before the first page, and after the empty one. */
  @ParameterizedTest
  @ValueSource(ints = {1, 4})
  void aLookThatThrowsInACatchUp_endsNothing(int failing) throws Exception {
    try (var harness = new PathHarness(Path.CATCH_UP).leased()) {
      harness.continuous(
          builder ->
              builder.leadership(
                  new ThrowingLook(harness.leadership, new AtomicInteger(), failing)));
      harness.startWith(1);
      harness.awaitThat("live", () -> harness.state().equals("LIVE"));

      assertThat(harness.checkpoint()).isEqualTo(1);
      assertThat(harness.lastError()).isNull();
    }
  }

  /** Throws at one look at the lease, counted without the ones of the test's own thread. */
  private static final class ThrowingLook extends ForwardingLeadership {
    private final Thread test = Thread.currentThread();
    private final AtomicInteger looks;
    private final int failing;

    ThrowingLook(SubscriptionLeadership delegate, AtomicInteger looks, int failing) {
      super(delegate);
      this.looks = looks;
      this.failing = failing;
    }

    @Override
    public Optional<Lease> current(SubscriptionName consumerName) {
      if (Thread.currentThread() != test && looks.incrementAndGet() == failing) {
        throw new IllegalStateException("the leases are away");
      }
      return super.current(consumerName);
    }
  }

  /**
   * The process stalled in its sleep, and another instance has led since: the cron fires before the
   * own view of the lease says so. An ordinary failover, not a checkpoint ahead of the leases.
   */
  @Test
  void aLeaderThatWasSupersededInItsSleep_standsBy() throws Exception {
    var leadership = new StaleView();
    try (var harness = new PathHarness(Path.SCHEDULED).leased()) {
      leadership.follow(harness.leadership);
      harness.scheduled(builder -> builder.leadership(leadership));
      harness.onStamp(
          epoch -> {
            if (harness.calls(Op.STAMP).size() == 2) {
              leadership.takenByAnother = true;
              throw new ProjectionEpochRegressionException(harness.name, epoch, 2);
            }
          });
      harness.startWith(1);
      harness.awaitThat("three refusals", () -> leadership.refusals.get() >= 3);

      harness.awaitThat("asleep", () -> harness.state().equals("SLEEPING"));
      assertThat(harness.calls(Op.STAMP)).hasSize(2);
      assertThat(harness.messages(Level.ERROR)).isEmpty();
      assertThat(harness.messages(Level.INFO))
          .filteredOn(line -> line.contains("is STANDBY"))
          .hasSize(1);
    }
  }

  /** The leases were cleared between two fires: the leadership itself hands out the old epoch. */
  @Test
  void aCheckpointAheadOfTheLeases_endsTheRunAtTheNextFire() throws Exception {
    try (var harness = new PathHarness(Path.SCHEDULED).leased()) {
      harness.onStamp(
          epoch -> {
            if (harness.calls(Op.STAMP).size() >= 2) {
              throw new ProjectionEpochRegressionException(harness.name, epoch, 5);
            }
          });
      harness.startWith(1);
      awaitHalted(harness);

      // The first look goes by the own view, the second one by the answer of the leadership.
      assertThat(harness.calls(Op.STAMP)).hasSize(3);
      assertThat(harness.messages(Level.ERROR))
          .singleElement()
          .asString()
          .contains("cannot arm its epoch fence");
    }
  }

  /** The own view still shows the lease at the next fire. */
  @Test
  void aLeaderWhoseCommitIsFenced_asksForTheLeaseAtTheNextFire() throws Exception {
    var leadership = new StaleView();
    try (var harness = new PathHarness(Path.SCHEDULED).leased()) {
      leadership.follow(harness.leadership);
      harness.scheduled(builder -> builder.leadership(leadership));
      harness.onCommit(
          (commit, store) -> {
            if (commit.number() == 1) {
              leadership.takenByAnother = true;
              throw new ProjectionCommitFencedException(Guard.EPOCH_FENCE, "scripted");
            }
            store.run();
          });
      harness.startWith(2);
      harness.awaitThat("three refusals", () -> leadership.refusals.get() >= 3);
      assertThat(harness.calls(Op.STAMP)).hasSize(1);
      assertThat(harness.calls(Op.COMMIT)).hasSize(1);

      leadership.takenByAnother = false;
      harness.awaitCheckpoint(2);
      assertThat(harness.applied()).isEqualTo(Map.of(1L, 1, 2L, 1));
    }
  }

  /** The wait for the next stamp is the wait of a leader. */
  @Test
  void aLeaseLostWhileAFailedStampWaits_leavesTheFire() throws Exception {
    try (var harness = new PathHarness(Path.SCHEDULED).leased().firesOnce().backoff(NEVER)) {
      harness.onStamp(
          epoch -> {
            throw new IllegalStateException("the store is away");
          });
      harness.startWith(1);
      harness.awaitThat("the failure", () -> "the store is away".equals(harness.lastError()));
      harness.awaitThat("in its fire", () -> harness.state().equals("RUNNING"));

      harness.leadership.revoke();
      harness.awaitThat("asleep", () -> sleepsUntilTheNextDay(harness));

      assertThat(harness.calls(Op.STAMP)).hasSize(1);
      assertThat(harness.calls(Op.READ_PAGE)).isEmpty();
      assertThat(harness.status().lastFireAt()).as("nothing was read").isNull();
      assertThat(harness.lastError()).isNull();
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void aStopWhileTheStampWaits_endsTheRun(boolean held) throws Exception {
    try (var harness = new PathHarness(Path.SCHEDULED).leased().backoff(NEVER)) {
      harness.onStamp(
          epoch -> {
            throw held ? rowHeld() : new IllegalStateException("the store is away");
          });
      harness.startWith(1);
      harness.awaitThat("in its fire", () -> harness.state().equals("RUNNING"));

      harness.stop();

      assertThat(harness.state()).isEqualTo("STOPPED");
      assertThat(harness.allCalls(Op.RESIGN)).hasSize(1);
      assertThat(harness.calls(Op.STAMP)).hasSize(1);
      assertThat(harness.checkpoint()).isZero();
    }
  }

  /** Once while the lease is away, however often the cron fires, and again the next time. */
  @Test
  void eachStandby_isOneLine() throws Exception {
    try (var harness = new PathHarness(Path.SCHEDULED).leased()) {
      harness.leadership.deny();
      harness.startWith(0);
      awaitRefusals(harness, 3);
      harness.leadership.grant();
      harness.awaitThat("leading", () -> !harness.calls(Op.STAMP).isEmpty());
      long refusals = refusals(harness);
      harness.leadership.revoke();
      awaitRefusals(harness, refusals + 3);
      harness.stop();

      assertThat(harness.messages(Level.INFO))
          .filteredOn(line -> line.contains("is STANDBY"))
          .hasSize(2);
    }
  }

  private static void awaitRefusals(PathHarness harness, long refusals) {
    harness.awaitThat(refusals + " refusals", () -> refusals(harness) >= refusals);
  }

  private static long refusals(PathHarness harness) {
    return harness.calls(Op.TRY_ACQUIRE).stream().filter(call -> call.epoch() == 0).count();
  }

  // ---- from one start to the next ---------------------------------------------------------------

  @Test
  void theStatusAfterARestart_isTheOneBefore_untilARoundEnds() throws Exception {
    try (var harness = oneByOne(Path.SCHEDULED).bound(1).firesOnce()) {
      harness.onBatch(
          delivery -> {
            if (delivery.number() == 3) {
              throw new IllegalStateException("a bug");
            }
          });
      harness.startWith(3);
      awaitHalted(harness);
      harness.awaitThat("the end of the round", () -> harness.status().lastFireAt() != null);
      assertThat(harness.status().batchesProcessedLastFire()).isEqualTo(2);
      harness.stop();

      var seen = new AtomicReference<ScheduledProjectionStatus>();
      harness.onRead((after, atMost) -> seen.compareAndSet(null, harness.status()));
      harness.startTheSameScheduledRunner();
      harness.awaitThat("the restart", () -> sleepsUntilTheNextDay(harness));

      assertThat(seen.get().state()).isEqualTo(ScheduledProjectionState.RUNNING);
      assertThat(seen.get().lastFireAt()).isEqualTo("2026-01-02T00:00:00Z");
      assertThat(seen.get().batchesProcessedLastFire()).isEqualTo(2);
      assertThat(seen.get().lastError()).isEqualTo("a bug");
      assertThat(harness.status().batchesProcessedLastFire()).isEqualTo(1);
      assertThat(harness.lastError()).isNull();
      assertThat(healthOf(harness).errorCount()).isZero();
    }
  }

  /** An {@link Error} is no end of a round. */
  @Test
  void aRoundThatAnErrorEnds_isNotTheLastFire() throws Exception {
    try (var harness = new PathHarness(Path.SCHEDULED).firesOnce()) {
      harness.onBatch(
          delivery -> {
            throw new AssertionError("broken");
          });
      harness.startWith(1);
      awaitHalted(harness);

      assertThat(harness.status().lastFireAt()).isNull();
    }
  }

  // ---- several projections, and a stop from one of them -----------------------------------------

  @Test
  void aProjectionThatHalts_leavesTheOthersOfTheRunnerAlone() throws Exception {
    var broken = ProjectionName.of("broken");
    var sound = ProjectionName.of("sound");
    var offsets = new InMemoryOffsetStore();
    try (var harness = new PathHarness(Path.POLLING);
        var runner =
            builder(harness, offsets)
                .maxTransientRetries(2)
                .register(
                    broken,
                    batch -> {
                      throw new IllegalStateException("a bug");
                    },
                    "* * * * * *",
                    AT_LEAST_ONCE_IDEMPOTENT)
                .register(sound, batch -> {}, "* * * * * *", AT_LEAST_ONCE_IDEMPOTENT)
                .build()) {
      harness.append(1);
      runner.start();
      harness.awaitThat(
          "the halt", () -> runner.status().get(broken).state() == ScheduledProjectionState.ERROR);
      harness.append(1);
      harness.awaitThat("the other one", () -> offsets.getLastOffset(sound).value() == 2);

      assertThat(runner.status().get(sound).lastError()).isNull();
      assertThat(offsets.getLastOffset(broken).value()).isZero();
    }
  }

  /**
   * The thread that would have to end cannot wait for itself: the stop gives its wait up, and the
   * batch it came from is committed. The other projection has ended by then.
   */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  @Timeout(30)
  void aStopFromTheProjection_endsTheRunAfterTheBatch(boolean close) throws Exception {
    var stopping = ProjectionName.of("stopping");
    var other = ProjectionName.of("other");
    var offsets = new InMemoryOffsetStore();
    var runner = new AtomicReference<ScheduledProjectionRunner>();
    var once = new AtomicBoolean(true);
    try (var harness = new PathHarness(Path.POLLING)) {
      runner.set(
          builder(harness, offsets)
              .stopTimeoutMs(50)
              .batchSize(1)
              .register(
                  stopping,
                  batch -> {
                    if (once.getAndSet(false)) {
                      if (close) {
                        runner.get().close();
                      } else {
                        runner.get().stop();
                      }
                    }
                  },
                  "* * * * * *",
                  AT_LEAST_ONCE_IDEMPOTENT)
              .register(other, batch -> {}, "0 0 0 1 1 *", AT_LEAST_ONCE_IDEMPOTENT)
              .build());
      harness.append(2);
      runner.get().start();
      harness.awaitThat(
          "the end",
          () ->
              runner.get().status().values().stream()
                  .allMatch(status -> status.state() == ScheduledProjectionState.STOPPED));
      assertThat(offsets.getLastOffset(stopping).value()).isEqualTo(1);

      // A stop from outside finds the thread gone, and the runner can start again.
      runner.get().stop();
      runner.get().start();
      harness.awaitThat("the rest", () -> offsets.getLastOffset(stopping).value() == 2);
    } finally {
      runner.get().stop();
    }
  }

  private static ScheduledProjectionRunner.Builder builder(
      PathHarness harness, InMemoryOffsetStore offsets) {
    return ScheduledProjectionRunner.builder()
        .eventStore(harness.events)
        .offsetStore(offsets)
        .atomicProcessor(AtomicBatchProcessor.nonAtomicAtLeastOnce())
        .healthContributor(harness.health())
        .drainRetryBackoff(Duration.ofMillis(1), Duration.ofMillis(1));
  }
}
