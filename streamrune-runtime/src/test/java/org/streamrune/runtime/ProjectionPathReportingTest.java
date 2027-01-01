package org.streamrune.runtime;

import static org.assertj.core.api.Assertions.assertThat;
import static org.streamrune.runtime.ProjectionPathReadTest.afterTheFirstBatch;
import static org.streamrune.runtime.ProjectionPathReadTest.awaitTheTerminalMark;
import static org.streamrune.runtime.ProjectionPathReadTest.healthOf;
import static org.streamrune.runtime.ProjectionPathReadTest.oneByOne;
import static org.streamrune.runtime.ProjectionPathStartAndLeaseTest.sleepsUntilTheNextDay;

import ch.qos.logback.classic.Level;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.streamrune.core.StreamRuneMetrics;
import org.streamrune.core.projection.AtomicBatchProcessor;
import org.streamrune.core.projection.ProjectionDeliveryMode;
import org.streamrune.core.projection.ProjectionErrorStrategy;
import org.streamrune.core.subscription.LeaseRole;
import org.streamrune.core.subscription.SubscriptionHealth;
import org.streamrune.core.subscription.SubscriptionHealth.Status;
import org.streamrune.core.subscription.SubscriptionLifecycleState;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.ProjectionName;
import org.streamrune.core.types.SubscriptionName;
import org.streamrune.runtime.PathHarness.Call;
import org.streamrune.runtime.PathHarness.Op;
import org.streamrune.test.InMemoryOffsetStore;
import org.streamrune.test.MutableClock;

/**
 * What a projection runner reports about itself, on every path: its state, its health entry, its
 * metrics and the call of the application's error handler.
 *
 * <p>Where the paths differ, the expected value is a {@code switch} over them. The polling runner
 * reports metrics only.
 */
class ProjectionPathReportingTest {

  private static final Duration HOUR = Duration.ofHours(1);

  // ---- the health entry -------------------------------------------------------------------------

  /** The other instance leads: nothing is wrong here, and the lag is the one of the projection. */
  @ParameterizedTest
  @EnumSource(
      value = Path.class,
      names = {"CATCH_UP", "SCHEDULED"})
  void theHealthEntryOfAStandby(Path path) throws Exception {
    try (var harness = new PathHarness(path).leased().pollingInterval(HOUR).firesOnce()) {
      harness.leadership.deny();
      harness.startWith(2);
      harness.awaitThat("asked for the lease", () -> harness.leadership.attempts() == 1);
      harness.awaitThat(
          "standing by",
          () ->
              path == Path.CATCH_UP
                  ? harness.state().equals("STANDBY")
                  : sleepsUntilTheNextDay(harness));

      assertThat(healthOf(harness))
          .isEqualTo(
              entry(harness, SubscriptionLifecycleState.RUNNING, 2, 0, LeaseRole.STANDBY, null));
    }
  }

  /**
   * Before its first fire a scheduled runner has not asked for the lease: it reads as a standby.
   */
  @Test
  void theHealthEntryBeforeTheFirstFire() throws Exception {
    try (var harness =
        new PathHarness(Path.SCHEDULED)
            .leased()
            .firesOnce()
            .scheduled(
                builder ->
                    builder.clock(
                        MutableClock.startingAt(Instant.parse("2026-01-01T12:00:00Z"))))) {
      harness.startWith(2);
      harness.awaitThat("asleep", () -> harness.status().nextFireAt() != null);

      assertThat(harness.state()).isEqualTo("SLEEPING");
      assertThat(healthOf(harness))
          .isEqualTo(
              entry(harness, SubscriptionLifecycleState.RUNNING, 2, 0, LeaseRole.STANDBY, null));
    }
  }

  @ParameterizedTest
  @EnumSource(
      value = Path.class,
      names = {"CATCH_UP", "LIVE", "SCHEDULED"})
  void theHealthEntryDuringABatch_andAfterIt(Path path) throws Exception {
    try (var harness = new PathHarness(path).leased().firesOnce().pollingInterval(HOUR)) {
      var inFlight = new CountDownLatch(1);
      var release = new CountDownLatch(1);
      harness.onBatch(
          delivery -> {
            inFlight.countDown();
            awaitQuietly(release);
          });
      harness.startWith(2);
      inFlight.await();

      assertThat(healthOf(harness))
          .isEqualTo(
              entry(harness, SubscriptionLifecycleState.RUNNING, 2, 0, LeaseRole.LEADING, 0L));
      release.countDown();
      harness.awaitCheckpoint(2);

      harness.awaitThat(
          "at rest",
          () ->
              path == Path.SCHEDULED
                  ? sleepsUntilTheNextDay(harness)
                  : harness.state().equals("LIVE"));
      assertThat(healthOf(harness))
          .isEqualTo(
              entry(harness, SubscriptionLifecycleState.RUNNING, 0, 0, LeaseRole.LEADING, 0L));

      harness.stop();
      harness.awaitEnd();
      assertThat(harness.health().health()).as("a runner that was stopped").isEmpty();
    }
  }

  @ParameterizedTest
  @EnumSource(
      value = Path.class,
      names = {"CATCH_UP", "LIVE", "SCHEDULED"})
  void theHealthEntryWithoutALease(Path path) throws Exception {
    try (var harness = new PathHarness(path).firesOnce().pollingInterval(HOUR)) {
      var roles = new CopyOnWriteArrayList<LeaseRole>();
      harness.onBatch(delivery -> roles.add(healthOf(harness).role()));
      harness.startWith(2);
      harness.awaitCheckpoint(2);

      assertThat(roles).containsExactly(LeaseRole.UNGATED);
      assertThat(healthOf(harness).role()).isEqualTo(LeaseRole.UNGATED);
    }
  }

  /** Looked at in the wait after the failure, then after the batch that succeeded. */
  @ParameterizedTest
  @EnumSource(
      value = Path.class,
      names = {"CATCH_UP", "LIVE", "SCHEDULED"})
  void theHealthEntryAfterAFailedBatch(Path path) throws Exception {
    try (var harness = oneByOne(path).leased().firesOnce().bound(50)) {
      var before = new CopyOnWriteArrayList<Integer>();
      harness.onBatch(
          delivery -> {
            before.add(healthOf(harness).errorCount());
            if (delivery.number() <= 2) {
              throw new IllegalStateException("the batch fails");
            }
          });
      harness.startWith(2);
      harness.awaitCheckpoint(2);

      // Counted per try; the batch that succeeds ends the count.
      assertThat(before).containsExactly(0, 1, 2, 0);
      assertThat(healthOf(harness).errorCount()).isZero();
    }
  }

  @ParameterizedTest
  @EnumSource(
      value = Path.class,
      names = {"CATCH_UP", "LIVE", "SCHEDULED"})
  void theHealthEntryWhileAFailedBatchWaits_andOnceItHasHalted(Path path) throws Exception {
    try (var harness =
        new PathHarness(path).leased().firesOnce().backoff(HOUR).pollingInterval(HOUR)) {
      harness.onBatch(
          delivery -> {
            throw new IllegalStateException("the batch fails");
          });
      harness.startWith(2);
      harness.awaitThat("the failure", () -> !harness.messages(Level.WARN).isEmpty());

      SubscriptionHealth waiting = healthOf(harness);
      assertThat(waiting.status()).isEqualTo(Status.DEGRADED);
      assertThat(waiting.errorCount()).isEqualTo(1);
      assertThat(waiting.reason()).isEqualTo("1 failed deliveries or reads in a row");
    }
    try (var harness = new PathHarness(path).leased().firesOnce().bound(1).pollingInterval(HOUR)) {
      harness.onBatch(
          delivery -> {
            throw new IllegalStateException("the batch fails");
          });
      harness.startWith(2);
      harness.awaitEnd();

      assertThat(harness.state()).isEqualTo("ERROR");
      assertThat(harness.lastError()).isEqualTo("the batch fails");
      awaitTheTerminalMark(harness);
      SubscriptionHealth halted = healthOf(harness);
      assertThat(halted.state())
          .isEqualTo(
              switch (path) {
                case CATCH_UP, LIVE -> SubscriptionLifecycleState.STOPPED;
                // An entry that is DOWN and reads as running.
                default -> SubscriptionLifecycleState.RUNNING;
              });
      assertThat(halted.errorCount()).isEqualTo(1);
      assertThat(halted.lag()).isEqualTo(2);
      assertThat(halted.role()).isEqualTo(LeaseRole.STANDBY);
    }
  }

  // ---- the state --------------------------------------------------------------------------------

  @Test
  void theStatesOfAContinuousRunner() throws Exception {
    try (var harness = new PathHarness(Path.CATCH_UP).leased()) {
      harness.leadership.deny();
      harness.startWith(2);
      harness.awaitThat("a second try", () -> harness.leadership.attempts() >= 2);
      harness.leadership.grant();
      harness.awaitThat("live", () -> harness.state().equals("LIVE"));
      harness.stop();

      assertThat(statesAt(harness, Op.TRY_ACQUIRE).getFirst()).isEqualTo("PENDING");
      assertThat(statesAt(harness, Op.TRY_ACQUIRE).stream().skip(1)).containsOnly("STANDBY");
      assertThat(statesAt(harness, Op.STAMP)).containsExactly("STANDBY");
      assertThat(statesAt(harness, Op.COMMIT)).containsExactly("CATCHING_UP");
      assertThat(statesAt(harness, Op.RESIGN)).containsExactly("LIVE");
      assertThat(harness.state()).isEqualTo("STOPPED");
    }
  }

  private static List<String> statesAt(PathHarness harness, Op op) {
    return harness.allCalls(op).stream().map(Call::state).toList();
  }

  /** A fire that skips a batch, retries another one and applies the rest. */
  @Test
  void theStatusOfAScheduledRunner() throws Exception {
    try (var harness =
        oneByOne(Path.SCHEDULED).strategy(ProjectionErrorStrategy.SKIP).firesOnce()) {
      var during = new ArrayList<ScheduledProjectionStatus>();
      harness.onBatch(
          delivery -> {
            during.add(harness.status());
            if (delivery.offsets().equals(List.of(1L))) {
              throw new IllegalStateException("never");
            }
          });
      harness.onRead(
          (after, atMost) -> {
            if (after == 2 && harness.deliveries().size() == 2 && during.size() == 2) {
              during.add(harness.status());
              throw new IllegalStateException("not this time");
            }
          });
      harness.startWith(3);
      harness.awaitThat("asleep", () -> sleepsUntilTheNextDay(harness));

      assertThat(during).hasSize(4);
      assertThat(during)
          .allSatisfy(
              status -> {
                assertThat(status.state()).isEqualTo(ScheduledProjectionState.RUNNING);
                assertThat(status.nextFireAt()).isEqualTo("2026-01-02T00:00:00Z");
                assertThat(status.lastFireAt()).as("set when the fire is over").isNull();
                assertThat(status.batchesProcessedLastFire()).isZero();
              });
      assertThat(during)
          .extracting(ScheduledProjectionStatus::lastError)
          .containsExactly(null, null, null, "not this time");
      ScheduledProjectionStatus after = harness.status();
      assertThat(after.lastFireAt()).isEqualTo(harness.clock.instant());
      assertThat(after.nextFireAt()).isEqualTo("2026-01-03T00:00:00Z");
      // The drain that came to its end counts: the two batches before the failed read do not.
      assertThat(after.batchesProcessedLastFire()).isEqualTo(1);
      assertThat(after.lastError()).isNull();
    }
  }

  /** The runner ends by itself: no stop took its health entry away. */
  @Test
  void aCronThatNeverFiresAgain() throws Exception {
    var name = ProjectionName.of("never_again");
    try (var harness = new PathHarness(Path.POLLING);
        var log = new CapturedLog(ScheduledProjectionRunner.class);
        var runner =
            ScheduledProjectionRunner.builder()
                .eventStore(harness.events)
                .offsetStore(new InMemoryOffsetStore())
                .atomicProcessor(AtomicBatchProcessor.nonAtomicAtLeastOnce())
                .healthContributor(harness.health())
                .register(
                    name,
                    batch -> {},
                    "0 0 0 30 2 *",
                    ProjectionDeliveryMode.AT_LEAST_ONCE_IDEMPOTENT)
                .build()) {
      runner.start();
      harness.awaitThat(
          "the end", () -> runner.status().get(name).state() == ScheduledProjectionState.STOPPED);

      assertThat(log.warnings())
          .singleElement()
          .asString()
          .contains("never_again", "has no future fire");
      assertThat(harness.health().health())
          .singleElement()
          .satisfies(
              entry -> {
                assertThat(entry.name()).isEqualTo(SubscriptionName.of("never_again"));
                assertThat(entry.state()).isEqualTo(SubscriptionLifecycleState.STOPPED);
                assertThat(entry.status()).isEqualTo(Status.DOWN);
              });
      runner.stop();
      assertThat(harness.health().health()).isEmpty();
    }
  }

  // ---- the metrics ------------------------------------------------------------------------------

  /** Three batches: one of two events, one that is given up, one of a single event. */
  @ParameterizedTest
  @EnumSource(
      value = Path.class,
      names = {"CATCH_UP", "LIVE", "SCHEDULED"})
  void theMetricsOfABatchThatIsSkipped(Path path) throws Exception {
    var sink = new OrderedMetrics();
    try (var harness = withMetrics(path, sink, ProjectionErrorStrategy.SKIP)) {
      harness.startWith(5);
      harness.awaitCheckpoint(5);
      harness.awaitThat("all recorded", () -> sink.count("duration") == 3);

      assertThat(sink.withoutTheBacklog())
          .isEqualTo(
              List.of(
                  "processed",
                  "processed",
                  "duration",
                  "failed",
                  "duration",
                  "the checkpoint moves on",
                  "skipped",
                  "processed",
                  "duration"));
      assertThat(sink.names).containsOnly(harness.name);
    }
  }

  @ParameterizedTest
  @EnumSource(
      value = Path.class,
      names = {"CATCH_UP", "LIVE", "SCHEDULED"})
  void theMetricsOfABatchThatIsDeadLettered(Path path) throws Exception {
    var sink = new OrderedMetrics();
    try (var harness = withMetrics(path, sink, ProjectionErrorStrategy.DLQ)) {
      harness.startWith(5);
      harness.awaitCheckpoint(5);
      harness.awaitThat("all recorded", () -> sink.count("duration") == 3);

      List<String> all = sink.recorded();
      assertThat(all.subList(all.indexOf("failed"), all.size()))
          .isEqualTo(
              List.of(
                  "failed",
                  "duration",
                  "the checkpoint moves on",
                  "dead-lettered",
                  "backlog 1",
                  "processed",
                  "duration"));
    }
  }

  /** The polling runner has no strategy: it counts the failure and throws it. */
  @Test
  void theMetricsOfABatchThatThePollingRunnerThrows() throws Exception {
    try (var harness = oneByOne(Path.POLLING)) {
      harness.onBatch(
          delivery -> {
            if (delivery.number() == 2) {
              throw new IllegalStateException("the batch fails");
            }
          });
      harness.startWith(3);

      assertThat(harness.awaitEnd().thrown()).hasMessage("the batch fails");
      String name = harness.name.value();
      assertThat(harness.metrics.count("projection.processed", name)).isEqualTo(1);
      assertThat(harness.metrics.count("projection.failed", name)).isEqualTo(1);
      assertThat(harness.metrics.count("projection.duration", name)).isEqualTo(2);
    }
  }

  /** A standby counts the dead letters too. */
  @ParameterizedTest
  @EnumSource(
      value = Path.class,
      names = {"CATCH_UP", "SCHEDULED"})
  void aStandbyReportsTheBacklog(Path path) throws Exception {
    var sink = new OrderedMetrics();
    try (var harness = withMetrics(path, sink, ProjectionErrorStrategy.DLQ).leased()) {
      harness.leadership.deny();
      harness.startWith(1);
      harness.awaitThat("counted", () -> !sink.recorded().isEmpty());
      harness.awaitThat("refused the lease", () -> harness.leadership.attempts() >= 1);

      assertThat(sink.recorded()).containsExactly("backlog 0");
      assertThat(harness.calls(Op.READ_PAGE)).isEmpty();
    }
  }

  // ---- the error handler ------------------------------------------------------------------------

  @ParameterizedTest
  @EnumSource(
      value = Path.class,
      names = {"CATCH_UP", "LIVE"})
  void theErrorHandlerIsCalledBeforeTheErrorIsCounted_andBeforeTheStrategy(Path path)
      throws Exception {
    try (var harness = oneByOne(path).strategy(ProjectionErrorStrategy.SKIP)) {
      var failure = new IllegalStateException("the batch fails");
      var handled = new CopyOnWriteArrayList<Throwable>();
      var countedBefore = new CopyOnWriteArrayList<Integer>();
      var advancesBefore = new CopyOnWriteArrayList<Integer>();
      harness.continuous(
          builder ->
              builder.errorHandler(
                  error -> {
                    handled.add(error);
                    countedBefore.add(healthOf(harness).errorCount());
                    advancesBefore.add(harness.allCalls(Op.ADVANCE).size());
                  }));
      harness.onBatch(
          delivery -> {
            if (delivery.number() == 1) {
              throw failure;
            }
            assertThat(healthOf(harness).errorCount()).isEqualTo(1);
          });
      harness.startWith(2);
      harness.awaitCheckpoint(2);

      assertThat(handled).containsExactly(failure);
      assertThat(countedBefore).containsExactly(0);
      assertThat(advancesBefore).containsExactly(0);
      assertThat(harness.allCalls(Op.ADVANCE)).hasSize(1);
      assertThat(harness.deliveries()).hasSize(2);
    }
  }

  /** A failure of the checkpoint store is counted, and the application's handler is not called. */
  @ParameterizedTest
  @EnumSource(
      value = Path.class,
      names = {"CATCH_UP", "LIVE"})
  void theErrorHandlerIsNotCalledForAFailedSaveOrRead(Path path) throws Exception {
    try (var harness = oneByOne(path).atLeastOnce()) {
      var handled = new CopyOnWriteArrayList<Throwable>();
      harness.continuous(builder -> builder.errorHandler(handled::add));
      afterTheFirstBatch(
          harness,
          () -> {
            harness.offsetFaults.failOnce("saveOffset");
            harness.eventFaults.failOnce("readGlobalStream");
          });
      harness.startWith(2);
      harness.awaitCheckpoint(2);

      assertThat(harness.messages(Level.WARN))
          .anyMatch(line -> line.contains("the checkpoint save failed"));
      assertThat(harness.messages(Level.ERROR)).isNotEmpty();
      assertThat(handled).isEmpty();
    }
  }

  // ---- helpers ----------------------------------------------------------------------------------

  /** A running entry that is UP. */
  private static SubscriptionHealth entry(
      PathHarness harness,
      SubscriptionLifecycleState state,
      long lag,
      int errors,
      LeaseRole role,
      Long start) {
    return new SubscriptionHealth(
        SubscriptionName.of(harness.name.value()),
        state,
        lag,
        errors,
        Status.UP,
        role,
        null,
        start == null ? null : new GlobalOffset(start),
        null);
  }

  /** Batches of two; the second one fails for good. */
  private static PathHarness withMetrics(
      Path path, OrderedMetrics sink, ProjectionErrorStrategy strategy) {
    var harness =
        new PathHarness(path)
            .sizes(10, 2)
            .firesOnce()
            .strategy(strategy)
            .continuous(builder -> builder.metrics(sink))
            .scheduled(builder -> builder.metrics(sink));
    harness.onBatch(
        delivery -> {
          if (delivery.offsets().getFirst() == 3) {
            throw new IllegalStateException("the batch fails");
          }
        });
    harness.onCommit(
        (commit, store) -> {
          store.run();
          if (commit.isAdvance()) {
            sink.add("the checkpoint moves on");
          }
        });
    return harness;
  }

  private static void awaitQuietly(CountDownLatch latch) {
    try {
      latch.await();
    } catch (InterruptedException e) {
      throw new IllegalStateException(e);
    }
  }

  /** The metrics of projections, in the order they were recorded. */
  private static final class OrderedMetrics implements StreamRuneMetrics {
    final List<ProjectionName> names = new CopyOnWriteArrayList<>();
    private final List<String> recorded = new CopyOnWriteArrayList<>();

    void add(String what) {
      recorded.add(what);
    }

    private void add(String what, ProjectionName name) {
      names.add(name);
      add(what);
    }

    List<String> recorded() {
      return List.copyOf(recorded);
    }

    List<String> withoutTheBacklog() {
      return recorded.stream().filter(what -> !what.startsWith("backlog")).toList();
    }

    long count(String what) {
      return recorded.stream().filter(what::equals).count();
    }

    @Override
    public void recordProjectionProcessed(ProjectionName name) {
      add("processed", name);
    }

    @Override
    public void recordProjectionFailed(ProjectionName name) {
      add("failed", name);
    }

    @Override
    public void recordProjectionSkipped(ProjectionName name) {
      add("skipped", name);
    }

    @Override
    public void recordProjectionDeadLettered(ProjectionName name) {
      add("dead-lettered", name);
    }

    @Override
    public void recordProjectionDuration(ProjectionName name, long nanos) {
      add("duration", name);
    }

    @Override
    public void recordProjectionDeadLetterBacklog(long count) {
      add("backlog " + count);
    }
  }
}
