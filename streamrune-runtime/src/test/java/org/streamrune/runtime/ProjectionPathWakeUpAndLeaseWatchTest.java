package org.streamrune.runtime;

import static org.assertj.core.api.Assertions.assertThat;
import static org.streamrune.runtime.ProjectionPathReadTest.afterTheFirstBatch;
import static org.streamrune.runtime.ProjectionPathReadTest.healthOf;
import static org.streamrune.runtime.ProjectionPathReadTest.oneByOne;
import static org.streamrune.runtime.ProjectionPathStartAndLeaseTest.sleepsUntilTheNextDay;

import ch.qos.logback.classic.Level;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.streamrune.core.subscription.AppendSignal;
import org.streamrune.core.subscription.LeaseRole;
import org.streamrune.core.subscription.SubscriptionConfig;
import org.streamrune.runtime.PathHarness.Call;
import org.streamrune.runtime.PathHarness.Delivery;
import org.streamrune.runtime.PathHarness.Op;
import org.streamrune.test.MutableClock;

/**
 * What ends the wait of a projection runner, on every path: an append, the polling interval, a fire
 * of the cron, and the loss of its lease.
 *
 * <p><b>Bounds of time.</b> A lower bound holds for every measurement: load can only make a wait
 * longer. An upper bound is the time the runner is given plus a margin, and has to hold for one of
 * a few measurements. Each measurement begins at a known point of the runner's wait, so a runner
 * that is slower by design misses the bound every time, and a loaded computer has to delay all of
 * them to fail the test. Any other wait of the runner lasts an hour here.
 */
class ProjectionPathWakeUpAndLeaseWatchTest {

  private static final Duration HOUR = Duration.ofHours(1);
  private static final int MEASUREMENTS = 5;

  // ---- an append --------------------------------------------------------------------------------

  /** An idle live runner is waiting on the signal, so nothing but the hand-over takes time. */
  @Test
  void aSignalledAppend_reachesTheProjectionAtOnce() throws Exception {
    Duration bound = Duration.ofMillis(ManualAppendSignal.MIN_IDLE_MS + 40);
    var signal = new ManualAppendSignal();
    try (var harness = new PathHarness(Path.LIVE).pollingInterval(HOUR).appendSignal(signal)) {
      harness.startWith(0);
      assertWithin(
          bound,
          () -> {
            var latencies = new ArrayList<Duration>();
            for (int i = 0; i < 11; i++) {
              signal.awaitIdle(1);
              int handled = harness.deliveries().size();
              harness.append(1);
              long signalled = System.nanoTime();
              signal.signal();
              harness.awaitThat("handled", () -> harness.deliveries().size() > handled);
              latencies.add(
                  Duration.ofNanos(harness.calls(Op.HANDLE).getLast().nanos() - signalled));
            }
            return latencies.stream().sorted().toList().get(latencies.size() / 2);
          });
      assertThat(harness.deliveries()).allMatch(delivery -> delivery.offsets().size() == 1);
    }
  }

  /**
   * An append that comes right after the read that found nothing, before the runner waits on the
   * signal. It is not lost, and is read once the shortest wait of the signal is over.
   */
  @Test
  void anAppendRightAfterAnEmptyRead_isReadAfterTheShortestWaitOfTheSignal() throws Exception {
    Duration shortest = Duration.ofMillis(200);
    var signal = new HookedSignal(shortest);
    try (var harness = new PathHarness(Path.LIVE).pollingInterval(HOUR).appendSignal(signal)) {
      harness.startWith(0);
      signal.manual.awaitIdle(1);
      assertWithin(
          shortest.plusMillis(100),
          () -> {
            int handled = harness.deliveries().size();
            signal.beforeTheNextWait(
                () -> {
                  harness.append(1);
                  signal.manual.signal();
                });
            signal.manual.signal(); // one empty read, and then the wait
            harness.awaitThat("handled", () -> harness.deliveries().size() > handled);
            signal.manual.awaitIdle(1);
            Duration wait = betweenTheEmptyReadAndTheOneThatFound(harness);
            assertThat(wait).isGreaterThanOrEqualTo(shortest);
            return wait;
          });
    }
  }

  /** A signal during a drain is served by that drain: the runner is idle after it. */
  @Test
  void aSignalledAppendDuringABatch_isReadInTheSameDrain() throws Exception {
    var signal = new ManualAppendSignal();
    try (var harness = oneByOne(Path.LIVE).pollingInterval(HOUR).appendSignal(signal)) {
      afterTheFirstBatch(
          harness,
          () -> {
            harness.append(1);
            signal.signal();
          });
      harness.startWith(0);
      signal.awaitIdle(1);
      int waits = signal.waits();
      int reads = harness.calls(Op.READ_PAGE).size();
      harness.append(1);
      signal.signal();
      harness.awaitCheckpoint(2);
      harness.awaitThat("a second wait", () -> signal.waits() > waits);

      assertThat(harness.calls(Op.READ_PAGE).stream().skip(reads))
          .extracting(Call::offset)
          .containsExactly(0L, 1L, 2L);
      assertThat(signal.waits()).isEqualTo(waits + 1);
      assertThat(signal.waiting()).isEqualTo(1);
    }
  }

  /** With no signal at all, and with one that says nothing. */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void anAppendNobodySignals_isReadAtThePollingInterval(boolean silentSignal) throws Exception {
    Duration interval = Duration.ofMillis(200);
    AppendSignal signal = silentSignal ? new ManualAppendSignal() : AppendSignal.NOOP;
    try (var harness = new PathHarness(Path.LIVE).pollingInterval(interval).appendSignal(signal)) {
      harness.startWith(0);
      harness.awaitThat("an empty read", () -> !harness.calls(Op.READ_PAGE).isEmpty());
      assertWithin(
          interval.plusMillis(100),
          () -> {
            int handled = harness.deliveries().size();
            harness.append(1);
            harness.awaitThat("handled", () -> harness.deliveries().size() > handled);
            Duration wait = betweenTheEmptyReadAndTheOneThatFound(harness);
            assertThat(wait).isGreaterThanOrEqualTo(interval);
            return wait;
          });
    }
  }

  /** The jitter is added to each wait of a live runner. */
  @Test
  void theJitterOfThePollingInterval() throws Exception {
    var config = new SubscriptionConfig(false, Duration.ofMillis(20), Duration.ofMillis(20));
    var signal = new HookedSignal(Duration.ZERO);
    try (var harness =
        new PathHarness(Path.LIVE)
            .appendSignal(signal)
            .continuous(builder -> builder.subscriptionConfig(config))) {
      harness.startWith(0);
      harness.awaitThat("forty waits", () -> signal.waits.size() >= 40);

      assertThat(signal.waits)
          .allMatch(wait -> wait.toMillis() >= 20 && wait.toMillis() < 40)
          .hasSizeGreaterThan(1);
      assertThat(signal.waits.stream().distinct().count()).isGreaterThan(1);
    }
  }

  /** The wait after a failure is not one for the next append. */
  @Test
  void aSignalDuringTheWaitAfterAFailure_wakesNobody() throws Exception {
    var signal = new ManualAppendSignal();
    try (var harness = new PathHarness(Path.LIVE).pollingInterval(HOUR).appendSignal(signal)) {
      harness.onBatch(
          delivery -> {
            throw new IllegalStateException("the batch fails");
          });
      harness.startWith(0);
      signal.awaitIdle(1);
      int waits = signal.waits();
      harness.append(1);
      signal.signal();
      harness.awaitThat("the failure", () -> !harness.messages(Level.WARN).isEmpty());
      Thread thread = harness.deliveries().getFirst().thread();
      harness.awaitThat("waiting", () -> thread.getState() == Thread.State.TIMED_WAITING);
      signal.signal();

      assertThat(signal.waiting()).isZero();
      assertThat(signal.waits()).isEqualTo(waits);
      assertThat(harness.deliveries()).hasSize(1);
    }
  }

  // ---- the cron ---------------------------------------------------------------------------------

  /** A checkpoint that could not be saved after the projection had applied the batch. */
  @ParameterizedTest
  @EnumSource(Path.class)
  void aFailedSave_andTheNextTry(Path path) throws Exception {
    try (var harness = new PathHarness(path).atLeastOnce().firesOnce()) {
      harness.offsetFaults.failOnce("saveOffset");
      harness.startWith(2);

      if (path == Path.SCHEDULED) {
        // The scheduled runner ends its drain: the next try is at the next fire, a day away here.
        harness.awaitThat("asleep", () -> sleepsUntilTheNextDay(harness));
        assertThat(harness.checkpoint()).isZero();
        assertThat(harness.applied()).isEqualTo(Map.of(1L, 1, 2L, 1));
        assertThat(harness.lastError()).isNull();
        assertThat(healthOf(harness).errorCount()).isEqualTo(1);
      } else {
        harness.awaitCheckpoint(2);
        assertThat(harness.applied()).isEqualTo(Map.of(1L, 2, 2L, 2));
      }
      assertThat(harness.messages(Level.WARN))
          .singleElement()
          .asString()
          .contains("up to 2 but the checkpoint save failed")
          .contains(
              switch (path) {
                case CATCH_UP, POLLING -> "re-reading from the checkpoint after";
                case LIVE, SCHEDULED -> "re-reading from the checkpoint:";
              });
      // The poll loop of a live subscription logs the failure once more.
      assertThat(harness.messages(Level.ERROR)).hasSize(path == Path.LIVE ? 1 : 0);
    }
  }

  /** A fire that nobody was there for is not made up: the next one is taken from the clock. */
  @Test
  void aFireMissedBetweenTwoRuns() throws Exception {
    var noon = Instant.parse("2026-01-01T12:00:00Z");
    var clock = MutableClock.startingAt(noon);
    try (var harness =
        new PathHarness(Path.SCHEDULED)
            .leased()
            .firesOnce()
            .scheduled(builder -> builder.clock(clock))) {
      harness.startWith(2);
      harness.awaitThat("asleep", () -> harness.status().nextFireAt() != null);
      assertThat(harness.status().nextFireAt()).isEqualTo("2026-01-02T00:00:00Z");
      harness.stop();
      clock.setInstant(noon.plus(1, ChronoUnit.DAYS));
      harness.start();
      harness.awaitThat("asleep", () -> harness.status().nextFireAt() != null);

      assertThat(harness.status().nextFireAt()).isEqualTo("2026-01-03T00:00:00Z");
      assertThat(harness.status().lastFireAt()).isNull();
      assertThat(harness.calls(Op.TRY_ACQUIRE, Op.READ_PAGE)).isEmpty();
      assertThat(harness.checkpoint()).isZero();
    }
  }

  // ---- the lease --------------------------------------------------------------------------------

  /** A page or two of two batches; the lease goes during the first. */
  @ParameterizedTest
  @EnumSource(
      value = Path.class,
      names = {"CATCH_UP", "LIVE", "SCHEDULED"})
  void aLeaseLostBetweenTwoBatches(Path path) throws Exception {
    try (var harness = new PathHarness(path).leased().sizes(4, 2)) {
      afterTheFirstBatch(harness, harness.leadership::revoke);
      // The lease goes once the commit carries its epoch: the batch is still committed.
      harness.startWith(4);
      harness.awaitThat(
          "standing by",
          () -> harness.state().equals(path == Path.SCHEDULED ? "SLEEPING" : "STANDBY"));
      harness.awaitThat("asked again", () -> harness.leadership.attempts() >= 2);

      assertThat(harness.checkpoint()).isEqualTo(2);
      assertThat(harness.deliveries())
          .extracting(Delivery::offsets)
          .containsExactly(List.of(1L, 2L));
      assertThat(healthOf(harness).errorCount()).isZero();
      assertThat(healthOf(harness).role()).isEqualTo(LeaseRole.STANDBY);
      assertThat(harness.metrics.count("projection.failed")).isZero();
      assertThat(harness.messages(Level.WARN)).isEmpty();
      assertThat(harness.messages(Level.ERROR)).isEmpty();
      assertThat(harness.messages(Level.INFO)).anyMatch(line -> line.contains("lost leadership"));

      harness.leadership.grant();
      harness.awaitCheckpoint(4);
      assertThat(harness.applied()).isEqualTo(Map.of(1L, 1, 2L, 1, 3L, 1, 4L, 1));
      assertThat(harness.allCalls(Op.COMMIT)).extracting(Call::epoch).containsExactly(1L, 2L);
    }
  }

  /** The waits during which a leader looks at its lease; each lasts an hour here. */
  enum LeadersWait {
    LIVE_FOR_AN_APPEND(Path.LIVE, false),
    LIVE_AFTER_A_FAILED_READ(Path.LIVE, true),
    CATCH_UP_AFTER_A_FAILED_READ(Path.CATCH_UP, true),
    SCHEDULED_AFTER_A_FAILED_READ(Path.SCHEDULED, true);

    final Path path;
    final boolean afterAFailedRead;

    LeadersWait(Path path, boolean afterAFailedRead) {
      this.path = path;
      this.afterAFailedRead = afterAFailedRead;
    }
  }

  /**
   * The lease goes right after a look at it, which leaves the runner the longest time to the next
   * look. A second later it stands by.
   */
  @ParameterizedTest
  @EnumSource(LeadersWait.class)
  void aLeaseLostDuringAWait_isNoticedWithinASecond(LeadersWait wait) throws Exception {
    assertWithin(Duration.ofMillis(1_500), () -> fromTheLastLookToTheStandby(wait));
  }

  private static Duration fromTheLastLookToTheStandby(LeadersWait wait) throws Exception {
    try (var harness =
        oneByOne(wait.path).leased().firesOnce().backoff(HOUR).pollingInterval(HOUR)) {
      if (wait.afterAFailedRead) {
        afterTheFirstBatch(harness, () -> harness.eventFaults.failOnce("readGlobalStream"));
      }
      harness.startWith(2);
      if (wait.afterAFailedRead) {
        harness.awaitThat("the failure", () -> !harness.messages(Level.ERROR).isEmpty());
      } else {
        harness.awaitThat(
            "idle", () -> harness.calls(Op.READ_PAGE).stream().anyMatch(c -> c.offset() == 2));
      }
      int looks = harness.calls(Op.LEASE_CHECK).size();
      harness.awaitThat("a look at the lease", () -> harness.calls(Op.LEASE_CHECK).size() > looks);
      harness.leadership.revoke();
      long lastLook =
          harness.calls(Op.LEASE_CHECK).stream()
              .filter(call -> call.epoch() == 1)
              .toList()
              .getLast()
              .nanos();
      int asked = harness.calls().size();
      String standby = wait.path == Path.SCHEDULED ? "SLEEPING" : "STANDBY";
      harness.awaitThat(standby, () -> harness.state().equals(standby));
      Duration noticed = Duration.ofNanos(System.nanoTime() - lastLook);

      assertThat(harness.allCalls().stream().skip(asked))
          .as("nothing but the lease is asked for")
          .extracting(Call::op)
          .isSubsetOf(Op.LEASE_CHECK);
      assertThat(harness.checkpoint()).isEqualTo(wait.afterAFailedRead ? 1 : 2);
      assertThat(healthOf(harness).role()).isEqualTo(LeaseRole.STANDBY);
      assertThat(harness.messages(Level.INFO)).anyMatch(line -> line.contains("lost leadership"));
      return noticed;
    }
  }

  /** An idle live leader looks at its lease each second, and does nothing else. */
  @Test
  void theLooksOfAnIdleLiveRunnerAtItsLease() throws Exception {
    try (var harness = new PathHarness(Path.LIVE).leased().pollingInterval(HOUR)) {
      harness.startWith(1);
      harness.awaitThat(
          "idle", () -> harness.calls(Op.READ_PAGE).stream().anyMatch(c -> c.offset() == 1));
      int busy = harness.calls().size();
      harness.awaitThat("three looks", () -> harness.calls().size() >= busy + 3);

      List<Call> idle = harness.calls().stream().skip(busy).toList();
      assertThat(idle).extracting(Call::op).containsOnly(Op.LEASE_CHECK);
      for (int i = 1; i < idle.size(); i++) {
        long millis = (idle.get(i).nanos() - idle.get(i - 1).nanos()) / 1_000_000;
        assertThat(millis).as("not more often than each second").isGreaterThanOrEqualTo(990);
      }
    }
  }

  // ---- helpers ----------------------------------------------------------------------------------

  @FunctionalInterface
  private interface Measurement {
    Duration take() throws Exception;
  }

  /** Takes up to {@link #MEASUREMENTS} measurements, until one is within {@code bound}. */
  private static void assertWithin(Duration bound, Measurement measurement) throws Exception {
    var taken = new ArrayList<Duration>();
    while (taken.size() < MEASUREMENTS) {
      Duration time = measurement.take();
      if (time.compareTo(bound) <= 0) {
        return;
      }
      taken.add(time);
    }
    throw new AssertionError("none of " + taken + " is within " + bound);
  }

  /** From the start of the last read that found nothing to the start of the read after it. */
  private static Duration betweenTheEmptyReadAndTheOneThatFound(PathHarness harness) {
    List<Call> calls = harness.calls(Op.READ_PAGE, Op.HANDLE);
    int handled = calls.size() - 1;
    while (calls.get(handled).op() != Op.HANDLE) {
      handled--;
    }
    return Duration.ofNanos(calls.get(handled - 1).nanos() - calls.get(handled - 2).nanos());
  }

  /**
   * A signal with a shortest wait of its own, which records the waits and runs a step before one.
   */
  private static final class HookedSignal implements AppendSignal {
    final ManualAppendSignal manual = new ManualAppendSignal();
    final List<Duration> waits = new CopyOnWriteArrayList<>();
    private final Duration shortest;
    private final AtomicBoolean armed = new AtomicBoolean();
    private volatile Runnable step;

    HookedSignal(Duration shortest) {
      this.shortest = shortest;
    }

    /** Runs {@code step} on the runner's thread, once the read after the next signal is done. */
    void beforeTheNextWait(Runnable step) {
      this.step = step;
      armed.set(true);
    }

    /** The first thing a loop asks for when it begins to wait. */
    @Override
    public Duration minWakeInterval() {
      if (armed.getAndSet(false)) {
        step.run();
      }
      return shortest;
    }

    @Override
    public long current() {
      return manual.current();
    }

    @Override
    public boolean awaitChange(long seen, Duration timeout) throws InterruptedException {
      waits.add(timeout);
      return manual.awaitChange(seen, timeout);
    }
  }
}
