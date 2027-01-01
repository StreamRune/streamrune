package org.streamrune.runtime;

import static org.assertj.core.api.Assertions.assertThat;
import static org.streamrune.runtime.ProjectionPathReadTest.afterTheFirstBatch;
import static org.streamrune.runtime.ProjectionPathReadTest.awaitTheTerminalMark;
import static org.streamrune.runtime.ProjectionPathReadTest.healthOf;
import static org.streamrune.runtime.ProjectionPathReadTest.oneByOne;
import static org.streamrune.runtime.ProjectionPathStartAndLeaseTest.ops;
import static org.streamrune.runtime.ProjectionPathStartAndLeaseTest.sleepsUntilTheNextDay;

import ch.qos.logback.classic.Level;
import java.net.SocketException;
import java.time.Duration;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.streamrune.core.EventStoreException;
import org.streamrune.core.projection.ProjectionCommitFencedException;
import org.streamrune.core.projection.ProjectionCommitFencedException.Guard;
import org.streamrune.core.projection.ProjectionErrorStrategy;
import org.streamrune.core.subscription.LeaseRole;
import org.streamrune.core.subscription.SubscriptionHealth;
import org.streamrune.core.subscription.SubscriptionLeadership;
import org.streamrune.core.types.SubscriptionName;
import org.streamrune.runtime.PathHarness.Call;
import org.streamrune.runtime.PathHarness.Delivery;
import org.streamrune.runtime.PathHarness.Op;

/**
 * How a projection runner ends, on every path: a stop during a read, a wait or a batch, a caller
 * that stops waiting for it, and an {@link Error}. Whatever ends it, the lease is given back once
 * and the next start goes on from the checkpoint.
 *
 * <p>Where the paths differ, the expected value is a {@code switch} over them.
 */
class ProjectionPathStopTest {

  private static final Duration HOUR = Duration.ofHours(1);

  // ---- a stop during a batch --------------------------------------------------------------------

  /** A page of three batches and a stop during the first one. */
  @ParameterizedTest
  @EnumSource(
      value = Path.class,
      names = {"CATCH_UP", "LIVE", "SCHEDULED"})
  void aStopBetweenTheBatchesOfAPage(Path path) throws Exception {
    try (var harness = new PathHarness(path).sizes(6, 2)) {
      var batch = new HeldBatch(harness);
      harness.startWith(8);
      batch.inFlight.await();
      Thread stopper = harness.stopWhileBusy();
      batch.release.countDown();
      assertThat(stopper.join(PathHarness.LIMIT)).isTrue();
      harness.awaitEnd();

      assertThat(harness.state()).isEqualTo("STOPPED");
      assertThat(harness.checkpoint())
          .isEqualTo(
              switch (path) {
                case CATCH_UP, LIVE -> 2;
                default -> 6; // the scheduled runner finishes the page it has read
              });

      harness.start();
      harness.awaitCheckpoint(8);
      assertThat(harness.applied().values()).hasSize(8).containsOnly(1);
    }
  }

  /**
   * The polling runner has no stop, and an interrupt that its projection ignores does not end it.
   */
  @Test
  void anInterruptThatThePollingRunnersProjectionIgnores() throws Exception {
    try (var harness = new PathHarness(Path.POLLING).sizes(2, 1)) {
      var interruptedAtTheEnd = new AtomicBoolean();
      harness.onBatch(
          delivery -> {
            if (delivery.number() == 1) {
              Thread.currentThread().interrupt();
            }
            interruptedAtTheEnd.set(Thread.currentThread().isInterrupted());
          });
      harness.startWith(4);

      assertThat(harness.awaitEnd().thrown()).isNull();
      assertThat(harness.checkpoint()).isEqualTo(4);
      assertThat(interruptedAtTheEnd).isTrue();
    }
  }

  static Stream<Arguments> pathsAndStrategies() {
    return Stream.of(Path.CATCH_UP, Path.LIVE, Path.SCHEDULED)
        .flatMap(
            path ->
                Stream.of(ProjectionErrorStrategy.values())
                    .map(strategy -> Arguments.of(path, strategy)));
  }

  /** The failure may be the stop's own doing, so no strategy gives the batch up. */
  @ParameterizedTest
  @MethodSource("pathsAndStrategies")
  void aBatchThatFailsDuringTheStop(Path path, ProjectionErrorStrategy strategy) throws Exception {
    try (var harness = new PathHarness(path).strategy(strategy).leased()) {
      var batch = new HeldBatch(harness);
      batch.failure = new IllegalStateException("the batch fails");
      harness.startWith(2);
      batch.inFlight.await();
      Thread stopper = harness.stopWhileBusy();
      batch.release.countDown();
      assertThat(stopper.join(PathHarness.LIMIT)).isTrue();

      assertThat(harness.awaitEnd().thrown()).isNull();
      assertThat(harness.state()).isEqualTo("STOPPED");
      assertThat(harness.deliveries()).hasSize(1);
      assertThat(harness.allCalls(Op.ADVANCE, Op.SAVE_DEAD_LETTER)).isEmpty();
      assertThat(harness.allCalls(Op.RESIGN)).hasSize(1);
      assertThat(harness.checkpoint()).isZero();
      assertThat(harness.messages(Level.INFO))
          .filteredOn(line -> line.contains("is neither skipped nor dead-lettered"))
          .hasSize(1);

      harness.start();
      harness.awaitCheckpoint(2);
      assertThat(harness.applied()).isEqualTo(Map.of(1L, 1, 2L, 1));
    }
  }

  /** The caller of the stop is interrupted: it leaves, and the runner still holds its lease. */
  @ParameterizedTest
  @EnumSource(
      value = Path.class,
      names = {"CATCH_UP", "LIVE", "SCHEDULED"})
  void aStopThatIsNotWaitedFor(Path path) throws Exception {
    try (var harness = new PathHarness(path).leased()) {
      var batch = new HeldBatch(harness);
      harness.startWith(2);
      batch.inFlight.await();
      Thread stopper = harness.stopWhileBusy();
      stopper.interrupt();
      assertThat(stopper.join(PathHarness.LIMIT)).isTrue();

      assertThat(harness.allCalls(Op.RESIGN)).isEmpty();
      assertThat(harness.leadership.current(consumer(harness))).isPresent();
      assertThat(harness.checkpoint()).isZero();

      batch.release.countDown();
      harness.awaitEnd();
      assertThat(harness.state()).isEqualTo("STOPPED");
      assertThat(harness.checkpoint()).isEqualTo(2);
      assertThat(ops(harness.allCalls(Op.COMMIT, Op.RESIGN))).containsExactly(Op.COMMIT, Op.RESIGN);
      assertThat(harness.leadership.current(consumer(harness))).isEmpty();
    }
  }

  // ---- a stop during a read or a wait -----------------------------------------------------------

  /** The interrupt closes the socket of the read, as it does on a virtual thread. */
  @ParameterizedTest
  @EnumSource(Path.class)
  void aReadCutShortByTheStop(Path path) throws Exception {
    try (var harness = oneByOne(path)) {
      if (path != Path.POLLING) {
        harness.leased();
      }
      var inTheRead = new CountDownLatch(1);
      harness.onRead(
          (after, atMost) -> {
            if (after == 1) {
              inTheRead.countDown();
              blockUntilInterrupted();
            }
          });
      harness.startWith(1);
      inTheRead.await();
      int linesBefore = harness.log().size();
      harness.stop();
      Throwable thrown = harness.awaitEnd().thrown();

      var lines = harness.log().stream().skip(linesBefore).toList();
      switch (path) {
        case CATCH_UP, SCHEDULED -> assertThat(lines).isEmpty();
        case LIVE -> {
          // Only the poll loop of the live subscription says that the read was cut short.
          assertThat(lines).hasSize(1);
          assertThat(lines.getFirst().getLevel()).isEqualTo(Level.INFO);
          assertThat(lines.getFirst().getThrowableProxy()).isNull();
          assertThat(lines.getFirst().getFormattedMessage())
              .contains("ended: the owner's interrupt cut a call in flight short");
        }
        case POLLING -> assertThat(lines).isEmpty();
      }
      if (path == Path.POLLING) {
        assertThat(thrown).isInstanceOf(EventStoreException.class); // the failed read itself
      } else {
        assertThat(thrown).isNull();
        assertThat(harness.state()).isEqualTo("STOPPED");
        assertThat(harness.lastError()).isNull();
        assertThat(harness.health().health()).isEmpty();
        assertThat(harness.allCalls(Op.RESIGN)).hasSize(1);
      }

      harness.onRead((after, atMost) -> {});
      harness.append(1);
      harness.start();
      harness.awaitCheckpoint(2);
      assertThat(harness.applied()).isEqualTo(Map.of(1L, 1, 2L, 1));
    }
  }

  /** The waits of a runner, each of an hour or more here. */
  enum Wait {
    CATCH_UP_FOR_THE_LEASE(Path.CATCH_UP),
    CATCH_UP_AFTER_A_FAILED_READ(Path.CATCH_UP),
    LIVE_FOR_AN_APPEND(Path.LIVE),
    LIVE_AFTER_A_FAILED_READ(Path.LIVE),
    SCHEDULED_FOR_THE_FIRE(Path.SCHEDULED),
    SCHEDULED_AFTER_A_FAILED_READ(Path.SCHEDULED);

    final Path path;

    Wait(Path path) {
      this.path = path;
    }
  }

  @ParameterizedTest
  @EnumSource(Wait.class)
  void aStopDuringAWait(Wait wait) throws Exception {
    try (var harness =
        oneByOne(wait.path).leased().firesOnce().backoff(HOUR).pollingInterval(HOUR)) {
      long reached = 1;
      switch (wait) {
        case CATCH_UP_FOR_THE_LEASE -> {
          harness.leadership.deny();
          harness.startWith(2);
          harness.awaitThat("standing by", () -> harness.state().equals("STANDBY"));
          reached = 0;
        }
        case LIVE_FOR_AN_APPEND -> {
          harness.startWith(2);
          harness.awaitThat("idle", () -> readsAfter(harness, 2) == 1);
          reached = 2;
        }
        case SCHEDULED_FOR_THE_FIRE -> {
          harness.startWith(2);
          harness.awaitThat("asleep", () -> sleepsUntilTheNextDay(harness));
          reached = 2;
        }
        default -> {
          afterTheFirstBatch(harness, () -> harness.eventFaults.failOnce("readGlobalStream"));
          harness.startWith(2);
          harness.awaitThat("the failure", () -> !harness.messages(Level.ERROR).isEmpty());
        }
      }
      assertThat(harness.checkpoint()).isEqualTo(reached);
      int linesBefore = harness.log().size();

      harness.stop();

      assertThat(harness.awaitEnd().thrown()).isNull();
      assertThat(harness.state()).isEqualTo("STOPPED");
      assertThat(harness.log()).as("the stop logs nothing").hasSize(linesBefore);
      assertThat(harness.allCalls(Op.RESIGN)).hasSize(1);
      assertThat(harness.health().health()).isEmpty();

      harness.leadership.grant();
      harness.start();
      harness.awaitCheckpoint(2);
      assertThat(harness.applied()).isEqualTo(Map.of(1L, 1, 2L, 1));
    }
  }

  /** An interrupt ends the wait of the polling runner after a failed save, and it returns. */
  @Test
  void anInterruptDuringTheWaitOfThePollingRunner() throws Exception {
    try (var harness = new PathHarness(Path.POLLING).atLeastOnce()) {
      harness.offsetFaults.failAlways("saveOffset");
      harness.startWith(2);
      harness.awaitThat("the save failed", () -> !harness.messages(Level.WARN).isEmpty());

      harness.stop();

      assertThat(harness.awaitEnd().thrown()).isNull();
      assertThat(harness.checkpoint()).isZero();
      assertThat(harness.messages(Level.ERROR)).isEmpty();
    }
  }

  // ---- an error ---------------------------------------------------------------------------------

  /** An {@link Error} ends the runner; its lease is free at once for another instance. */
  @ParameterizedTest
  @EnumSource(Path.class)
  void anErrorOfTheProjection(Path path) throws Exception {
    try (var harness = new PathHarness(path)) {
      if (path != Path.POLLING) {
        harness.leased();
      }
      var error = new NoClassDefFoundError("an optional class");
      harness.onBatch(
          delivery -> {
            if (delivery.number() == 1) {
              throw error;
            }
          });
      harness.startWith(2);
      Throwable thrown = harness.awaitEnd().thrown();

      switch (path) {
        case CATCH_UP, POLLING -> assertThat(thrown).isSameAs(error);
        // The live batch ran on another thread: the caller learns that the subscription stopped.
        case LIVE ->
            assertThat(thrown)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("stopped unexpectedly");
        case SCHEDULED -> assertThat(thrown).isNull(); // no caller waits for it
      }
      assertThat(harness.checkpoint()).isZero();
      if (path == Path.POLLING) {
        return;
      }
      assertThat(harness.state()).isEqualTo("ERROR");
      awaitTheTerminalMark(harness);
      assertThat(harness.lastError())
          .isEqualTo(path == Path.LIVE ? thrown.getMessage() : error.getMessage());
      assertThat(harness.allCalls(Op.RESIGN)).hasSize(1);
      assertThat(healthOf(harness).role()).isEqualTo(LeaseRole.STANDBY);

      harness.start();
      harness.awaitCheckpoint(2);
      assertThat(harness.applied()).isEqualTo(Map.of(1L, 1, 2L, 1));
      assertThat(harness.allCalls(Op.COMMIT)).extracting(Call::epoch).containsExactly(1L, 2L);
    }
  }

  @ParameterizedTest
  @EnumSource(
      value = Path.class,
      names = {"CATCH_UP", "SCHEDULED"})
  void anErrorOfTheStamp(Path path) throws Exception {
    try (var harness = new PathHarness(path).leased()) {
      harness.onStamp(
          epoch -> {
            throw new NoClassDefFoundError("an optional class");
          });
      harness.startWith(2);
      Throwable thrown = harness.awaitEnd().thrown();

      assertThat(harness.allCalls(Op.RESIGN)).hasSize(1);
      assertThat(harness.calls(Op.READ_PAGE, Op.COMMIT)).isEmpty();
      assertThat(healthOf(harness).status()).isEqualTo(SubscriptionHealth.Status.DOWN);
      if (path == Path.CATCH_UP) {
        assertThat(thrown).isInstanceOf(NoClassDefFoundError.class);
        assertThat(harness.state()).isEqualTo("ERROR");
        assertThat(harness.lastError()).isEqualTo("an optional class");
      } else {
        // The scheduled runner reports an error of the drain only: this one leaves no trace here.
        assertThat(harness.state()).isEqualTo("STOPPED");
        assertThat(harness.lastError()).isNull();
        assertThat(harness.messages(Level.ERROR)).isEmpty();
      }
    }
  }

  // ---- the thread -------------------------------------------------------------------------------

  @ParameterizedTest
  @EnumSource(Path.class)
  void theThreadThatHandlesABatch(Path path) throws Exception {
    try (var harness = new PathHarness(path)) {
      harness.startWith(2);
      harness.awaitCheckpoint(2);

      Thread thread = harness.deliveries().getFirst().thread();
      assertThat(harness.deliveries()).extracting(Delivery::thread).containsOnly(thread);
      switch (path) {
        case CATCH_UP, POLLING -> assertThat(thread).isSameAs(harness.runThread());
        case LIVE -> {
          // A second thread per live projection; the caller's watches it.
          assertThat(thread.getName()).isEqualTo("streamrune-poll-" + harness.name.value());
          assertThat(thread).isNotSameAs(harness.runThread());
          assertThat(harness.runThread().isAlive()).isTrue();
        }
        case SCHEDULED ->
            assertThat(thread.getName()).isEqualTo("scheduled-projection-" + harness.name.value());
      }
      assertThat(thread.isVirtual()).isTrue();
    }
  }

  // ---- helpers ----------------------------------------------------------------------------------

  /** The first batch waits until the test releases it, and then fails when told to. */
  private static final class HeldBatch {
    final CountDownLatch inFlight = new CountDownLatch(1);
    final CountDownLatch release = new CountDownLatch(1);
    volatile RuntimeException failure;

    HeldBatch(PathHarness harness) {
      harness.onBatch(
          delivery -> {
            if (delivery.number() > 1) {
              return;
            }
            inFlight.countDown();
            try {
              release.await();
            } catch (InterruptedException e) {
              throw new AssertionError("the stop reached the batch", e);
            }
            if (failure != null) {
              throw failure;
            }
          });
    }
  }

  private static void blockUntilInterrupted() {
    try {
      new CountDownLatch(1).await();
    } catch (InterruptedException _) {
      Thread.currentThread().interrupt();
      throw new EventStoreException(
          "Failed to read the global stream", new SocketException("Closed by interrupt"));
    }
  }

  private static long readsAfter(PathHarness harness, long offset) {
    return harness.calls(Op.READ_PAGE).stream().filter(call -> call.offset() == offset).count();
  }

  private static SubscriptionName consumer(PathHarness harness) {
    return SubscriptionName.of(harness.name.value());
  }

  // ---- a stop just before the halt --------------------------------------------------------------

  /** The stop comes with the look at the lease, the last thing before the halt. */
  @ParameterizedTest
  @EnumSource(
      value = Path.class,
      names = {"CATCH_UP", "LIVE", "SCHEDULED"})
  void aStopAfterTheLastFailure_winsOverTheHalt(Path path) throws Exception {
    var failedOn = new AtomicReference<Thread>();
    try (var harness = new PathHarness(path).bound(1).leased()) {
      var lease = new StopAtTheNextLook(harness, failedOn);
      harness.continuous(builder -> builder.leadership(lease));
      harness.scheduled(builder -> builder.leadership(lease));
      harness.onBatch(
          delivery -> {
            failedOn.set(delivery.thread());
            throw new IllegalStateException("a bug");
          });
      harness.startWith(1);

      assertThat(harness.awaitEnd().thrown()).isNull();
      assertThat(failedOn.get()).as("the stop was asked for").isNull();
      assertThat(harness.state()).isEqualTo("STOPPED");
      assertThat(harness.lastError()).isNull();
      assertThat(harness.messages(Level.ERROR)).noneMatch(line -> line.contains("halted"));
      assertThat(harness.checkpoint()).isZero();
    }
  }

  @ParameterizedTest
  @EnumSource(
      value = Path.class,
      names = {"CATCH_UP", "LIVE", "SCHEDULED"})
  void aStopDuringTheCommitThatIsRejectedAgain_winsOverTheHalt(Path path) throws Exception {
    try (var harness = new PathHarness(path)) {
      harness.onCommit(
          (commit, store) -> {
            if (commit.number() == 2) {
              harness.stopFromTheRunnersThread();
            }
            throw new ProjectionCommitFencedException(Guard.OVERLAP, "scripted");
          });
      harness.startWith(1);

      assertThat(harness.awaitEnd().thrown()).isNull();
      assertThat(harness.state()).isEqualTo("STOPPED");
      assertThat(harness.lastError()).isNull();
      assertThat(harness.messages(Level.ERROR)).noneMatch(line -> line.contains("halting"));
    }
  }

  /** The harness's lease; stops the runner when the thread of the failed batch looks at it. */
  private record StopAtTheNextLook(PathHarness harness, AtomicReference<Thread> failedOn)
      implements SubscriptionLeadership {
    @Override
    public Optional<Lease> tryAcquire(SubscriptionName name) {
      return harness.leadership.tryAcquire(name);
    }

    @Override
    public Optional<Lease> current(SubscriptionName name) {
      if (failedOn.compareAndSet(Thread.currentThread(), null)) {
        harness.stopFromTheRunnersThread();
      }
      return harness.leadership.current(name);
    }

    @Override
    public void resign(SubscriptionName name) {
      harness.leadership.resign(name);
    }

    @Override
    public void close() {
      // The harness's own.
    }
  }
}
