package org.streamrune.runtime;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.entry;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.AppenderBase;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.slf4j.LoggerFactory;
import org.streamrune.core.CommandBus;
import org.streamrune.core.DeadLetterRetryPolicy;
import org.streamrune.core.saga.SagaStore;
import org.streamrune.core.types.SubscriptionName;
import org.streamrune.runtime.BackgroundRelayHealthContributor.Status;
import org.streamrune.runtime.LoopHarness.Loop;
import org.streamrune.test.InMemoryDeadLetterQueue;
import org.streamrune.test.ScriptedSubscriptionLeadership;

/**
 * A background loop that is started again before the thread of its last run has ended, and a close
 * that meets a start. The outcomes that differ between the loops are listed by a condition over
 * them.
 */
class LoopRestartTest {

  private static final Duration TICK = Duration.ofMillis(20);

  /**
   * The work closes the loop, which is started again before the work returns. The second run waits
   * for the first one; in the two saga loops both run at once. In the compensation retry sweeper
   * the end of the first one stops the second one too, without a line in the log: the loop reads as
   * dead. This is not intended.
   */
  @ParameterizedTest
  @EnumSource(Loop.class)
  void aRestartBeforeTheThreadThatClosedTheLoopHasEnded(Loop loop) {
    boolean theRestartIsUndone = loop == Loop.COMPENSATION_RETRY;
    try (var harness = new LoopHarness(loop).interval(TICK)) {
      var hold = harness.hold();
      harness.onStep(
          number -> {
            if (number == 1) {
              harness.closeLoop();
              hold.stay();
            }
          });
      harness.start();
      hold.awaitEntered();
      Thread first = harness.awaitStep(1);

      harness.start();
      if (loop.isABackgroundLoop()) {
        assertThat(harness.steps()).as("the second run waits for the first").isEqualTo(1);
        hold.release();
      }
      Thread second = harness.awaitStep(2);
      assertThat(second).isNotEqualTo(first);
      assertThat(first.isAlive()).isEqualTo(!loop.isABackgroundLoop());

      hold.release();
      LoopHarness.awaitEnd(first);

      if (theRestartIsUndone) {
        LoopHarness.awaitEnd(second);
        assertThat(harness.health().status()).isEqualTo(Status.DOWN);
      } else {
        int soFar = harness.steps();
        harness.awaitStep(soFar + 2);
        assertThat(second.isAlive()).isTrue();
        assertThat(harness.health().status()).isEqualTo(Status.UP);
      }
      assertThat(harness.stepsOn(first)).isEqualTo(1);
      assertThat(harness.isStarted()).isTrue();
      assertThat(harness.complaints()).isEmpty();
    }
  }

  /**
   * The restarted loop is alive and works on nothing while the work that closed it goes on. Once
   * the stop timeout has passed, its health says so, for as long as it waits.
   */
  @ParameterizedTest
  @EnumSource(
      value = Loop.class,
      mode = EnumSource.Mode.EXCLUDE,
      names = {"SAGA_TIMEOUT", "COMPENSATION_RETRY"})
  void aRestartedLoopThatWaitsForItsPredecessorReadsDegraded(Loop loop) {
    try (var harness = new LoopHarness(loop).joinBound(Duration.ofMillis(50))) {
      var hold = harness.hold();
      harness.onStep(
          number -> {
            if (number == 1) {
              harness.closeLoop();
              harness.start();
              hold.stay();
            }
          });
      harness.start();
      hold.awaitEntered();

      LoopHarness.awaitThat(
          "the health says that the loop waits",
          () -> harness.health().status() == Status.DEGRADED);
      var waiting = harness.health();
      assertThat(waiting.started()).isTrue();
      assertThat(waiting.alive()).isTrue();
      assertThat(waiting.consecutiveFailures()).isZero();
      assertThat(waiting.details())
          .containsOnly(
              entry(
                  "waiting",
                  "for the work that closed and restarted it; it does nothing until that has"
                      + " ended"));
      assertThat(harness.steps()).as("the second run does no work").isEqualTo(1);
      if (loop.hasItsOwnLease()) {
        assertThat(harness.leadership.resignations()).as("the lease is kept").isZero();
        assertThat(harness.holdsTheLease()).isTrue();
      }

      hold.release();
      harness.awaitStep(2);
      assertThat(harness.health().status()).isEqualTo(Status.UP);
      assertThat(harness.health().details()).isEmpty();
    }
  }

  /**
   * The lease after such a restart. The dead-letter retry runner gives it back when the first run
   * has ended, and the second run takes it again. The compensation retry sweeper gives it back
   * while the first run works, and then keeps it although it is dead, so no other process retries.
   * That is not intended.
   */
  @ParameterizedTest
  @EnumSource(
      value = Loop.class,
      names = {"DEAD_LETTER_RETRY", "COMPENSATION_RETRY"})
  void theLeaseAfterARestartFromInside(Loop loop) {
    boolean givenBackAtTheEnd = loop.isABackgroundLoop();
    try (var harness = new LoopHarness(loop).interval(LoopHarness.HOUR)) {
      var hold = harness.hold();
      harness.onStep(
          number -> {
            if (number == 1) {
              harness.closeLoop();
              hold.stay();
            }
          });
      harness.start();
      hold.awaitEntered();
      assertThat(harness.leadership.resignations())
          .as("by the close")
          .isEqualTo(givenBackAtTheEnd ? 0 : 1);
      harness.start();
      if (givenBackAtTheEnd) {
        assertThat(harness.holdsTheLease()).as("while the first run works").isTrue();
        hold.release();
      }
      harness.awaitStep(2);
      assertThat(harness.holdsTheLease()).isTrue();

      hold.release();
      LoopHarness.awaitEnd(harness.awaitStep(1));

      assertThat(harness.holdsTheLease()).isTrue();
      assertThat(harness.leadership.resignations()).isEqualTo(1);
    }
  }

  /**
   * As above, and the work swallows the interrupt of its own close. The first run of the two saga
   * loops, which share a running flag between their runs, then goes on beside the second one, which
   * is not intended. A close ends both.
   */
  @ParameterizedTest
  @EnumSource(Loop.class)
  void aRestartBeforeAThreadThatLostItsInterruptHasEnded(Loop loop) {
    boolean bothRunsGoOn = !loop.isABackgroundLoop();
    try (var harness = new LoopHarness(loop).interval(TICK)) {
      var hold = harness.hold();
      harness.onStep(
          number -> {
            if (number == 1) {
              harness.closeLoop();
              hold.stay();
              Thread.interrupted();
            }
          });
      harness.start();
      hold.awaitEntered();
      Thread first = harness.awaitStep(1);
      harness.start();
      if (loop.isABackgroundLoop()) {
        assertThat(harness.steps()).as("the second run waits for the first").isEqualTo(1);
        hold.release();
      }
      Thread second = harness.awaitStep(2);

      hold.release();

      if (bothRunsGoOn) {
        long secondSoFar = harness.stepsOn(second);
        LoopHarness.awaitThat(
            "both threads work",
            () -> harness.stepsOn(first) >= 3 && harness.stepsOn(second) >= secondSoFar + 2);
      } else {
        LoopHarness.awaitEnd(first);
        assertThat(harness.stepsOn(first)).isEqualTo(1);
        int soFar = harness.steps();
        harness.awaitStep(soFar + 2);
      }

      harness.closeLoop();
      LoopHarness.awaitEnd(second);
      LoopHarness.awaitEnd(first);
    }
  }

  // ---- a close between the two halves of a start: the guard is taken, no thread is stored yet
  // ----

  /** Closes on another thread and gives it a moment, for a close that has to wait for the start. */
  private static void closeElsewhere(Runnable close) {
    try {
      Thread.ofVirtual().start(close).join(Duration.ofSeconds(1));
    } catch (InterruptedException interrupted) {
      throw new AssertionError("nobody interrupts this thread", interrupted);
    }
  }

  /** The close comes before the start: one thread runs, and the runner knows it. */
  @Test
  void aCloseDuringAStartOfTheDeadLetterRetryRunnerLosesNoThread() {
    var queue = new InMemoryDeadLetterQueue();
    var bus = mock(CommandBus.class);
    var duringTheStart = new AtomicBoolean();
    var threads = new RecordedThreads();
    var runner = new DeadLetterRetryRunner[1];
    when(bus.supportsIdempotentExecution())
        .thenAnswer(
            _ -> {
              if (duringTheStart.compareAndSet(true, false)) {
                closeElsewhere(runner[0]::close);
              }
              return true;
            });
    // Without the inbox window, start() asks the bus whether it has an inbox.
    runner[0] =
        DeadLetterRetryRunner.builder()
            .deadLetterQueue(queue)
            .commandBus(bus)
            .objectMapper(new ObjectMapper())
            .policy(DeadLetterRetryPolicy.DEFAULT)
            .commandTypeRegistry(DeadLetterRetryRunnerTest.typesOf())
            .leadership(threads)
            .pollInterval(TICK)
            .build();
    try {
      duringTheStart.set(true);
      runner[0].start();

      threads.await(1);
      assertThat(duringTheStart).as("the start asked the bus").isFalse();
      assertThat(runner[0].isStarted()).isTrue();
      assertThat(runner[0].isRunning()).isTrue();
      assertThatThrownBy(runner[0]::start).isInstanceOf(IllegalStateException.class);

      runner[0].close();
      assertThat(runner[0].isStarted()).isFalse();
      assertThat(threads.seen).hasSize(1).noneMatch(Thread::isAlive);
    } finally {
      runner[0].close();
      threads.awaitTheEndOfAll();
    }
  }

  /**
   * The compensation retry sweeper says that it may run before it writes the line of a
   * sampling-only start. A close at that line takes the word back, and the thread ends before its
   * first cycle.
   */
  @Test
  void aCloseDuringAStartOfTheCompensationRetrySweeperEndsTheThread() {
    var threads = new RecordedThreads();
    SagaStore store = mock(SagaStore.class);
    when(store.countByStatus(any(), any()))
        .thenAnswer(
            _ -> {
              threads.record();
              return 0L;
            });
    when(store.findCompensating(any(), any(), anyInt())).thenReturn(List.of());
    var logger = (Logger) LoggerFactory.getLogger(SagaCompensationRetrySweeper.class);
    var levelBefore = logger.getLevel();
    try (var sagas = new SagaStepLockFixture()) {
      var sweeper =
          SagaCompensationRetrySweeper.<SagaStepLockFixture.State>builder()
              .sagaRunner(sagas.runner)
              .sagaStore(store)
              .metrics(new RecordingStreamRuneMetrics())
              .compensationRetryEnabled(false)
              .retryInterval(TICK)
              .giveUpAfter(LoopHarness.HOUR)
              .build();
      var duringTheStart = new AtomicBoolean(true);
      var closer =
          new AppenderBase<ILoggingEvent>() {
            @Override
            protected void append(ILoggingEvent event) {
              if (event.getFormattedMessage().contains("sampling-only mode")
                  && duringTheStart.compareAndSet(true, false)) {
                closeElsewhere(sweeper::close);
              }
            }
          };
      closer.start();
      logger.setLevel(Level.INFO);
      logger.addAppender(closer);
      try {
        sweeper.start();
        assertThat(duringTheStart).as("the start wrote its line").isFalse();

        LoopHarness.awaitThat("the thread ends", () -> !sweeper.isAlive());
        assertThat(sweeper.isStarted()).isFalse();
        assertThat(threads.seen).isEmpty();

        sweeper.start();
        threads.await(1);
        assertThat(sweeper.isStarted()).isTrue();
        assertThat(sweeper.isAlive()).isTrue();
      } finally {
        logger.detachAppender(closer);
        logger.setLevel(levelBefore);
        sweeper.close();
        threads.awaitTheEndOfAll();
      }
    }
  }

  /** The threads of the loop, as a collaborator that every cycle asks sees them. */
  private static final class RecordedThreads extends ScriptedSubscriptionLeadership {
    final Set<Thread> seen = ConcurrentHashMap.newKeySet();

    RecordedThreads() {
      grant();
    }

    void record() {
      seen.add(Thread.currentThread());
    }

    @Override
    public Optional<Lease> tryAcquire(SubscriptionName consumerName) {
      record();
      return super.tryAcquire(consumerName);
    }

    void await(int threads) {
      LoopHarness.awaitThat(threads + " thread(s) of the loop", () -> seen.size() == threads);
    }

    void awaitTheEndOfAll() {
      seen.forEach(LoopHarness::awaitEnd);
    }
  }
}
