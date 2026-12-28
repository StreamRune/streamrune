package org.streamrune.runtime;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.slf4j.LoggerFactory;
import org.streamrune.core.Command;
import org.streamrune.core.CommandBus;
import org.streamrune.core.DeadLetterQueue;
import org.streamrune.core.saga.SagaStatus;
import org.streamrune.core.types.CommandId;
import org.streamrune.core.types.IdempotencyKey;
import org.streamrune.runtime.BackgroundRelayHealthContributor.Status;
import org.streamrune.runtime.DeadLetterRetryRunner.RetryOutcome;
import org.streamrune.runtime.LoopHarness.Hold;
import org.streamrune.runtime.SagaStepLockFixture.Opened;
import org.streamrune.runtime.SagaStepLockFixture.Release;
import org.streamrune.runtime.SagaStepLockFixture.State;
import org.streamrune.test.InMemoryDeadLetterQueue;

/**
 * A close while a background loop is in the middle of its real work: a replayed command, the
 * start-up check of the dead-letter retry runner, a saga compensation.
 */
class LoopWorkInFlightTest {

  private final Logger logger = (Logger) LoggerFactory.getLogger("org.streamrune.runtime");
  private final ListAppender<ILoggingEvent> log = new ListAppender<>();

  @BeforeEach
  void captureTheLog() {
    log.start();
    logger.addAppender(log);
  }

  @AfterEach
  void releaseTheLog() {
    logger.detachAppender(log);
  }

  private List<ILoggingEvent> warnings() {
    synchronized (log) { // the monitor an appender appends under
      return log.list.stream().filter(event -> event.getLevel() == Level.WARN).toList();
    }
  }

  // ---- the dead-letter retry runner -------------------------------------------------------------

  /** An idempotent bus whose commands count themselves and then do what the test says. */
  private static CommandBus busRunning(AtomicInteger executions, Runnable command) {
    CommandBus bus = mock(CommandBus.class);
    when(bus.supportsIdempotentExecution()).thenReturn(true);
    org.mockito.stubbing.Answer<Object> answer =
        _ -> {
          executions.incrementAndGet();
          command.run();
          return null;
        };
    when(bus.execute(any(Command.class))).thenAnswer(answer);
    when(bus.execute(any(Command.class), any(IdempotencyKey.class))).thenAnswer(answer);
    return bus;
  }

  /**
   * Two processes, one queue, one lease. The close of the first one gives up on a command that does
   * not return and keeps the lease, so the second one replays nothing beside it. Once the command
   * has returned, the second one takes over.
   */
  @Test
  void aCloseThatGaveUpOnAReplayKeepsOtherProcessesOutUntilItReturns() {
    var queue = new InMemoryDeadLetterQueue();
    LoopHarness.publishDeadLetter(queue, "c1", IdempotencyKey.of("c1"));
    var hold = new Hold();
    var executions = new AtomicInteger();
    var elsewhere = new AtomicInteger();
    var lease = new DeadLetterRetryRunnerTest.FakeSingleActiveLeadership();
    var first =
        LoopHarness.deadLetterRunner(queue, busRunning(executions, hold::stay))
            .leadership(lease.viewFor("first"))
            .build();
    var second =
        LoopHarness.deadLetterRunner(queue, busRunning(elsewhere, () -> {}))
            .leadership(lease.viewFor("second"))
            .build();
    first.closeJoinTimeoutMs(100);
    try {
      first.start();
      hold.awaitEntered();
      second.pollCycle();
      assertThat(elsewhere).as("while the first process leads").hasValue(0);

      first.close();
      second.pollCycle();

      assertThat(elsewhere).as("beside the command that has not returned").hasValue(0);
      assertThat(executions).hasValue(1);

      LoopHarness.publishDeadLetter(queue, "c2", IdempotencyKey.of("c2"));
      hold.release();
      LoopHarness.awaitThat("the first process ends", () -> !first.isRunning());
      second.pollCycle();
      assertThat(elsewhere).as("only the entry that is left").hasValue(1);
      assertThat(executions).hasValue(1);
      assertThat(queue.all()).isEmpty();
    } finally {
      hold.release();
      first.closeJoinTimeoutMs(LoopHarness.LIMIT.toMillis());
      first.close();
    }
    assertThat(first.isStarted()).isFalse();
  }

  /** A close does not wait for a replay an operator asked for: that caller holds its result. */
  @Test
  void aCloseDoesNotWaitForAReplayOnDemand() throws Exception {
    var queue = new InMemoryDeadLetterQueue();
    LoopHarness.publishDeadLetter(queue, "c1", null); // the schedule leaves it to an operator
    var hold = new Hold();
    var runner =
        LoopHarness.deadLetterRunner(queue, busRunning(new AtomicInteger(), hold::stay)).build();
    runner.start();
    var outcome =
        CompletableFuture.supplyAsync(
            () -> runner.retry(CommandId.of("c1"), true), task -> Thread.ofVirtual().start(task));
    try {
      hold.awaitEntered();

      runner.close();

      assertThat(runner.isStarted()).isFalse();
      assertThat(outcome).isNotDone();
    } finally {
      hold.release();
    }
    assertThat(outcome.get(LoopHarness.LIMIT.toSeconds(), TimeUnit.SECONDS))
        .isEqualTo(RetryOutcome.REPLAYED);
    assertThat(queue.all()).isEmpty();
  }

  /** The stop cuts the read of the check short, which is no failure to report. */
  @Test
  void aCloseDuringTheStartUpCheckIsNotReported() {
    var inTheCheck = new CountDownLatch(1);
    DeadLetterQueue queue = mock(DeadLetterQueue.class);
    when(queue.storedCommandTypes())
        .thenAnswer(
            _ -> {
              inTheCheck.countDown();
              breakOnTheInterrupt();
              return Set.of();
            });
    var runner =
        LoopHarness.deadLetterRunner(queue, busRunning(new AtomicInteger(), () -> {})).build();
    runner.start();
    LoopHarness.await("the check reads", inTheCheck);

    runner.close();

    assertThat(runner.isStarted()).isFalse();
    assertThat(warnings()).isEmpty();
  }

  /** What a database call on a virtual thread does when its thread is interrupted. */
  private static void breakOnTheInterrupt() {
    try {
      Thread.sleep(LoopHarness.HOUR);
    } catch (InterruptedException interrupt) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException("the connection was broken by the interrupt", interrupt);
    }
  }

  // ---- the two saga loops -----------------------------------------------------------------------

  private static SagaTimeoutRunner<State> timeouts(SagaStepLockFixture sagas) {
    return SagaTimeoutRunner.<State>builder()
        .decider(sagas.saga)
        .sagaStore(sagas.sagaStore)
        .commandBus(sagas.bus)
        .clock(sagas.clock)
        .sagaRunner(sagas.runner)
        .pollInterval(LoopHarness.HOUR)
        .build();
  }

  /** Opens sagas whose deadlines have all passed. */
  private static void openTimedOut(SagaStepLockFixture sagas, String... orders) {
    for (String order : orders) {
      sagas.deliver(sagas.append(new Opened(order)));
    }
    sagas.clock.advance(SagaStepLockFixture.TIMEOUT.plusSeconds(1));
  }

  private static void assertCompensated(SagaStepLockFixture sagas, String... orders) {
    for (String order : orders) {
      assertThat(sagas.row(order).status()).isEqualTo(SagaStatus.COMPENSATED);
      assertThat(sagas.storedOrder(order))
          .containsExactlyInAnyOrder("Reserved", "Released", "Refunded");
    }
  }

  /**
   * A compensation on a claim worker closes the runner. The close takes the worker for another
   * thread, interrupts it — itself — and so ends its own wait at once with the warning of a stuck
   * thread; the runner stays started, with no thread, until it is closed again. This is not
   * intended.
   */
  @Test
  void aCompensationThatClosesTheTimeoutRunner() {
    try (var sagas = new SagaStepLockFixture()) {
      openTimedOut(sagas, "1", "2");
      var runner = timeouts(sagas);
      var worker = new AtomicReference<String>();
      var closed = new CountDownLatch(1);
      sagas.bus.beforeEveryCommand =
          command -> {
            if (command instanceof Release release && release.orderId().equals("1")) {
              worker.set(Thread.currentThread().getName());
              runner.close();
              closed.countDown();
            }
          };
      runner.start();
      LoopHarness.await(
          "the compensation closed the runner", closed); // less than the bound of 30 s
      LoopHarness.awaitThat("the poll thread ends", () -> !runner.isAlive());

      assertThat(worker.get()).startsWith("saga-timeout-state-claim-");
      assertThat(warnings())
          .extracting(ILoggingEvent::getFormattedMessage)
          .filteredOn(line -> line.contains("did not stop within 30000ms"))
          .hasSize(1);
      assertThat(runner.isStarted()).isTrue();
      var health = new BackgroundRelayHealthContributor();
      health.registerSagaTimeoutRunner(runner);
      assertThat(health.overallStatus()).isEqualTo(Status.DOWN);
      assertThatThrownBy(runner::start).isInstanceOf(IllegalStateException.class);

      sagas.bus.beforeEveryCommand = null;
      runner.close();
      assertThat(runner.isStarted()).isFalse();
    }
  }

  /**
   * A close breaks the compensation commands in flight. The sagas stay in compensation and the log
   * carries a stack trace for an ordinary shutdown; the next start compensates each once.
   */
  @Test
  void aCloseDuringTheCompensationsOfTheTimeoutRunnerBreaksThem() {
    try (var sagas = new SagaStepLockFixture()) {
      openTimedOut(sagas, "1", "2");
      var runner = timeouts(sagas);
      var inFlight = new CountDownLatch(2);
      sagas.bus.beforeEveryCommand =
          command -> {
            if (command instanceof Release) {
              inFlight.countDown();
              breakOnTheInterrupt();
            }
          };
      runner.start();
      LoopHarness.await("both compensations run", inFlight);

      runner.close();

      assertThat(runner.isStarted()).isFalse();
      assertThat(sagas.row("1").status()).isEqualTo(SagaStatus.COMPENSATING);
      assertThat(sagas.row("2").status()).isEqualTo(SagaStatus.COMPENSATING);
      assertThat(warnings()).anyMatch(event -> event.getThrowableProxy() != null);

      sagas.bus.beforeEveryCommand = null;
      sagas.clock.advance(SagaStepLockFixture.TIMEOUT.plusSeconds(1));
      runner.start();
      LoopHarness.awaitThat(
          "both are compensated",
          () ->
              sagas.row("1").status() == SagaStatus.COMPENSATED
                  && sagas.row("2").status() == SagaStatus.COMPENSATED);
      runner.close();
      assertCompensated(sagas, "1", "2");
    }
  }

  /** Leaves the saga of order 1 in compensation: its first release fails. */
  private static void openStuckInCompensation(SagaStepLockFixture sagas) {
    openTimedOut(sagas, "1");
    sagas.release.failure = () -> new IllegalStateException("the warehouse is down");
    sagas.timeoutRunner.pollOnce();
    assertThat(sagas.row("1").status()).isEqualTo(SagaStatus.COMPENSATING);
    sagas.clock.advance(Duration.ofMinutes(1));
  }

  @Test
  void aCloseDuringAReDriveOfTheCompensationRetrySweeperBreaksIt() {
    try (var sagas = new SagaStepLockFixture()) {
      openStuckInCompensation(sagas);
      sagas.release.failure = null;
      synchronized (log) {
        log.list.clear();
      }
      var inFlight = new CountDownLatch(1);
      sagas.bus.beforeEveryCommand =
          command -> {
            if (command instanceof Release) {
              inFlight.countDown();
              breakOnTheInterrupt();
            }
          };
      sagas.sweeper.start();
      LoopHarness.await("the re-drive runs", inFlight);

      sagas.sweeper.close();

      assertThat(sagas.sweeper.isStarted()).isFalse();
      assertThat(sagas.row("1").status()).isEqualTo(SagaStatus.COMPENSATING);
      assertThat(warnings()).anyMatch(event -> event.getThrowableProxy() != null);

      sagas.bus.beforeEveryCommand = null;
      sagas.clock.advance(Duration.ofMinutes(1));
      sagas.sweeper.start();
      LoopHarness.awaitThat(
          "it is compensated", () -> sagas.row("1").status() == SagaStatus.COMPENSATED);
      sagas.sweeper.close();
      assertCompensated(sagas, "1");
    }
  }

  /**
   * A saga past the give-up horizon is given up once a re-drive of the cycle before has failed. A
   * close forgets that re-drive, so the first cycle after it tries the saga again.
   */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void aCloseForgetsWhatTheCompensationRetrySweeperReDrove(boolean closedBetween) {
    try (var sagas = new SagaStepLockFixture()) {
      openStuckInCompensation(sagas);
      sagas.sweeper.sweepOnce();
      assertThat(sagas.row("1").status()).isEqualTo(SagaStatus.COMPENSATING);
      sagas.clock.advance(Duration.ofHours(2));

      if (closedBetween) {
        sagas.sweeper.close();
      }
      sagas.sweeper.sweepOnce();

      assertThat(sagas.row("1").status())
          .isEqualTo(closedBetween ? SagaStatus.COMPENSATING : SagaStatus.FAULTED);
    }
  }
}
