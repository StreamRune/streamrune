package org.streamrune.runtime;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.slf4j.LoggerFactory;
import org.streamrune.core.Command;
import org.streamrune.core.CommandBus;
import org.streamrune.core.DeadLetterQueue;
import org.streamrune.core.StreamRuneMetrics;
import org.streamrune.core.saga.SagaId;
import org.streamrune.core.saga.SagaStatus;
import org.streamrune.core.saga.SagaStore;
import org.streamrune.core.subscription.SubscriptionLeadership;
import org.streamrune.core.types.CommandId;
import org.streamrune.core.types.IdempotencyKey;
import org.streamrune.core.types.SubscriptionName;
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

  /** As {@link #timeouts(SagaStepLockFixture)}, with a parallelism and a step after each query. */
  private static SagaTimeoutRunner<State> timeouts(
      SagaStepLockFixture sagas, int parallelism, Runnable afterTheQuery) {
    return SagaTimeoutRunner.<State>builder()
        .decider(sagas.saga)
        .sagaStore(sagas.sagaStore)
        .commandBus(sagas.bus)
        .clock(sagas.clock)
        .sagaRunner(
            SagaRunner.<State>builder()
                .decider(sagas.saga)
                .startWhen(event -> event.event() instanceof Opened)
                .extractSagaId(
                    event -> SagaStepLockFixture.sagaOf(((Opened) event.event()).orderId()))
                .correlateByEventData((_, _) -> Optional.empty())
                .sagaStore(sagas.sagaStore)
                .commandBus(sagas.bus)
                .sagaDeadLetterStore(sagas.deadLetters)
                .clock(sagas.clock)
                .parallelism(parallelism)
                .build())
        .pollInterval(LoopHarness.HOUR)
        .metrics(
            new StreamRuneMetrics() {
              @Override
              public void recordSagaTimedOutBacklog(String sagaType, long count) {
                afterTheQuery.run();
              }
            })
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
   * A compensation on a claim worker closes the runner: the close asks for the stop, returns at
   * once without a warning, and the runner can be started again.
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
          .noneMatch(line -> line.contains("did not stop"));
      assertThat(runner.isStarted()).isFalse();
      var health = new BackgroundRelayHealthContributor();
      health.registerSagaTimeoutRunner(runner);
      assertThat(health.overallStatus()).isEqualTo(Status.UP);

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

  /**
   * A caller's thread that has finished its claim and leaves it only once a close is about to
   * interrupt it. The registry of the threads at work asks a thread for its hash code when it
   * leaves: that is where this one waits.
   */
  private static final class LeavingCaller extends Thread {

    private final Runnable poll;
    private final CountDownLatch leaving = new CountDownLatch(1);
    private final CountDownLatch goOn = new CountDownLatch(1);
    private volatile boolean claimDone;
    private volatile boolean returned;
    private volatile boolean interruptedAfterItsPoll;

    LeavingCaller(Runnable poll) {
      this.poll = poll;
    }

    @Override
    public void run() {
      poll.run();
      returned = true;
    }

    @Override
    public int hashCode() {
      if (claimDone && Thread.currentThread() == this) {
        leaving.countDown();
        LoopHarness.await("a close interrupts the thread", goOn);
      }
      return super.hashCode();
    }

    @Override
    public void interrupt() {
      if (Thread.currentThread() != this) {
        goOn.countDown();
        LoopHarness.awaitThat(
            "the poll returns, or waits for the close",
            () -> returned || getState() == Thread.State.BLOCKED);
        interruptedAfterItsPoll = returned;
      }
      super.interrupt();
    }
  }

  /** What the caller's thread does after its poll is none of the runner's: no close breaks it. */
  @Test
  void aCloseInterruptsNoCallerWhosePollHasReturned() {
    try (var sagas = new SagaStepLockFixture()) {
      openTimedOut(sagas, "1");
      var runner =
          SagaTimeoutRunner.<State>builder()
              .decider(sagas.saga)
              .sagaStore(sagas.sagaStore)
              .commandBus(sagas.bus)
              .clock(sagas.clock)
              .stepLock(new SagaStepLock())
              .pollInterval(LoopHarness.HOUR)
              .build();
      var caller = new LeavingCaller(runner::pollOnce);
      sagas.bus.runOnceBefore(Release.class, () -> caller.claimDone = true);
      caller.start();
      LoopHarness.await("the claim is done", caller.leaving);

      runner.close();

      LoopHarness.awaitEnd(caller);
      assertThat(caller.returned).isTrue();
      assertThat(caller.interruptedAfterItsPoll).isFalse();
      assertCompensated(sagas, "1");
    }
  }

  /** Nothing is claimed yet: a stop breaks the read of a saga that blocks, and does not wait. */
  @Test
  void aCloseBreaksTheReadOfASagaThatTheTimeoutRunnerHasNotClaimed() {
    try (var sagas = new SagaStepLockFixture()) {
      openTimedOut(sagas, "1");
      var reading = new CountDownLatch(1);
      SagaStore blocked =
          (SagaStore)
              Proxy.newProxyInstance(
                  SagaStore.class.getClassLoader(),
                  new Class<?>[] {SagaStore.class},
                  (_, method, args) -> {
                    if (method.getName().equals("load")) {
                      reading.countDown();
                      try {
                        Thread.sleep(LoopHarness.HOUR);
                      } catch (InterruptedException _) {
                        Thread.currentThread().interrupt();
                        throw new IllegalStateException("the connection was broken");
                      }
                    }
                    return method.invoke(sagas.sagaStore, args);
                  });
      var runner =
          SagaTimeoutRunner.<State>builder()
              .decider(sagas.saga)
              .sagaStore(blocked)
              .commandBus(sagas.bus)
              .clock(sagas.clock)
              .stepLock(new SagaStepLock())
              .pollInterval(LoopHarness.HOUR)
              .build();
      runner.start();
      LoopHarness.await("the runner reads the saga", reading);

      runner.close();

      assertThat(runner.isStarted()).isFalse();
      assertThat(warnings()).isEmpty();
    }
  }

  /**
   * A poll that a caller runs beside the poll thread is no part of the runner's own: a close lets
   * its claims finish and does not wait for them, and one that comes from such a claim waits for
   * the poll thread as any other caller's does.
   */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void aCloseDuringAPollOfACaller(boolean fromItsClaim) {
    try (var sagas = new SagaStepLockFixture()) {
      var hold = new Hold();
      var pollThread = new AtomicReference<Thread>();
      var runner =
          SagaTimeoutRunner.<State>builder()
              .decider(sagas.saga)
              .sagaStore(sagas.sagaStore)
              .commandBus(sagas.bus)
              .clock(sagas.clock)
              .sagaRunner(sagas.runner)
              .pollInterval(LoopHarness.HOUR)
              .metrics(
                  new StreamRuneMetrics() {
                    @Override
                    public void recordSagaTimedOutBacklog(String sagaType, long count) {
                      if (pollThread.compareAndSet(null, Thread.currentThread())) {
                        hold.stay();
                      }
                    }
                  })
              .build();
      runner.start();
      hold.awaitEntered();
      openTimedOut(sagas, "1", "2");
      var inFlight = new CountDownLatch(2);
      var compensation = new Hold();
      var interrupted = new AtomicInteger();
      var closer = new AtomicReference<Thread>();
      var endedAfterTheClose = new AtomicBoolean();
      Runnable close =
          () -> {
            closer.set(Thread.currentThread());
            runner.close();
            endedAfterTheClose.set(!pollThread.get().isAlive());
          };
      sagas.bus.beforeEveryCommand =
          command -> {
            if (command instanceof Release release) {
              inFlight.countDown();
              if (fromItsClaim && release.orderId().equals("1")) {
                LoopHarness.await("both compensations run", inFlight);
                close.run();
              }
              compensation.stay();
              if (Thread.currentThread().isInterrupted()) {
                interrupted.incrementAndGet();
              }
            }
          };
      var poll =
          CompletableFuture.runAsync(runner::pollOnce, task -> Thread.ofVirtual().start(task));
      LoopHarness.await("both compensations run", inFlight);
      if (!fromItsClaim) {
        Thread.ofVirtual().start(close);
      }
      LoopHarness.awaitThat(
          "the close waits for the poll thread",
          () -> closer.get() != null && closer.get().getState() == Thread.State.TIMED_WAITING);
      hold.release();

      LoopHarness.awaitThat(
          "the close returns, and the poll thread had ended by then", endedAfterTheClose::get);
      assertThat(runner.isStarted()).isFalse();
      assertThat(poll).isNotDone();
      compensation.release();
      assertThat(poll).succeedsWithin(LoopHarness.LIMIT);
      assertThat(interrupted).hasValue(0);
      assertThat(warnings()).isEmpty();
      assertCompensated(sagas, "1", "2");
    }
  }

  /**
   * The poll thread hangs, so the close waits for it. The caller's poll stops at once all the same:
   * the compensations in flight finish, uninterrupted, and it claims none of the other sagas.
   */
  @ParameterizedTest
  @ValueSource(ints = {1, 2})
  void aCloseStopsThePollOfACaller_beforeItWaitsForThePollThread(int parallelism) {
    try (var sagas = new SagaStepLockFixture()) {
      var hangs = new Hold();
      var first = new AtomicBoolean(true);
      var runner =
          timeouts(
              sagas,
              parallelism,
              () -> {
                if (first.compareAndSet(true, false)) {
                  hangs.stay();
                }
              });
      runner.start();
      hangs.awaitEntered();
      openTimedOut(sagas, "1", "2", "3", "4", "5", "6");
      var inFlight = new CountDownLatch(parallelism);
      var compensation = new Hold();
      var interrupted = new AtomicInteger();
      Set<String> claimed = ConcurrentHashMap.newKeySet();
      sagas.bus.beforeEveryCommand =
          command -> {
            if (command instanceof Release release) {
              claimed.add(release.orderId());
              inFlight.countDown();
              compensation.stay();
              if (Thread.currentThread().isInterrupted()) {
                interrupted.incrementAndGet();
              }
            }
          };
      var poll =
          CompletableFuture.runAsync(runner::pollOnce, task -> Thread.ofVirtual().start(task));
      LoopHarness.await("the claims of the caller's poll are at work", inFlight);
      Thread closer = Thread.ofVirtual().start(runner::close);
      LoopHarness.awaitThat(
          "the close waits for the poll thread",
          () -> closer.getState() == Thread.State.TIMED_WAITING);

      compensation.release();

      assertThat(poll).succeedsWithin(LoopHarness.LIMIT);
      assertThat(claimed).hasSize(parallelism);
      assertThat(interrupted).hasValue(0);
      assertCompensated(sagas, claimed.toArray(String[]::new));
      assertThat(closer.isAlive()).as("the close still waits for the poll thread").isTrue();
      hangs.release();
      LoopHarness.awaitEnd(closer);
      assertThat(runner.isStarted()).isFalse();

      runner.pollOnce(); // a poll that begins after the close runs in full
      assertCompensated(sagas, "1", "2", "3", "4", "5", "6");
    }
  }

  /** No claim is at work that an interrupt could reach: the caller's poll finds the stop itself. */
  @Test
  void aCloseDuringTheQueryOfACallersPoll_letsItClaimNothing() {
    try (var sagas = new SagaStepLockFixture()) {
      openTimedOut(sagas, "1", "2");
      var query = new Hold();
      var runner = timeouts(sagas, 2, query::stay);
      var poll =
          CompletableFuture.runAsync(runner::pollOnce, task -> Thread.ofVirtual().start(task));
      query.awaitEntered();

      runner.close();

      query.release();
      assertThat(poll).succeedsWithin(LoopHarness.LIMIT);
      assertThat(sagas.row("1").status()).isEqualTo(SagaStatus.RUNNING);
      assertThat(sagas.row("2").status()).isEqualTo(SagaStatus.RUNNING);
    }
  }

  /**
   * A command leaves the interrupt flag set on its claim worker. That worker claims no further
   * saga, whose database calls the flag would break; the next poll enforces their deadlines.
   */
  @Test
  void aClaimWorkerWithALeftOverInterruptClaimsNoFurtherSaga() {
    try (var sagas = new SagaStepLockFixture()) {
      String[] orders = {"1", "2", "3", "4", "5", "6", "7", "8"};
      openTimedOut(sagas, orders);
      var runner = timeouts(sagas, 2, () -> {});
      var bothAtWork = new CountDownLatch(2);
      var flagged = new AtomicReference<Thread>();
      Set<String> claimed = ConcurrentHashMap.newKeySet();
      sagas.bus.beforeEveryCommand =
          command -> {
            if (command instanceof Release release) {
              claimed.add(release.orderId());
              bothAtWork.countDown();
              LoopHarness.await("both workers have a saga", bothAtWork);
              if (flagged.compareAndSet(null, Thread.currentThread())) {
                Thread.currentThread().interrupt();
              } else if (flagged.get() != Thread.currentThread()) {
                // Leaves the rest of the page to the other worker.
                LoopHarness.awaitThat("that worker ends", () -> !flagged.get().isAlive());
              }
            }
          };

      runner.pollOnce();

      assertThat(claimed).hasSize(2);
      sagas.bus.beforeEveryCommand = null;
      // What the interrupt broke is picked up as a compensation that has stood still.
      sagas.clock.advance(SagaStepLockFixture.TIMEOUT.plusSeconds(1));
      runner.pollOnce();
      assertCompensated(sagas, orders);
    }
  }

  /**
   * A close lets the compensations in flight finish, every command of them, and claims no further
   * saga: on two workers, and on the poll thread itself.
   */
  @ParameterizedTest
  @ValueSource(ints = {1, 2})
  void aCloseLetsTheCompensationsOfTheTimeoutRunnerFinish(int parallelism) {
    try (var sagas = new SagaStepLockFixture()) {
      String[] orders = {"1", "2", "3", "4"};
      openTimedOut(sagas, orders);
      sagas.runner.applyParallelismSettings(new SagaParallelismSettings(parallelism, Map.of()));
      var runner = timeouts(sagas);
      var inFlight = new CountDownLatch(parallelism);
      var hold = new Hold();
      var interrupted = new AtomicInteger();
      sagas.bus.beforeEveryCommand =
          command -> {
            if (command instanceof Release) {
              inFlight.countDown();
              hold.stay();
            }
            if (Thread.currentThread().isInterrupted()) {
              interrupted.incrementAndGet();
            }
          };
      runner.start();
      LoopHarness.await("the compensations run", inFlight);

      LoopHarness.closeDuring(runner::close, hold);

      assertThat(runner.isStarted()).isFalse();
      assertThat(interrupted).hasValue(0);
      assertThat(warnings()).isEmpty();
      List<String> finished =
          Stream.of(orders)
              .filter(order -> sagas.row(order).status() == SagaStatus.COMPENSATED)
              .toList();
      assertThat(finished).hasSize(parallelism);
      assertCompensated(sagas, finished.toArray(String[]::new));
      for (String order : orders) {
        if (!finished.contains(order)) {
          assertThat(sagas.row(order).status()).isEqualTo(SagaStatus.RUNNING);
          assertThat(sagas.storedOrder(order)).containsExactly("Reserved");
        }
      }
    }
  }

  /** The same for an episode the timeout runner resumes because it has stood still. */
  @Test
  void aCloseLetsAResumedCompensationOfTheTimeoutRunnerFinish() {
    try (var sagas = new SagaStepLockFixture()) {
      openStuckInCompensation(sagas, "1");
      sagas.clock.advance(SagaStepLockFixture.TIMEOUT.plusSeconds(1));
      sagas.release.failure = null;
      clearTheLog();
      var runner = timeouts(sagas);
      var compensation = new Hold();
      var interrupted = new AtomicBoolean();
      sagas.bus.runOnceBefore(
          Release.class,
          () -> {
            compensation.stay();
            interrupted.set(Thread.currentThread().isInterrupted());
          });
      runner.start();
      compensation.awaitEntered();
      Thread closer = Thread.ofVirtual().start(runner::close);
      LoopHarness.awaitThat(
          "the close waits", () -> closer.getState() == Thread.State.TIMED_WAITING);

      compensation.release();

      LoopHarness.awaitEnd(closer);
      assertThat(interrupted).isFalse();
      assertThat(warnings()).isEmpty();
      assertCompensated(sagas, "1");
    }
  }

  /** A command that hangs holds a close for the bound; its outcome is stored when it returns. */
  @Test
  void aCloseGivesUpOnACompensationOfTheTimeoutRunnerThatHangs() {
    try (var sagas = new SagaStepLockFixture()) {
      openTimedOut(sagas, "1");
      var runner = timeouts(sagas);
      runner.stopJoinTimeoutMs(100);
      var hold = new Hold();
      sagas.bus.runOnceBefore(Release.class, hold::stay);
      runner.start();
      hold.awaitEntered();

      runner.close();

      assertThat(warnings())
          .singleElement()
          .satisfies(
              event ->
                  assertThat(event.getFormattedMessage())
                      .startsWith("SagaTimeoutRunner poll thread did not stop within 100ms"));
      assertThat(runner.isStarted()).isTrue();
      assertThat(runner.isAlive()).isTrue();

      hold.release();
      LoopHarness.awaitThat("the poll thread ends", () -> !runner.isAlive());
      assertCompensated(sagas, "1");
      runner.close();
      assertThat(runner.isStarted()).isFalse();
    }
  }

  /** The step a claim waits for may never return, so that wait is not held against a stop. */
  @Test
  void aCloseEndsTheWaitOfAClaimForAStepInFlight() {
    try (var sagas = new SagaStepLockFixture(new SagaStepLock(), LoopHarness.HOUR)) {
      openTimedOut(sagas, "1");
      SagaTimeoutRunner<State> runner = sagas.timeoutRunner;
      SagaId saga = SagaStepLockFixture.sagaOf("1");
      try (var _ = sagas.lock.enterStep(SagaStepLockFixture.TYPE, saga)) {
        for (int poll = 0; poll < SagaTimeoutRunner.DEFERRALS_BEFORE_WAITING; poll++) {
          runner.pollOnce();
        }
        runner.start();
        sagas.awaitWaitingFor("1", 1);

        runner.close(); // long before the claim wait has passed

        assertThat(runner.isStarted()).isFalse();
      }
      assertThat(sagas.row("1").status()).isEqualTo(SagaStatus.RUNNING);
      assertThat(sagas.storedOrder("1")).containsExactly("Reserved");
      assertThat(warnings()).isEmpty();
    }
  }

  private void clearTheLog() {
    synchronized (log) { // the monitor an appender appends under
      log.list.clear();
    }
  }

  /** Leaves the sagas in compensation: their first release fails. */
  private static void openStuckInCompensation(SagaStepLockFixture sagas, String... orders) {
    openTimedOut(sagas, orders);
    sagas.release.failure = () -> new IllegalStateException("the warehouse is down");
    sagas.timeoutRunner.pollOnce();
    for (String order : orders) {
      assertThat(sagas.row(order).status()).isEqualTo(SagaStatus.COMPENSATING);
    }
    sagas.clock.advance(Duration.ofMinutes(1));
  }

  /** A close lets the re-drive in flight finish and re-drives no further saga. */
  @Test
  void aCloseLetsAReDriveOfTheCompensationRetrySweeperFinish() {
    try (var sagas = new SagaStepLockFixture()) {
      openStuckInCompensation(sagas, "1", "2");
      sagas.release.failure = null;
      clearTheLog();
      var hold = new Hold();
      var interrupted = new AtomicInteger();
      sagas.bus.beforeEveryCommand =
          command -> {
            if (command instanceof Release) {
              hold.stay();
            }
            if (Thread.currentThread().isInterrupted()) {
              interrupted.incrementAndGet();
            }
          };
      sagas.sweeper.start();
      hold.awaitEntered();

      LoopHarness.closeDuring(sagas.sweeper::close, hold);

      assertThat(sagas.sweeper.isStarted()).isFalse();
      assertThat(interrupted).hasValue(0);
      assertThat(warnings()).isEmpty();
      List<String> finished =
          Stream.of("1", "2")
              .filter(order -> sagas.row(order).status() == SagaStatus.COMPENSATED)
              .toList();
      assertThat(finished).hasSize(1);
      assertCompensated(sagas, finished.getFirst());
      String left = finished.getFirst().equals("1") ? "2" : "1";
      assertThat(sagas.row(left).status()).isEqualTo(SagaStatus.COMPENSATING);
      assertThat(sagas.storedOrder(left)).doesNotContain("Released");
    }
  }

  /**
   * A command that hangs holds a close for the bound. The sweeper keeps its lease until the command
   * has returned and its outcome is stored, so no other process retries beside it.
   */
  @Test
  void aCloseGivesUpOnAReDriveThatHangs_andTheLeaseIsKeptUntilItEnds() {
    try (var sagas = new SagaStepLockFixture()) {
      openStuckInCompensation(sagas, "1");
      sagas.release.failure = null;
      clearTheLog();
      var lease = new DeadLetterRetryRunnerTest.FakeSingleActiveLeadership();
      SubscriptionLeadership elsewhere = lease.viewFor("second");
      var name =
          SubscriptionName.of(
              SagaCompensationRetrySweeper.CONSUMER_NAME_PREFIX + SagaStepLockFixture.TYPE.value());
      var sweeper =
          SagaCompensationRetrySweeper.<State>builder()
              .sagaRunner(sagas.runner)
              .sagaStore(sagas.sagaStore)
              .leadership(lease.viewFor("first"))
              .clock(sagas.clock)
              .retryInterval(Duration.ofSeconds(1))
              .build();
      sweeper.closeJoinTimeoutMs(100);
      var hold = new Hold();
      sagas.bus.runOnceBefore(Release.class, hold::stay);
      sweeper.start();
      hold.awaitEntered();

      sweeper.close();

      assertThat(warnings())
          .singleElement()
          .satisfies(
              event ->
                  assertThat(event.getFormattedMessage())
                      .startsWith("SagaCompensationRetrySweeper thread did not stop within 100ms"));
      assertThat(sweeper.isStarted()).isTrue();
      assertThat(sweeper.isAlive()).isTrue();
      assertThat(elsewhere.tryAcquire(name)).isEmpty();

      hold.release();
      LoopHarness.awaitThat("the sweep thread ends", () -> !sweeper.isAlive());
      assertCompensated(sagas, "1");
      assertThat(elsewhere.tryAcquire(name)).isPresent();
      sweeper.close();
      assertThat(sweeper.isStarted()).isFalse();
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
      openStuckInCompensation(sagas, "1");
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

  /**
   * The same for a sweeper at work, whoever closes it: a re-drive of the thread before is no reason
   * to give the saga up, also when that thread was still at it as the sweeper was started again.
   */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void aRestartedCompensationRetrySweeperTriesASagaPastTheHorizonAgain(boolean fromInside) {
    try (var sagas = new SagaStepLockFixture()) {
      openStuckInCompensation(sagas, "1");
      var reDrives = new AtomicInteger();
      sagas.bus.beforeEveryCommand =
          command -> {
            if (command instanceof Release && reDrives.incrementAndGet() == 1) {
              if (fromInside) {
                sagas.sweeper.close();
                sagas.sweeper.start();
              }
              sagas.clock.advance(Duration.ofHours(2));
              Thread.interrupted(); // the command fails for a reason of its own
              throw new IllegalStateException("the warehouse is still down");
            }
          };
      sagas.release.failure = null;
      sagas.sweeper.start();
      LoopHarness.awaitThat("the saga is re-driven", () -> reDrives.get() >= 1);
      if (!fromInside) {
        sagas.sweeper.close();
        sagas.sweeper.start();
      }
      LoopHarness.awaitThat(
          "the saga has ended", () -> sagas.row("1").status() != SagaStatus.COMPENSATING);
      sagas.sweeper.close();

      assertCompensated(sagas, "1");
      assertThat(reDrives).hasValue(2);
    }
  }
}
