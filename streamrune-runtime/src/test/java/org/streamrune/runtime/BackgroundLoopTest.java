package org.streamrune.runtime;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Supplier;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import org.streamrune.runtime.LoopHarness.Hold;

/**
 * The lifecycle of {@link BackgroundLoop}: starts, stops and restarts that meet each other, a stop
 * that gives up, and a thread that ends without a stop.
 */
class BackgroundLoopTest {

  private static final Duration SHORT = Duration.ofMillis(50);

  /** Longer than any wait of a test, so a close that waits it out fails the test. */
  private static final Duration LONG = Duration.ofMinutes(1);

  @FunctionalInterface
  private interface Round {
    void run(int number, BackgroundLoop.Run run);
  }

  private final Logger logger = (Logger) LoggerFactory.getLogger("org.streamrune.runtime");
  private final ListAppender<ILoggingEvent> log = new ListAppender<>();

  /** What the threads of the loop did, in order: "round n" and "ended". */
  private final List<String> events = new CopyOnWriteArrayList<>();

  private final List<Thread> roundThreads = new CopyOnWriteArrayList<>();
  private final List<BackgroundLoop.Run> runs = new CopyOnWriteArrayList<>();
  private final AtomicInteger rounds = new AtomicInteger();
  private final AtomicInteger ends = new AtomicInteger();
  private final List<Hold> holds = new ArrayList<>();

  private volatile Duration stopTimeout = LONG;

  /** What a thread does that is about to wait for another one, and has asked how long. */
  private volatile Runnable beforeAWait = () -> {};

  private volatile Round round = (_, _) -> {};
  private volatile Runnable atTheBeginning = () -> {};
  private volatile Runnable atTheEnd = () -> {};
  private volatile Runnable atAnUnstartedClose = () -> {};
  private volatile Supplier<Map<Thread, InterruptDeferral>> helpers = Map::of;
  private Duration interval = LoopHarness.HOUR;
  private BackgroundLoop loop;

  @BeforeEach
  void captureTheLog() {
    log.start();
    logger.addAppender(log);
  }

  @AfterEach
  void stopTheLoop() {
    try {
      holds.forEach(Hold::release);
      if (loop != null) {
        loop.close();
      }
      roundThreads.forEach(LoopHarness::awaitEnd);
    } finally {
      logger.detachAppender(log);
    }
  }

  private BackgroundLoop loop() {
    loop =
        new BackgroundLoop(
            "TestLoop",
            "test-loop",
            "The test loop did not stop",
            () -> {
              beforeAWait.run();
              return stopTimeout;
            },
            goesOn ->
                new ResilientPollLoop(
                    "test-loop", goesOn, () -> interval, interval, LoopHarness.HOUR),
            new BackgroundLoop.Work() {
              @Override
              public void begins() {
                atTheBeginning.run();
              }

              @Override
              public void round(BackgroundLoop.Run run) {
                int number = rounds.incrementAndGet();
                events.add("round " + number);
                runs.add(run);
                roundThreads.add(Thread.currentThread());
                round.run(number, run);
              }

              @Override
              public Map<Thread, InterruptDeferral> helpers() {
                return helpers.get();
              }

              @Override
              public void ended() {
                events.add("ended");
                ends.incrementAndGet();
                atTheEnd.run();
              }

              @Override
              public void closedUnstarted() {
                events.add("closed unstarted");
                atAnUnstartedClose.run();
              }
            });
    return loop;
  }

  private Hold hold() {
    var hold = new Hold();
    holds.add(hold);
    return hold;
  }

  private Thread awaitRound(int number) {
    LoopHarness.awaitThat("round " + number, () -> roundThreads.size() >= number);
    return roundThreads.get(number - 1);
  }

  private static Thread onAnotherThread(Runnable call) {
    return Thread.ofVirtual().start(call);
  }

  private static void awaitWaiting(String what, Thread thread) {
    LoopHarness.awaitThat(
        what,
        () ->
            thread.getState() == Thread.State.WAITING
                || thread.getState() == Thread.State.TIMED_WAITING);
  }

  private List<String> complaints() {
    synchronized (log) { // the monitor an appender appends under
      return log.list.stream()
          .filter(event -> event.getLevel().isGreaterOrEqual(Level.WARN))
          .map(ILoggingEvent::getFormattedMessage)
          .toList();
    }
  }

  /** The first round closes the loop from inside and stays, so its thread is still ending. */
  private Hold startAndCloseFromInside() {
    Hold hold = hold();
    round =
        (number, _) -> {
          if (number == 1) {
            loop.close();
            hold.stay();
          }
        };
    loop().start();
    hold.awaitEntered();
    return hold;
  }

  // --- the plain cases ---

  @Test
  void startsClosesAndStartsAgain() {
    loop();
    assertThat(loop.isStarted()).isFalse();
    assertThat(loop.isAlive()).isFalse();
    loop.close();

    loop.start();
    Thread first = awaitRound(1);
    assertThat(first.isVirtual()).isTrue();
    assertThat(first.getName()).isEqualTo("test-loop");
    assertThat(loop.isStarted()).isTrue();
    assertThat(loop.isAlive()).isTrue();
    assertThatThrownBy(loop::start)
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("TestLoop already started — call start() exactly once");

    loop.close();
    assertThat(first.isAlive()).isFalse();
    assertThat(loop.isStarted()).isFalse();
    assertThat(loop.isAlive()).isFalse();

    loop.start();
    assertThat(awaitRound(2)).isNotEqualTo(first);
    loop.close();
    assertThat(events).containsExactly("closed unstarted", "round 1", "ended", "round 2", "ended");
    assertThat(complaints()).isEmpty();
  }

  /** A start that comes meanwhile waits, so what the step gives back is not the new run's. */
  @Test
  void aCloseOfALoopThatWasNeverStartedDoesItsStepBeforeAnyStart() {
    Hold hold = hold();
    var interruptedInTheStep = new AtomicBoolean(true);
    var interruptedAfterwards = new AtomicBoolean();
    atAnUnstartedClose =
        () -> {
          interruptedInTheStep.set(Thread.currentThread().isInterrupted());
          hold.stay();
        };
    loop();
    Thread closer =
        onAnotherThread(
            () -> {
              Thread.currentThread().interrupt();
              loop.close();
              interruptedAfterwards.set(Thread.currentThread().isInterrupted());
            });
    hold.awaitEntered();
    Thread starter = onAnotherThread(loop::start);
    awaitWaiting("the start waits for the close", starter);
    assertThat(loop.isStarted()).isFalse();

    hold.release();
    LoopHarness.awaitEnd(starter);
    LoopHarness.awaitEnd(closer);
    awaitRound(1);

    assertThat(events).containsExactly("closed unstarted", "round 1");
    assertThat(interruptedInTheStep).isFalse();
    assertThat(interruptedAfterwards).isTrue();
  }

  /** The work asks on the thread of the loop, and another thread that does the same work asks. */
  @Test
  void theRunOfTheCallerIsItsOwnOnAThreadOfTheLoopOnly() {
    var own = new AtomicReference<BackgroundLoop.Run>();
    var given = new AtomicReference<BackgroundLoop.Run>();
    Hold hold = hold();
    round =
        (_, run) -> {
          loop.close();
          own.set(loop.runOfTheCaller());
          given.set(run);
          hold.stay();
        };
    loop().start();
    hold.awaitEntered();

    assertThat(own.get()).isSameAs(given.get());
    assertThat(own.get().stopRequested()).isTrue();
    assertThat(loop.runOfTheCaller()).isNotSameAs(own.get());
    assertThat(loop.runOfTheCaller().stopRequested()).isFalse();
  }

  @Test
  void aFailedRoundIsCountedAndTriedAgain() {
    interval = Duration.ofMillis(1);
    var countedAtTheSecond = new AtomicInteger();
    Hold hold = hold();
    round =
        (number, _) -> {
          if (number == 1) {
            throw new IllegalStateException("the store is down");
          }
          if (number == 2) {
            countedAtTheSecond.set(loop.pollLoop().consecutiveFailures());
          }
          if (number == 3) {
            hold.stay();
          }
        };
    loop().start();
    hold.awaitEntered();

    assertThat(countedAtTheSecond).hasValue(1);
    assertThat(loop.pollLoop().consecutiveFailures()).isZero();
    assertThat(ends).hasValue(0);
  }

  // --- a start and closes from outside ---

  /** Whatever comes first: no thread runs that the loop does not know, and none is lost. */
  @RepeatedTest(50)
  void aStartRacingAClose() throws Exception {
    interval = Duration.ofMillis(1);
    loop();
    var barrier = new CyclicBarrier(2);
    Thread closer =
        onAnotherThread(
            () -> {
              meet(barrier);
              loop.close();
            });
    meet(barrier);
    loop.start();
    LoopHarness.awaitEnd(closer);

    if (loop.isStarted()) {
      assertThat(loop.isAlive()).as("the close came first").isTrue();
      assertThat(ends).hasValue(0);
    } else {
      assertThat(ends).as("the close has waited for the thread").hasValue(1);
    }

    loop.close();
    assertThat(ends).hasValue(1);
    assertThat(complaints()).isEmpty();
  }

  private static void meet(CyclicBarrier barrier) {
    try {
      barrier.await();
    } catch (Exception e) {
      throw new AssertionError("the other thread did not come", e);
    }
  }

  /** The start is held after the run is stored and before its thread is started. */
  @Test
  void aCloseThatMeetsAStartWaitsForItAndEndsTheThread() {
    Hold startHeld = hold();
    loop()
        .threadStarter(
            thread -> {
              startHeld.stay();
              thread.start();
            });
    Thread starter = onAnotherThread(loop::start);
    startHeld.awaitEntered();
    var nothingLeft = new AtomicReference<Boolean>();
    Thread closer = onAnotherThread(() -> nothingLeft.set(loop.close()));
    awaitWaiting("the close waits for the start", closer);

    startHeld.release();
    LoopHarness.awaitEnd(starter);
    LoopHarness.awaitEnd(closer);

    assertThat(nothingLeft).hasValue(true);
    assertThat(ends).as("the thread was started and has ended").hasValue(1);
    assertThat(loop.isStarted()).isFalse();
    assertThat(complaints()).isEmpty();
  }

  /** The thread runs and ends before the start returns. */
  @Test
  void aThreadThatClosesTheLoopWhileItIsBeingStartedFindsItsRun() {
    round = (_, _) -> loop.close();
    loop()
        .threadStarter(
            thread -> {
              thread.start();
              LoopHarness.awaitEnd(thread);
            });

    loop.start();

    assertThat(rounds).hasValue(1);
    assertThat(loop.isStarted()).isFalse();
  }

  @Test
  void aThreadThatCannotBeStartedLeavesTheLoopStopped() {
    loop()
        .threadStarter(
            _ -> {
              throw new OutOfMemoryError("no thread");
            });
    assertThatThrownBy(loop::start).isInstanceOf(OutOfMemoryError.class);

    assertThat(loop.isStarted()).isFalse();
    assertThat(loop.close()).isTrue();
    loop.threadStarter(Thread::start);
    loop.start();
    awaitRound(1);
  }

  @Test
  void aStartThatMeetsAWaitingCloseWaitsForIt_unlessItAsksFirst() {
    Hold hold = hold();
    round =
        (number, _) -> {
          if (number == 1) {
            hold.stay();
          }
        };
    loop().start();
    hold.awaitEntered();
    Thread closer = onAnotherThread(loop::close);
    hold.awaitInterrupted();

    assertThatThrownBy(loop::refuseIfStarted)
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("already started");
    Thread starter = onAnotherThread(loop::start);
    awaitWaiting("the start waits for the close", starter);
    assertThat(rounds).hasValue(1);

    hold.release();
    LoopHarness.awaitEnd(closer);
    LoopHarness.awaitEnd(starter);
    awaitRound(2);
    assertThat(loop.isStarted()).isTrue();
    assertThat(events).containsExactly("round 1", "ended", "round 2");
  }

  @Test
  void twoClosesBothReturnAfterTheThreadHasEnded() {
    Hold hold = hold();
    round = (_, _) -> hold.stay();
    loop().start();
    hold.awaitEntered();
    Thread thread = awaitRound(1);
    var aliveAfterAClose = new CopyOnWriteArrayList<Boolean>();
    Runnable close =
        () -> {
          loop.close();
          aliveAfterAClose.add(thread.isAlive());
        };

    Thread first = onAnotherThread(close);
    hold.awaitInterrupted();
    Thread second = onAnotherThread(close);
    awaitWaiting("the second close waits", second);
    assertThat(aliveAfterAClose).isEmpty();

    hold.release();
    LoopHarness.awaitEnd(first);
    LoopHarness.awaitEnd(second);
    assertThat(aliveAfterAClose).containsExactly(false, false);
    assertThat(complaints()).isEmpty();
  }

  @Test
  void aStopThatGaveUpKeepsTheLoopStartedUntilALaterCloseFindsTheThreadEnded() {
    stopTimeout = SHORT;
    Hold hold = hold();
    round =
        (number, _) -> {
          if (number == 1) {
            hold.stay();
          }
        };
    loop().start();
    hold.awaitEntered();
    Thread held = awaitRound(1);

    loop.close();

    assertThat(complaints())
        .containsExactly(
            "The test loop did not stop within 50ms of close(); it may still be at work, and"
                + " cannot be started again until a later close() finds its thread ended");
    assertThat(loop.isStarted()).isTrue();
    assertThat(loop.isAlive()).isTrue();
    assertThat(ends).as("what the work holds is not given back under it").hasValue(0);
    assertThatThrownBy(loop::start).isInstanceOf(IllegalStateException.class);

    hold.release();
    LoopHarness.awaitEnd(held);
    assertThatThrownBy(loop::start).isInstanceOf(IllegalStateException.class);
    loop.close();
    assertThat(loop.isStarted()).isFalse();
    loop.start();
    awaitRound(2);
    assertThat(complaints()).hasSize(1);
  }

  @Test
  void aCloserThatIsInterruptedStopsWaitingAndSaysSo() {
    Hold hold = hold();
    round = (_, _) -> hold.stay();
    loop().start();
    hold.awaitEntered();
    var interruptKept = new AtomicBoolean();
    Thread closer =
        onAnotherThread(
            () -> {
              loop.close();
              interruptKept.set(Thread.currentThread().isInterrupted());
            });
    hold.awaitInterrupted();

    closer.interrupt();
    LoopHarness.awaitEnd(closer);

    assertThat(interruptKept).isTrue();
    assertThat(loop.isStarted()).isTrue();
    assertThat(complaints())
        .singleElement()
        .asString()
        .startsWith(
            "The test loop did not stop before the thread that called close() was interrupted")
        .doesNotContain("within");
  }

  @Test
  void anInterruptedCloserOfAThreadThatHasEndedReportsNothing() {
    round =
        (_, _) -> {
          throw new AssertionError("a bug that is no exception");
        };
    loop().start();
    LoopHarness.awaitEnd(awaitRound(1));

    LoopHarness.awaitEnd(
        onAnotherThread(
            () -> {
              Thread.currentThread().interrupt();
              loop.close();
            }));

    assertThat(loop.isStarted()).isFalse();
    assertThat(complaints()).as("the error of the round alone").hasSize(1);
  }

  // --- the wait of a later close ---

  @Test
  void aLaterCloseWaitsForWhatIsLeftOfTheBoundAndForASecondAtLeast() {
    Duration bound = Duration.ofSeconds(30);
    assertThat(BackgroundLoop.waitOfAClose(bound, Duration.ZERO)).isEqualTo(bound);
    assertThat(BackgroundLoop.waitOfAClose(bound, Duration.ofSeconds(10)))
        .isEqualTo(Duration.ofSeconds(20));
    assertThat(BackgroundLoop.waitOfAClose(bound, bound)).isEqualTo(Duration.ofSeconds(1));
    assertThat(BackgroundLoop.waitOfAClose(bound, Duration.ofDays(1)))
        .isEqualTo(Duration.ofSeconds(1));
    assertThat(BackgroundLoop.waitOfAClose(SHORT, Duration.ofDays(1))).isEqualTo(SHORT);
  }

  /** The bound counts from the first close: a second full wait would take at least the bound. */
  @Test
  void aSecondCloseOfAHungRunDoesNotWaitTheWholeBoundAgain() {
    stopTimeout = Duration.ofSeconds(3);
    Hold hold = hold();
    round = (_, _) -> hold.stay();
    loop().start();
    hold.awaitEntered();
    assertThat(loop.close()).isFalse();

    long before = System.nanoTime();
    assertThat(loop.close()).isFalse();

    assertThat(Duration.ofNanos(System.nanoTime() - before)).isLessThan(stopTimeout);
    assertThat(complaints()).hasSize(2);
    assertThat(complaints().getFirst()).contains("did not stop within 3000ms of close()");
    assertThat(complaints().getLast())
        .as("the time that close has waited")
        .contains("did not stop within 1000ms of close()");
    assertThat(loop.isStarted()).isTrue();
  }

  /** The bound is used up when the second interrupt arrives; the thread still gets its time. */
  @Test
  void aSecondCloseGivesWorkThatObeysItsInterruptTheTimeToEnd() {
    stopTimeout = Duration.ofMillis(500);
    var never = new CountDownLatch(1);
    round =
        (_, _) -> {
          for (int interrupts = 0; interrupts < 2; ) {
            try {
              never.await();
            } catch (InterruptedException _) {
              interrupts++;
            }
          }
        };
    loop().start();
    awaitRound(1);
    assertThat(loop.close()).isFalse();

    assertThat(loop.close()).isTrue();

    assertThat(loop.isStarted()).isFalse();
    assertThat(complaints()).hasSize(1);
  }

  // --- a request to stop ahead of the close ---

  @Test
  void aRequestToStopReturnsWhileTheWorkHangs_andItsCloseKeepsTheLoopStarted() {
    stopTimeout = Duration.ofSeconds(1);
    Hold hold = hold();
    round = (_, _) -> hold.stay();
    loop().start();
    hold.awaitEntered();

    long asked = System.nanoTime();
    loop.askToStop();
    assertThat(Duration.ofNanos(System.nanoTime() - asked)).isLessThan(stopTimeout);
    hold.awaitInterrupted();
    assertThat(loop.isStarted()).as("its thread is at work").isTrue();
    assertThatThrownBy(loop::start).isInstanceOf(IllegalStateException.class);

    LoopHarness.awaitThat(
        "the stop timeout is over",
        () -> System.nanoTime() - asked > stopTimeout.toNanos() + 1_000_000);
    assertThat(loop.close()).isFalse();
    assertThat(complaints())
        .singleElement()
        .asString()
        .startsWith("The test loop did not stop within ")
        .contains("ms of the request to stop; ");

    long again = System.nanoTime();
    assertThat(loop.close()).isFalse();
    assertThat(Duration.ofNanos(System.nanoTime() - again))
        .as("a later close gives the thread its second")
        .isGreaterThanOrEqualTo(Duration.ofSeconds(1));
  }

  /** The fastest of five: each would take the second of a later close, a stall slows one or two. */
  @Test
  void aCloseWithNothingLeftOfTheBoundAddsNoSecondOfItsOwn() {
    stopTimeout = Duration.ofSeconds(1);
    Duration fastest = LONG;
    for (int attempt = 0; attempt < 5; attempt++) {
      Hold hold = hold();
      round = (_, _) -> hold.stay();
      loop().start();
      hold.awaitEntered();
      loop.askToStop();
      long asked = System.nanoTime();
      LoopHarness.awaitThat(
          "the stop timeout is over", () -> System.nanoTime() - asked > stopTimeout.toNanos());

      long closing = System.nanoTime();
      assertThat(loop.close()).isFalse();
      Duration close = Duration.ofNanos(System.nanoTime() - closing);
      fastest = close.compareTo(fastest) < 0 ? close : fastest;
    }

    assertThat(fastest).isLessThan(Duration.ofMillis(900));
  }

  @Test
  void aCloseAfterARequestToStopStillWaitsForTheWork() {
    Hold hold = hold();
    round =
        (number, _) -> {
          if (number == 1) {
            hold.stay();
          }
        };
    loop().start();
    hold.awaitEntered();
    loop.askToStop();
    Thread closer = onAnotherThread(loop::close);
    awaitWaiting("the closer waits", closer);
    assertThat(ends).hasValue(0);

    hold.release();
    LoopHarness.awaitEnd(closer);

    assertThat(ends).hasValue(1);
    assertThat(complaints()).isEmpty();
    loop.start();
    awaitRound(2);
  }

  @Test
  void aLoopThatEndedAfterTheRequestReadsAsStopped_andItsCloseAllowsARestart() {
    loop().start();
    Thread asked = awaitRound(1);

    loop.askToStop();
    LoopHarness.awaitEnd(asked);

    assertThat(loop.isStarted()).isFalse();
    assertThat(loop.close()).isTrue();
    loop.start();
    awaitRound(2);
    assertThat(loop.isStarted()).isTrue();
    assertThat(complaints()).isEmpty();
  }

  @Test
  void aRequestToStopChangesNothingOnALoopThatIsNotStarted() {
    loop().askToStop();

    assertThat(events).isEmpty();
    loop.start();
    awaitRound(1);
    assertThat(loop.isStarted()).isTrue();
  }

  @Test
  void aRequestToStopAfterACloseThatGaveUpLeavesTheLoopStarted() {
    stopTimeout = SHORT;
    Hold hold = hold();
    round = (_, _) -> hold.stay();
    loop().start();
    hold.awaitEntered();
    assertThat(loop.close()).isFalse();

    loop.askToStop();
    hold.release();
    LoopHarness.awaitEnd(awaitRound(1));

    assertThat(loop.isStarted()).as("as after any close that gave up").isTrue();
  }

  // --- a close from the loop's own thread ---

  @Test
  void aCloseFromOutsideWaitsForTheThreadThatHasClosedTheLoop() {
    Hold hold = hold();
    var nothingLeftInside = new AtomicReference<Boolean>();
    round =
        (_, _) -> {
          nothingLeftInside.set(loop.close());
          hold.stay();
        };
    loop();
    assertThat(loop.close()).as("never started").isTrue();
    loop.start();
    hold.awaitEntered();
    Thread thread = awaitRound(1);
    assertThat(nothingLeftInside).hasValue(false);
    assertThat(loop.isStarted()).isFalse();
    var nothingLeft = new AtomicReference<Boolean>();
    var aliveAfterTheClose = new AtomicReference<Boolean>();
    Thread closer =
        onAnotherThread(
            () -> {
              nothingLeft.set(loop.close());
              aliveAfterTheClose.set(thread.isAlive());
            });
    awaitWaiting("the close waits for the thread", closer);
    hold.release();
    LoopHarness.awaitEnd(closer);

    assertThat(nothingLeft).hasValue(true);
    assertThat(aliveAfterTheClose).hasValue(false);
    assertThat(complaints()).isEmpty();
  }

  /** The work has swallowed the interrupt of its own close and waits for something else. */
  @Test
  void aCloseFromOutsideInterruptsTheThreadThatHasClosedTheLoop() {
    var closedInside = new CountDownLatch(1);
    var never = new CountDownLatch(1);
    round =
        (_, _) -> {
          loop.close();
          Thread.interrupted();
          closedInside.countDown();
          try {
            never.await();
          } catch (InterruptedException _) {
            Thread.currentThread().interrupt();
          }
        };
    loop().start();
    LoopHarness.await("the loop has closed itself", closedInside);

    LoopHarness.awaitEnd(onAnotherThread(loop::close));

    assertThat(awaitRound(1).isAlive()).isFalse();
    assertThat(complaints()).isEmpty();
  }

  /** The close ends the run that waits, and then waits for the one at work. */
  @Test
  void aCloseFromOutsideWaitsForTheOldThreadAfterARestartToo() {
    Hold hold = startAndCloseFromInside();
    Thread first = awaitRound(1);
    loop.start();
    var aliveAfterTheClose = new AtomicReference<Boolean>();
    Thread closer =
        onAnotherThread(
            () -> {
              loop.close();
              aliveAfterTheClose.set(first.isAlive());
            });
    LoopHarness.awaitThat("the waiting run has ended", () -> !loop.isStarted());
    awaitWaiting("the close waits for the old thread", closer);
    hold.release();
    LoopHarness.awaitEnd(closer);

    assertThat(aliveAfterTheClose).hasValue(false);
    assertThat(events).containsExactly("round 1", "ended");
    assertThat(complaints()).isEmpty();
  }

  @Test
  void aRestartAfterACloseFromInsideWaitsForTheOldThread() {
    Hold hold = startAndCloseFromInside();
    Thread first = awaitRound(1);
    assertThat(loop.isStarted()).isFalse();
    assertThat(loop.isAlive()).isFalse();
    var firstAliveInTheSecond = new AtomicReference<Boolean>();
    round = (_, _) -> firstAliveInTheSecond.compareAndSet(null, first.isAlive());

    loop.start();
    assertThat(loop.isStarted()).isTrue();
    assertThat(loop.isAlive()).isTrue();

    hold.release();
    awaitRound(2);
    assertThat(events).containsExactly("round 1", "ended", "round 2");
    LoopHarness.awaitThat("the second round looked", () -> firstAliveInTheSecond.get() != null);
    assertThat(firstAliveInTheSecond).hasValue(false);
    assertThat(loop.isAlive()).as("the end of the first run leaves the second alone").isTrue();
    assertThat(complaints()).isEmpty();
  }

  @Test
  void aRunThatWaitsForTheOldThreadSaysSoOnceItTakesLong() {
    Hold hold = startAndCloseFromInside();
    stopTimeout = SHORT;
    loop.start();

    LoopHarness.awaitThat("the warning", () -> !complaints().isEmpty());
    assertThat(complaints())
        .singleElement()
        .asString()
        .contains("The thread test-loop has waited for more than 50ms and does no work yet");
    assertThat(rounds).hasValue(1);

    stopTimeout = LONG;
    hold.release();
    awaitRound(2);
    assertThat(complaints()).hasSize(1);
  }

  /** The third run waits for the first, although the second, which it follows, has ended. */
  @Test
  void aRunClosedWhileItWaitsLeavesTheOldThreadToTheNextRun() {
    Hold hold = startAndCloseFromInside();
    Thread first = awaitRound(1);
    loop.start();
    stopTimeout = SHORT;
    assertThat(loop.close()).as("the first run is still at work").isFalse();
    stopTimeout = LONG;
    assertThat(first.isAlive()).isTrue();
    assertThat(loop.isStarted()).isFalse();
    assertThat(ends).as("what the first run holds is still in use").hasValue(0);

    var firstAliveInTheThird = new AtomicReference<Boolean>();
    round = (_, _) -> firstAliveInTheThird.compareAndSet(null, first.isAlive());
    loop.start();
    hold.release();
    awaitRound(2);

    LoopHarness.awaitThat("the round looked", () -> firstAliveInTheThird.get() != null);
    assertThat(firstAliveInTheThird).hasValue(false);
    assertThat(events).containsExactly("round 1", "ended", "round 2");
    assertThat(complaints())
        .containsExactly(
            "The test loop did not stop within 50ms of close(); it may still be at work, and does"
                + " no new work after a start() until its thread has ended");
  }

  @Test
  void theOldThreadCanCloseTheRunThatWaitsForIt() {
    Hold hold = hold();
    var startedAfterTheSecondClose = new AtomicReference<Boolean>();
    round =
        (number, _) -> {
          if (number == 1) {
            loop.close();
            hold.stay();
            loop.close();
            startedAfterTheSecondClose.set(loop.isStarted());
          }
        };
    loop().start();
    hold.awaitEntered();
    loop.start();

    hold.release();
    LoopHarness.awaitEnd(awaitRound(1));

    assertThat(startedAfterTheSecondClose).hasValue(false);
    assertThat(loop.isStarted()).isFalse();
    loop.close();
    loop.start();
    awaitRound(2);
    assertThat(events).containsExactly("round 1", "ended", "round 2");
    assertThat(complaints()).isEmpty();
  }

  // --- what others read of it ---

  @Test
  void aLoopWhoseThreadIsBeingStartedReadsAlive() {
    Hold hold = hold();
    loop()
        .threadStarter(
            thread -> {
              hold.stay();
              thread.start();
            });
    Thread starting = onAnotherThread(loop::start);
    hold.awaitEntered();

    assertThat(loop.isStarted()).isTrue();
    assertThat(loop.isAlive()).as("a start in progress is no dead thread").isTrue();

    hold.release();
    LoopHarness.awaitEnd(starting);
    awaitRound(1);
    assertThat(loop.isAlive()).isTrue();
  }

  /** The thread has ended, and the close that asked for it has not come round to saying so. */
  @Test
  void aThreadThatEndsForACloseDoesNotReadAsDead() {
    loop().start();
    Thread thread = awaitRound(1);
    var readAsDead = new AtomicReference<Boolean>();
    beforeAWait =
        () -> {
          LoopHarness.awaitEnd(thread);
          readAsDead.set(loop.isStarted() && !loop.isAlive());
        };

    assertThat(loop.close()).isTrue();

    assertThat(readAsDead).hasValue(false);
  }

  /** The request is out, and the thread ends before the one that asked goes on. */
  @Test
  void aThreadThatEndsWhileItIsAskedToStopDoesNotReadAsDead() {
    Hold asked = hold();
    round = (_, run) -> LoopHarness.awaitThat("the request", run::stopRequested);
    loop().start();
    Thread thread = awaitRound(1);
    Thread asking = askToStopAndStayIn(asked);

    LoopHarness.awaitEnd(thread);
    assertThat(loop.state()).isEqualTo(new BackgroundLoop.State(false, false, false));

    asked.release();
    LoopHarness.awaitEnd(asking);
    assertThat(loop.state()).isEqualTo(new BackgroundLoop.State(false, false, false));
    assertThat(loop.close()).isTrue();
  }

  /** A close that gave up meanwhile has had its say: the end of the thread reads as after it. */
  @Test
  void aRequestToStopThatACloseOvertakesDoesNotCountAsOneAheadOfIt() {
    Hold asked = hold();
    Hold work = hold();
    stopTimeout = Duration.ofMillis(50);
    round = (_, _) -> work.stay();
    loop().start();
    Thread thread = awaitRound(1);
    Thread asking = askToStopAndStayIn(asked);
    assertThat(loop.close()).isFalse();
    asked.release();
    LoopHarness.awaitEnd(asking);

    work.release();
    LoopHarness.awaitEnd(thread);

    assertThat(loop.state()).isEqualTo(new BackgroundLoop.State(true, false, false));
    assertThat(loop.close()).isTrue();
    assertThat(loop.isStarted()).isFalse();
  }

  @Test
  void aRequestToStopDoesNotHideThatTheThreadHasDied() {
    round =
        (_, _) -> {
          throw new AssertionError("the end of the thread");
        };
    loop().start();
    LoopHarness.awaitEnd(awaitRound(1));

    loop.askToStop();

    assertThat(loop.state()).isEqualTo(new BackgroundLoop.State(true, false, false));
    assertThat(loop.close()).isTrue();
    assertThat(loop.isStarted()).isFalse();
  }

  /** Asks on a thread that stays in {@code hold} once the run can see the request. */
  private Thread askToStopAndStayIn(Hold hold) {
    var asking = new AtomicReference<Thread>();
    helpers =
        () -> {
          if (Thread.currentThread() == asking.get() && runs.getFirst().stopRequested()) {
            hold.stay();
          }
          return Map.of();
        };
    Thread thread = Thread.ofVirtual().unstarted(loop::askToStop);
    asking.set(thread);
    thread.start();
    hold.awaitEntered();
    return thread;
  }

  /** The first start holds the lock a moment longer than its thread needs for a round. */
  @Test
  void aRestartFromInsideWaitsForTheFirstStartToReturn() {
    Hold startReturns = hold();
    round =
        (number, _) -> {
          if (number == 1) {
            startReturns.awaitEntered();
            loop.close();
            Thread restarting = Thread.currentThread();
            onAnotherThread(
                () -> {
                  LoopHarness.awaitThat(
                      "the restart waits", () -> inLockOnAThreadOfTheLoop(restarting));
                  startReturns.release();
                });
            try {
              loop.start();
            } finally {
              startReturns.release(); // also when the restart is refused
            }
          }
        };
    loop()
        .threadStarter(
            thread -> {
              thread.start();
              startReturns.stay();
            });
    loop.start();

    awaitRound(2);
    assertThat(loop.isStarted()).isTrue();
    assertThat(complaints()).isEmpty();
  }

  private static boolean inLockOnAThreadOfTheLoop(Thread thread) {
    return Stream.of(thread.getStackTrace())
        .anyMatch(frame -> frame.getMethodName().equals("lockOnAThreadOfTheLoop"));
  }

  @Test
  void aCloseFromInsideWhileAnotherCloseWaitsHoldsNobodyUp() {
    Hold hold = hold();
    var refusal = new AtomicReference<Throwable>();
    round =
        (number, _) -> {
          if (number == 1) {
            hold.stay();
            loop.close();
            try {
              loop.start();
            } catch (IllegalStateException refused) {
              refusal.set(refused);
            }
          }
        };
    loop().start();
    hold.awaitEntered();
    Thread closer = onAnotherThread(loop::close);
    hold.awaitInterrupted();

    hold.release();
    LoopHarness.awaitEnd(closer);

    assertThat(refusal.get()).hasMessageContaining("being closed by another thread");
    assertThat(loop.isStarted()).isFalse();
    assertThat(rounds).hasValue(1);
    assertThat(complaints()).isEmpty();
    loop.start();
    awaitRound(2);
  }

  @Test
  void theThreadThatClosedTheLoopCanStartItAgain() {
    round =
        (number, _) -> {
          if (number == 1) {
            loop.close();
            loop.start();
          }
        };
    loop().start();

    assertThat(awaitRound(2)).isNotEqualTo(roundThreads.getFirst());
    assertThat(events).containsExactly("round 1", "ended", "round 2");
    assertThat(loop.isStarted()).isTrue();
  }

  // --- the interrupt ---

  @Test
  void aStopWhoseInterruptTheWorkSwallowsEndsTheLoop() {
    interval = Duration.ofMillis(1);
    Hold hold = hold();
    var stopSeen = new AtomicBoolean();
    round =
        (_, run) -> {
          hold.stay();
          Thread.interrupted();
          stopSeen.set(run.stopRequested());
          throw new IllegalStateException("the client was closed", new InterruptedException());
        };
    loop().start();
    hold.awaitEntered();
    Thread closer = onAnotherThread(loop::close);
    hold.awaitInterrupted();
    hold.release();
    LoopHarness.awaitEnd(closer);

    assertThat(stopSeen).isTrue();
    assertThat(rounds).hasValue(1);
    assertThat(loop.isStarted()).isFalse();
    assertThat(complaints()).isEmpty();
  }

  @Test
  void anInterruptThatIsNoStopEndsTheThreadWithAWarning() {
    var stopSeen = new AtomicBoolean();
    var interruptedAtTheEnd = new AtomicBoolean(true);
    round =
        (number, run) -> {
          if (number == 1) {
            Thread.currentThread().interrupt();
            stopSeen.set(run.stopRequested());
          }
        };
    atTheEnd = () -> interruptedAtTheEnd.set(Thread.currentThread().isInterrupted());
    loop().start();
    LoopHarness.awaitEnd(awaitRound(1));

    assertThat(stopSeen).isTrue();
    assertThat(ends).hasValue(1);
    assertThat(interruptedAtTheEnd).as("the last step runs with the interrupt held").isFalse();
    assertThat(complaints())
        .containsExactly(
            "The thread test-loop has ended because something interrupted it, and that was not a"
                + " close(): it does no work until TestLoop is closed and started again");
    assertThat(loop.isStarted()).isTrue();
    assertThat(loop.isAlive()).isFalse();
    assertThatThrownBy(loop::start).isInstanceOf(IllegalStateException.class);

    loop.close();
    loop.start();
    awaitRound(2);
  }

  @Test
  void aWriteThatIsHeldFinishesBeforeTheStopInterruptsTheThread() {
    Hold hold = hold();
    var stopSeenInside = new AtomicBoolean();
    var interruptedInside = new AtomicBoolean(true);
    var interruptedAfter = new AtomicBoolean();
    round =
        (_, run) -> {
          run.held(
              () -> {
                hold.stay();
                stopSeenInside.set(run.stopRequested());
                interruptedInside.set(Thread.currentThread().isInterrupted());
              });
          interruptedAfter.set(Thread.currentThread().isInterrupted());
        };
    loop().start();
    hold.awaitEntered();
    Thread closer = onAnotherThread(loop::close);
    awaitWaiting("the close waits for the thread", closer);
    hold.release();
    LoopHarness.awaitEnd(closer);

    assertThat(stopSeenInside).isTrue();
    assertThat(interruptedInside).isFalse();
    assertThat(interruptedAfter).isTrue();
    assertThat(complaints()).isEmpty();
  }

  @Test
  void anInterruptThatIsHeldBackCountsAsAStopInside() {
    var stopSeenInside = new AtomicReference<Boolean>();
    var interruptedInside = new AtomicBoolean(true);
    round =
        (_, run) -> {
          Thread.currentThread().interrupt();
          stopSeenInside.set(
              run.held(
                  () -> {
                    interruptedInside.set(Thread.currentThread().isInterrupted());
                    return run.stopRequested();
                  }));
        };
    loop().start();
    LoopHarness.awaitEnd(awaitRound(1));

    assertThat(stopSeenInside).hasValue(true);
    assertThat(interruptedInside).isFalse();
  }

  @Test
  void aDetachedRunBelongsToItsCallerAndNoCloseStopsIt() {
    var answers = new CopyOnWriteArrayList<Boolean>();
    loop();
    Thread caller =
        onAnotherThread(
            () -> {
              BackgroundLoop.Run run = loop.detached();
              loop.close();
              answers.add(run.stopRequested());
              Thread.currentThread().interrupt();
              answers.add(run.stopRequested());
              answers.add(run.held(() -> Thread.currentThread().isInterrupted()));
              answers.add(Thread.currentThread().isInterrupted());
            });
    LoopHarness.awaitEnd(caller);

    assertThat(answers).containsExactly(false, true, false, true);
    assertThat(loop.isStarted()).isFalse();
  }

  // --- helpers ---

  /**
   * Runs {@code work} on another thread that is a helper of the first round, which waits for it.
   */
  private void startWithAHelper(Consumer<BackgroundLoop.Run> work) {
    Map<Thread, InterruptDeferral> atWork = new ConcurrentHashMap<>();
    helpers = () -> atWork;
    round =
        (number, run) -> {
          if (number == 1) {
            Thread helper =
                onAnotherThread(
                    () -> {
                      atWork.put(Thread.currentThread(), run.interruptsOfTheCaller());
                      work.accept(run);
                      atWork.remove(Thread.currentThread());
                    });
            boolean interrupted = false;
            while (helper.isAlive()) {
              try {
                helper.join();
              } catch (InterruptedException _) {
                interrupted = true;
              }
            }
            if (interrupted) {
              Thread.currentThread().interrupt();
            }
          }
        };
    loop();
  }

  @Test
  void aStopInterruptsTheHelpersOfTheRound_afterItHasSetTheFlag() {
    var hold = hold();
    var toldBeforeTheInterrupt = new AtomicBoolean();
    startWithAHelper(_ -> hold.stay());
    Supplier<Map<Thread, InterruptDeferral>> atWork = helpers;
    loop.start();
    hold.awaitEntered();
    helpers =
        () -> {
          // Asked by the stop right before it interrupts them.
          if (runs.getFirst().stopRequested()) {
            toldBeforeTheInterrupt.set(true);
          }
          return atWork.get();
        };

    Thread closer = onAnotherThread(loop::close);
    hold.awaitInterrupted();

    assertThat(toldBeforeTheInterrupt).isTrue();
    hold.release();
    LoopHarness.awaitEnd(closer);
    assertThat(loop.isStarted()).isFalse();
    assertThat(complaints()).isEmpty();
  }

  @Test
  void aHelperHoldsTheInterruptOfAStopBackUntilItsWorkIsDone() {
    var hold = hold();
    var interruptedWhileHeld = new AtomicBoolean(true);
    var interruptedAfterwards = new AtomicBoolean();
    startWithAHelper(
        _ -> {
          InterruptDeferral interrupts = helpers.get().get(Thread.currentThread());
          interrupts.defer();
          hold.stay();
          interruptedWhileHeld.set(Thread.currentThread().isInterrupted());
          interrupts.resume();
          interruptedAfterwards.set(Thread.currentThread().isInterrupted());
        });
    loop.start();
    hold.awaitEntered();
    Thread closer = onAnotherThread(loop::close);
    LoopHarness.awaitThat("the stop is asked for", () -> runs.getFirst().stopRequested());
    awaitWaiting("the close waits", closer); // and has interrupted the helpers

    hold.release();
    LoopHarness.awaitEnd(closer);

    assertThat(interruptedWhileHeld).isFalse();
    assertThat(interruptedAfterwards).isTrue();
    assertThat(loop.isStarted()).isFalse();
    assertThat(complaints()).isEmpty();
  }

  /** On a helper, a close does not wait for the round, and a start waits for its end elsewhere. */
  @Test
  void aHelperClosesTheLoopAndStartsItAgain() {
    var startedAfterTheClose = new AtomicBoolean(true);
    var hold = hold();
    startWithAHelper(
        _ -> {
          loop.close();
          startedAfterTheClose.set(loop.isStarted());
          loop.start();
          hold.stay();
        });
    loop.start();
    hold.awaitEntered();

    assertThat(startedAfterTheClose).isFalse();
    assertThat(loop.isStarted()).isTrue();
    assertThat(rounds).as("the second run waits for the first").hasValue(1);

    hold.release();
    assertThat(awaitRound(2)).isNotEqualTo(awaitRound(1));
    assertThat(events).containsExactly("round 1", "ended", "round 2");
    assertThat(complaints()).isEmpty();
  }

  @Test
  void aHelperThatClosesWhileAnotherCloseWaitsHoldsNobodyUp() {
    var hold = hold();
    var refusal = new AtomicReference<Throwable>();
    startWithAHelper(
        _ -> {
          hold.stay();
          loop.close();
          try {
            loop.start();
          } catch (IllegalStateException refused) {
            refusal.set(refused);
          }
        });
    loop.start();
    hold.awaitEntered();
    Thread closer = onAnotherThread(loop::close);
    hold.awaitInterrupted();

    hold.release();
    LoopHarness.awaitEnd(closer); // long before the bound

    assertThat(refusal.get()).hasMessageContaining("being closed by another thread");
    assertThat(loop.isStarted()).isFalse();
    assertThat(complaints()).isEmpty();
  }

  /** The stop of a run that waits for its turn is none of the business of the round before it. */
  @Test
  void theHelpersOfTheRunBeforeAreNotInterruptedForTheRunThatWaits() {
    var interruptedAgain = new AtomicBoolean(true);
    startWithAHelper(
        _ -> {
          loop.close();
          loop.start();
          Thread.interrupted();
          loop.close(); // the run that waits
          interruptedAgain.set(Thread.currentThread().isInterrupted());
        });
    loop.start();
    LoopHarness.awaitEnd(awaitRound(1));

    assertThat(interruptedAgain).isFalse();
    assertThat(loop.close()).isTrue();
    assertThat(rounds).hasValue(1);
  }

  /** The interrupt of the loop's own thread stays held back, also when it helps itself. */
  @Test
  void theThreadOfTheLoopAmongItsHelpersKeepsItsInterruptHeldBack() {
    var hold = hold();
    var interrupted = new AtomicBoolean(true);
    round =
        (_, run) -> {
          helpers = () -> Map.of(roundThreads.getFirst(), run.interruptsOfTheCaller());
          run.held(
              () -> {
                hold.stay();
                interrupted.set(Thread.currentThread().isInterrupted());
              });
        };
    loop().start();
    hold.awaitEntered();
    Thread closer = onAnotherThread(loop::close);
    LoopHarness.awaitThat("the stop is asked for", () -> runs.getFirst().stopRequested());
    awaitWaiting("the close waits", closer);

    hold.release();
    LoopHarness.awaitEnd(closer);

    assertThat(interrupted).isFalse();
    assertThat(loop.isStarted()).isFalse();
  }

  // --- the beginning and the end of the thread ---

  @Test
  void theFirstStepOfARunFollowsTheEndOfTheRunBefore() {
    atTheBeginning = () -> events.add("begins");
    Hold hold = startAndCloseFromInside();
    loop.start();
    assertThat(events).containsExactly("begins", "round 1");

    hold.release();
    awaitRound(2);

    assertThat(events).containsExactly("begins", "round 1", "ended", "begins", "round 2");
  }

  @Test
  void aFirstStepThatFailsIsLoggedAndTheRoundsFollow() {
    atTheBeginning =
        () -> {
          throw new IllegalStateException("the registry is down");
        };
    loop().start();
    awaitRound(1);

    assertThat(complaints())
        .containsExactly("The first step of the thread test-loop failed; it goes on to its work");
    assertThat(loop.isAlive()).isTrue();
  }

  @Test
  void anErrorOutOfTheFirstStepEndsTheThread_andTheLastStepRuns() {
    atTheBeginning =
        () -> {
          throw new AssertionError("a bug that is no exception");
        };
    loop().start();
    LoopHarness.awaitThat("the thread ends", () -> !loop.isAlive());

    assertThat(events).containsExactly("ended");
    assertThat(complaints())
        .containsExactly(
            "The first step of the thread test-loop failed on an unrecoverable error, which ends"
                + " the thread");
    assertThat(loop.isStarted()).isTrue();
  }

  @Test
  void anErrorOutOfARoundEndsTheThread_andTheLastStepRuns() {
    round =
        (number, _) -> {
          if (number == 1) {
            throw new AssertionError("a bug that is no exception");
          }
        };
    loop().start();
    LoopHarness.awaitEnd(awaitRound(1));

    assertThat(events).containsExactly("round 1", "ended");
    assertThat(complaints())
        .singleElement()
        .asString()
        .contains("Poll loop 'test-loop' terminated on an unrecoverable error");
    assertThat(loop.isStarted()).isTrue();
    assertThat(loop.isAlive()).isFalse();

    loop.close();
    loop.start();
    awaitRound(2);
  }

  @Test
  void aLastStepThatFailsIsLoggedAndTheLoopCanBeStartedAgain() {
    atTheEnd =
        () -> {
          throw new IllegalStateException("the lease store is down");
        };
    loop().start();
    awaitRound(1);

    assertThatCode(loop::close).doesNotThrowAnyException();

    assertThat(complaints())
        .containsExactly("The thread test-loop has ended, and its last step failed");
    assertThat(loop.isStarted()).isFalse();
    loop.start();
    awaitRound(2);
  }

  @Test
  void anErrorOutOfTheLastStepIsLoggedAndTheLoopCanBeStartedAgain() {
    atTheEnd =
        () -> {
          throw new AssertionError("a bug that is no exception");
        };
    loop().start();
    awaitRound(1);

    assertThatCode(loop::close).doesNotThrowAnyException();

    assertThat(complaints())
        .containsExactly(
            "The last step of the thread test-loop failed on an unrecoverable error, which ends"
                + " the thread");
    assertThat(loop.isStarted()).isFalse();
    loop.start();
    awaitRound(2);
  }
}
