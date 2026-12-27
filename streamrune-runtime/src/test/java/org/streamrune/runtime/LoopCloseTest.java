package org.streamrune.runtime;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ch.qos.logback.classic.Level;
import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.streamrune.runtime.BackgroundRelayHealthContributor.Status;
import org.streamrune.runtime.LoopHarness.Loop;

/**
 * How each background loop is closed: from outside, from its own thread, from both at once, by a
 * thread that is interrupted itself, and by a close that gives up.
 *
 * <p>Where the loops differ, the expected value is a {@code switch} or a condition over them.
 */
class LoopCloseTest {

  /** A join bound that a held thread outlives. */
  private static final Duration SHORT = Duration.ofMillis(100);

  /** Waits for the interrupt of a stop, and clears it. */
  private static InterruptedException awaitTheStop() {
    try {
      Thread.sleep(LoopHarness.HOUR);
      throw new AssertionError("nobody interrupted the loop");
    } catch (InterruptedException interrupt) {
      return interrupt;
    }
  }

  @ParameterizedTest
  @EnumSource(Loop.class)
  void aCloseWithoutAStartGivesBackTheLeaseOnly(Loop loop) {
    try (var harness = new LoopHarness(loop)) {
      harness.closeLoop();

      assertThat(harness.isStarted()).isFalse();
      assertThat(harness.leadership.resignations()).isEqualTo(loop.hasItsOwnLease() ? 1 : 0);
      assertThat(harness.complaints()).isEmpty();
    }
  }

  @ParameterizedTest
  @EnumSource(Loop.class)
  void aCloseOnTheLoopsOwnThreadReturnsAtOnce_andTheLoopCanBeStartedAgain(Loop loop) {
    try (var harness = new LoopHarness(loop)) {
      var startedAfterTheClose = new AtomicBoolean(true);
      var interruptedAfterTheClose = new AtomicBoolean();
      harness.onStep(
          number -> {
            if (number == 1) {
              harness.closeLoop();
              startedAfterTheClose.set(harness.isStarted());
              interruptedAfterTheClose.set(Thread.currentThread().isInterrupted());
            }
          });
      harness.start();
      LoopHarness.awaitEnd(harness.awaitStep(1));

      assertThat(startedAfterTheClose).isFalse();
      assertThat(interruptedAfterTheClose).isTrue();
      assertThat(harness.steps()).isEqualTo(1);
      assertThat(harness.complaints()).isEmpty();
      assertThat(harness.health().status()).isEqualTo(Status.UP);

      harness.start();
      assertThat(harness.awaitStep(2).isAlive()).isTrue();
      assertThat(harness.isStarted()).isTrue();
    }
  }

  /**
   * The loop closes itself while a close from outside waits for its thread. Except in the retention
   * sweepers, the thread then waits for the outside close, which waits for the thread until its
   * bound and reports a stuck loop. Nothing is stuck, and the wait is not intended.
   */
  @ParameterizedTest
  @EnumSource(Loop.class)
  void aCloseOnTheLoopsOwnThread_whileAnotherCloseWaits(Loop loop) {
    try (var harness = new LoopHarness(loop)) {
      if (!loop.isRetention()) {
        harness.joinBound(Duration.ofMillis(500));
      }
      var inTheStep = new CountDownLatch(1);
      harness.onStep(
          number -> {
            if (number == 1) {
              inTheStep.countDown();
              awaitTheStop();
              harness.closeLoop();
            }
          });
      harness.start();
      LoopHarness.await("the step runs", inTheStep);

      harness.closeLoop();
      LoopHarness.awaitEnd(harness.awaitStep(1));

      if (loop.isRetention()) {
        assertThat(harness.complaints()).isEmpty();
      } else {
        assertThat(harness.complaints())
            .singleElement()
            .asString()
            .contains("did not stop within 500ms");
      }
      assertThat(harness.isStarted()).isFalse();
      harness.start();
      harness.awaitStep(2);
    }
  }

  /**
   * After a close that gave up waiting, a retention sweeper can be started beside the sweep that
   * still runs; the other loops refuse the start until a later close finds the thread ended.
   */
  @ParameterizedTest
  @EnumSource(Loop.class)
  void aStartAfterACloseThatGaveUp(Loop loop) {
    try (var harness = new LoopHarness(loop).joinBound(SHORT)) {
      var hold = harness.hold();
      harness.onStep(
          number -> {
            if (number == 1) {
              hold.stay();
            }
          });
      harness.start();
      hold.awaitEntered();
      Thread held = harness.awaitStep(1);

      harness.closeLoop();

      assertThat(held.isAlive()).isTrue();
      assertThat(harness.complaints())
          .singleElement()
          .asString()
          .contains(loop.isRetention() ? "did not end its sweep within" : "did not stop within");
      if (loop.isRetention()) {
        assertThat(harness.isStarted()).isFalse();
        harness.start();
        assertThat(harness.awaitStep(2)).isNotEqualTo(held);
        assertThat(held.isAlive()).isTrue();
      } else {
        assertThat(harness.isStarted()).isTrue();
        assertThatThrownBy(harness::start).isInstanceOf(IllegalStateException.class);
        hold.release();
        LoopHarness.awaitEnd(held);
        harness.closeLoop();
        assertThat(harness.isStarted()).isFalse();
        harness.start();
        harness.awaitStep(2);
      }
    }
  }

  /**
   * The thread runs in all of them. The dead-letter retry runner reports a flag that the close has
   * cleared, so it alone reads as dead; a retention sweeper reads as stopped.
   */
  @ParameterizedTest
  @EnumSource(Loop.class)
  void theHealthAfterACloseThatGaveUp(Loop loop) {
    try (var harness = new LoopHarness(loop).joinBound(SHORT)) {
      var hold = harness.hold();
      harness.onStep(_ -> hold.stay());
      harness.start();
      hold.awaitEntered();

      harness.closeLoop();

      assertThat(harness.awaitStep(1).isAlive()).isTrue();
      var health = harness.health();
      assertThat(health.started()).isEqualTo(!loop.isRetention());
      assertThat(health.alive()).isEqualTo(!loop.isRetention() && loop != Loop.DEAD_LETTER_RETRY);
      assertThat(health.status())
          .isEqualTo(loop == Loop.DEAD_LETTER_RETRY ? Status.DOWN : Status.UP);
    }
  }

  /** The lease is free although the work done under it has not returned; this is not intended. */
  @ParameterizedTest
  @EnumSource(
      value = Loop.class,
      names = {"DEAD_LETTER_RETRY", "COMPENSATION_RETRY"})
  void aCloseThatGaveUpGivesTheLeaseBackWhileTheWorkRuns(Loop loop) {
    try (var harness = new LoopHarness(loop).joinBound(SHORT)) {
      var hold = harness.hold();
      harness.onStep(_ -> hold.stay());
      harness.start();
      hold.awaitEntered();
      assertThat(harness.holdsTheLease()).isTrue();

      harness.closeLoop();

      assertThat(harness.awaitStep(1).isAlive()).isTrue();
      assertThat(harness.holdsTheLease()).isFalse();
      assertThat(harness.leadership.resignations()).isEqualTo(1);
    }
  }

  /**
   * A closing thread that is interrupted does not wait, and keeps its interrupt. The warning names
   * the whole bound as the time that passed, which is not the reason.
   */
  @ParameterizedTest
  @EnumSource(Loop.class)
  void anInterruptedCloserReportsTheWholeBound(Loop loop) {
    try (var harness = new LoopHarness(loop)) {
      var hold = harness.hold();
      harness.onStep(_ -> hold.stay());
      harness.start();
      hold.awaitEntered();
      var interruptKept = new AtomicBoolean();

      Thread closer =
          Thread.ofVirtual()
              .start(
                  () -> {
                    Thread.currentThread().interrupt();
                    harness.closeLoop();
                    interruptKept.set(Thread.currentThread().isInterrupted());
                  });
      LoopHarness.awaitEnd(closer); // in less than the 30 s of the bound

      assertThat(interruptKept).isTrue();
      assertThat(harness.awaitStep(1).isAlive()).isTrue();
      assertThat(harness.complaints())
          .singleElement()
          .asString()
          .contains(loop.isRetention() ? "within 30000 ms of close()" : "within 30000ms");
      assertThat(harness.isStarted()).isEqualTo(!loop.isRetention());
    }
  }

  /**
   * The work answers the interrupt of a stop with an exception and leaves the flag cleared. The
   * outbox relay takes that for a failure of its own: it reports an error and sleeps its backoff
   * (at least half an hour here), which outlasts the close. This is not intended; the other loops
   * end.
   */
  @ParameterizedTest
  @EnumSource(Loop.class)
  void aStopThatComesBackAsAnException(Loop loop) {
    try (var harness = new LoopHarness(loop)) {
      if (loop == Loop.OUTBOX_RELAY) {
        harness.joinBound(Duration.ofMillis(500));
      }
      var inTheStep = new CountDownLatch(1);
      harness.onStep(
          _ -> {
            inTheStep.countDown();
            throw new IllegalStateException("the client was closed", awaitTheStop());
          });
      harness.start();
      LoopHarness.await("the step runs", inTheStep);
      Thread thread = harness.awaitStep(1);

      harness.closeLoop();

      if (loop == Loop.OUTBOX_RELAY) {
        LoopHarness.awaitThat("the error", () -> !harness.messages(Level.ERROR).isEmpty());
        assertThat(harness.messages(Level.ERROR))
            .singleElement()
            .asString()
            .contains("Poll loop 'outbox-poller' failed", "retrying in");
        assertThat(harness.messages(Level.WARN))
            .singleElement()
            .asString()
            .contains("did not stop within 500ms");
        assertThat(harness.isStarted()).isTrue();
        harness.closeLoop();
      } else {
        assertThat(harness.complaints()).isEmpty();
      }
      assertThat(thread.isAlive()).isFalse();
      assertThat(harness.isStarted()).isFalse();
      assertThat(harness.steps()).isEqualTo(1);
    }
  }

  /**
   * A start that meets a close which waits for the thread: the outbox relay waits for the close and
   * starts, the other loops refuse.
   */
  @ParameterizedTest
  @EnumSource(Loop.class)
  void aStartThatMeetsAClose(Loop loop) {
    try (var harness = new LoopHarness(loop)) {
      var hold = harness.hold();
      harness.onStep(
          number -> {
            if (number == 1) {
              hold.stay();
            }
          });
      harness.start();
      hold.awaitEntered();
      Thread closer = Thread.ofVirtual().start(harness::closeLoop);
      hold.awaitInterrupted();

      var refusal = new AtomicReference<Throwable>();
      Thread starter =
          Thread.ofVirtual()
              .start(
                  () -> {
                    try {
                      harness.start();
                    } catch (IllegalStateException refused) {
                      refusal.set(refused);
                    }
                  });

      if (loop == Loop.OUTBOX_RELAY) {
        LoopHarness.awaitThat(
            "the start waits for the close", () -> starter.getState() == Thread.State.WAITING);
        assertThat(harness.steps()).isEqualTo(1);
        hold.release();
        LoopHarness.awaitEnd(starter);
        assertThat(refusal).hasNullValue();
        harness.awaitStep(2);
      } else {
        LoopHarness.awaitEnd(starter);
        assertThat(refusal.get()).hasMessageContaining("already started");
        hold.release();
      }
      LoopHarness.awaitEnd(closer);
      assertThat(harness.isStarted()).isEqualTo(loop == Loop.OUTBOX_RELAY);
    }
  }
}
