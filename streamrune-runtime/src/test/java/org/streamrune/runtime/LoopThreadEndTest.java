package org.streamrune.runtime;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import ch.qos.logback.classic.Level;
import java.time.Duration;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.streamrune.core.saga.SagaStore;
import org.streamrune.runtime.BackgroundRelayHealthContributor.Status;
import org.streamrune.runtime.LoopHarness.Loop;
import org.streamrune.test.ScriptedSubscriptionLeadership;

/**
 * The thread of a background loop ends although nobody closed the loop: an {@link Error}, or an
 * interrupt that is no stop. The loop then reads as started and not alive until it is closed.
 */
class LoopThreadEndTest {

  /**
   * Whether the lease is free once the thread of the loop has ended on its own. The compensation
   * retry sweeper keeps it, so no other process retries in its place; this is not intended.
   */
  private static void assertTheLeaseAfterTheEnd(LoopHarness harness) {
    if (harness.loop.hasItsOwnLease()) {
      boolean kept = harness.loop == Loop.COMPENSATION_RETRY;
      assertThat(harness.holdsTheLease()).isEqualTo(kept);
      assertThat(harness.leadership.resignations()).isEqualTo(kept ? 0 : 1);
    }
  }

  private static void assertDeadUntilClosed(LoopHarness harness) {
    var health = harness.health();
    assertThat(health.started()).isTrue();
    assertThat(health.alive()).isFalse();
    assertThat(health.status()).isEqualTo(Status.DOWN);
    assertThatThrownBy(harness::start).isInstanceOf(IllegalStateException.class);

    harness.closeLoop();
    assertThat(harness.isStarted()).isFalse();
    if (harness.loop.hasItsOwnLease()) {
      assertThat(harness.holdsTheLease()).isFalse();
    }
    harness.start();
    harness.awaitStep(2);
    assertThat(harness.health().status()).isEqualTo(Status.UP);
  }

  @ParameterizedTest
  @EnumSource(Loop.class)
  void anErrorEndsTheThreadWithOneLine(Loop loop) {
    try (var harness = new LoopHarness(loop)) {
      harness.onStep(
          number -> {
            if (number == 1) {
              throw new AssertionError("a bug that is no exception");
            }
          });
      harness.start();
      LoopHarness.awaitEnd(harness.awaitStep(1));

      assertThat(harness.complaints()).hasSize(1);
      assertThat(harness.messages(Level.ERROR))
          .singleElement()
          .asString()
          .contains("terminated on an unrecoverable error");
      assertTheLeaseAfterTheEnd(harness);
      assertDeadUntilClosed(harness);
    }
  }

  /**
   * The outbox relay and a retention sweeper say that they have ended, and why; of the others only
   * the health tells.
   */
  @ParameterizedTest
  @EnumSource(Loop.class)
  void anInterruptThatIsNoStopEndsTheThread(Loop loop) {
    try (var harness = new LoopHarness(loop).interval(Duration.ofMillis(20))) {
      harness.onStep(
          number -> {
            if (number == 1) {
              Thread.currentThread().interrupt();
            }
          });
      harness.start();
      LoopHarness.awaitEnd(harness.awaitStep(1));

      assertThat(harness.steps()).isEqualTo(1);
      if (loop.isABackgroundLoop()) {
        assertThat(harness.complaints())
            .singleElement()
            .asString()
            .contains("something interrupted it, and that was not a close()");
      } else {
        assertThat(harness.complaints()).isEmpty();
      }
      assertThat(harness.messages(Level.INFO)).noneMatch(line -> line.contains("ended"));
      assertTheLeaseAfterTheEnd(harness);
      assertDeadUntilClosed(harness);
    }
  }

  /** The lease a saga timeout runner follows belongs to the subscription, which goes on. */
  @Test
  void anErrorOfTheTimeoutRunnerLeavesTheLeaseItFollowsAlone() {
    var leadership = ScriptedSubscriptionLeadership.granting();
    SagaStore store = mock(SagaStore.class);
    var ended = new Thread[1];
    when(store.findTimedOut(any(), any(), anyInt()))
        .thenAnswer(
            _ -> {
              ended[0] = Thread.currentThread();
              throw new AssertionError("a bug that is no exception");
            });
    try (var sagas = new SagaStepLockFixture(leadership, LoopHarness.HOUR);
        var anchor = sagas.runner.lease().anchor()) {
      when(store.storageIdentity()).thenReturn(sagas.sagaStore.storageIdentity());
      assertThat(anchor.lead(Duration.ZERO)).isTrue();
      try (var runner =
          SagaTimeoutRunner.<SagaStepLockFixture.State>builder()
              .decider(sagas.saga)
              .sagaStore(store)
              .commandBus(sagas.bus)
              .sagaRunner(sagas.runner)
              .build()) {
        runner.start();
        LoopHarness.awaitThat("the thread ends", () -> !runner.isAlive());

        assertThat(ended[0]).isNotNull();
        assertThat(runner.isStarted()).isTrue();
        assertThat(sagas.runner.lease().isLeadingHere()).isTrue();
        assertThat(leadership.resignations()).isZero();
      }
      assertThat(leadership.resignations()).as("nor does the close resign it").isZero();
    }
  }

  @ParameterizedTest
  @EnumSource(
      value = Loop.class,
      names = {"DEAD_LETTER_RETRY", "COMPENSATION_RETRY"})
  void aLeadingLoopAsksForItsLeaseInEveryCycle(Loop loop) {
    try (var harness = new LoopHarness(loop).interval(Duration.ofMillis(5))) {
      harness.start();
      harness.awaitStep(4);
      harness.closeLoop();

      // A close may end the last cycle after its ask and before its work.
      assertThat(harness.leadership.attempts()).isBetween(harness.steps(), harness.steps() + 1);
    }
  }
}
