package org.streamrune.runtime;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.streamrune.core.subscription.SubscriptionLeadership;
import org.streamrune.core.types.SubscriptionName;
import org.streamrune.test.ScriptedSubscriptionLeadership;

/** How the integrations ask their background loops to stop before they close them. */
class BackgroundStopTest {

  @ParameterizedTest
  @EnumSource(mode = EnumSource.Mode.EXCLUDE, names = "SAGA_TIMEOUT")
  void everyLoopOfAnIntegrationIsAsked(LoopHarness.Loop loop) {
    try (var harness = new LoopHarness(loop)) {
      harness.start();
      Thread thread = harness.awaitStep(1);

      BackgroundStop.askToStop(List.of(harness.loop()));

      LoopHarness.awaitEnd(thread);
      assertThat(harness.isStarted()).isFalse();
      harness.closeLoop();
      assertThat(harness.complaints()).isEmpty();
    }
  }

  /** The timeout runner is the application's. */
  @Test
  void whatNoIntegrationStopsIsRefusedAndKeepsNoLoopFromBeingAsked() {
    try (var timeouts = new LoopHarness(LoopHarness.Loop.SAGA_TIMEOUT);
        var sweeper = new LoopHarness(LoopHarness.Loop.INBOX_RETENTION)) {
      timeouts.start();
      timeouts.awaitStep(1);
      sweeper.start();
      Thread asked = sweeper.awaitStep(1);

      BackgroundStop.askToStop(Arrays.asList(null, timeouts.loop(), sweeper.loop()));

      LoopHarness.awaitEnd(asked);
      assertThat(timeouts.isStarted()).isTrue();
      assertThat(sweeper.complaints())
          .containsExactly("Asking a SagaTimeoutRunner to stop failed; its close() asks it again");
    }
  }

  /** A leadership of the application throws when the sweeper asks whether this process leads. */
  @Test
  void aLoopThatThrowsIsAskedAllTheSameAndKeepsNoOtherFromBeingAsked() {
    var leadership = new FailingLeadership();
    try (var saga = new SagaStepLockFixture(leadership, Duration.ZERO);
        var sweeper = new LoopHarness(LoopHarness.Loop.INBOX_RETENTION)) {
      SubscriptionLease.Anchor anchor = saga.runner.lease().anchor();
      assertThat(anchor.lead(Duration.ZERO)).isTrue();
      saga.sweeper.start();
      sweeper.start();
      Thread asked = sweeper.awaitStep(1);
      var loops = new ArrayList<AutoCloseable>(List.of(saga.sweeper, sweeper.loop()));

      leadership.fails = true;
      BackgroundStop.askToStop(loops);

      LoopHarness.awaitEnd(asked);
      LoopHarness.awaitThat("the sweeper that threw has ended", () -> !saga.sweeper.isStarted());
      assertThat(sweeper.complaints())
          .contains(
              "Asking a SagaCompensationRetrySweeper to stop failed; its close() asks it again");
      leadership.fails = false;
      anchor.close();
    }
  }

  private static final class FailingLeadership extends ScriptedSubscriptionLeadership {
    private volatile boolean fails;

    FailingLeadership() {
      grant();
    }

    @Override
    public Optional<SubscriptionLeadership.Lease> current(SubscriptionName consumerName) {
      if (fails) {
        throw new IllegalStateException("the leadership is broken");
      }
      return super.current(consumerName);
    }
  }
}
