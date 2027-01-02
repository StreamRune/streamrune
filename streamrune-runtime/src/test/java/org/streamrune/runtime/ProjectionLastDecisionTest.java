package org.streamrune.runtime;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.Arrays;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.streamrune.core.projection.ProjectionErrorStrategy;
import org.streamrune.core.types.SubscriptionName;
import org.streamrune.runtime.PathHarness.Op;
import org.streamrune.runtime.ProjectionPathFailedBatchTest.ForwardingLeadership;

/**
 * What happens at the last look at the lease decides about a failed batch: only the leader of a run
 * that goes on halts, and a stop after the dead letter still lets the checkpoint follow it.
 */
class ProjectionLastDecisionTest {
  enum Action {
    HALT,
    STOP,
    UNKNOWN,
    REVOKE,
    STOP_AFTER_DLQ,
    REVOKE_AFTER_DLQ
  }

  static Stream<Arguments> scenarios() {
    return Stream.of(Path.CATCH_UP, Path.SCHEDULED, Path.LIVE)
        .flatMap(p -> Arrays.stream(Action.values()).map(a -> Arguments.of(p, a)));
  }

  @ParameterizedTest
  @MethodSource("scenarios")
  void theLastLookDecides(Path path, Action action) throws Exception {
    boolean dlq = action == Action.STOP_AFTER_DLQ || action == Action.REVOKE_AFTER_DLQ;
    var rule = dlq ? ProjectionErrorStrategy.DLQ : ProjectionErrorStrategy.HALT;
    try (var h = new PathHarness(path).leased().strategy(rule).bound(1)) {
      var armed = new AtomicReference<Thread>();
      var checks = new AtomicInteger();
      var lease =
          new ForwardingLeadership(h.leadership) {
            @Override
            public Optional<Lease> current(SubscriptionName n) {
              if (armed.get() == Thread.currentThread()
                  && checks.incrementAndGet() == (dlq ? 3 : 2)) {
                if (dlq) assertThat(h.calls(Op.SAVE_DEAD_LETTER)).hasSize(1);
                switch (action) {
                  case HALT -> {}
                  case UNKNOWN -> throw new IllegalStateException("unknown leadership");
                  case REVOKE, REVOKE_AFTER_DLQ -> h.leadership.revoke();
                  case STOP, STOP_AFTER_DLQ -> {
                    Thread stopper = Thread.ofPlatform().daemon().start(h::stop);
                    long until = System.nanoTime() + Duration.ofSeconds(5).toNanos();
                    while (stopper.getState() != Thread.State.TIMED_WAITING
                        && System.nanoTime() < until) Thread.onSpinWait();
                    assertThat(stopper.getState()).isEqualTo(Thread.State.TIMED_WAITING);
                  }
                }
              }
              return super.current(n);
            }
          };
      h.continuous(b -> b.leadership(lease)).scheduled(b -> b.leadership(lease));
      h.onBatch(
          delivery -> {
            armed.set(Thread.currentThread());
            throw new IllegalArgumentException("poison");
          });
      h.startWith(1);
      switch (action) {
        case REVOKE, REVOKE_AFTER_DLQ -> ProjectionPathGiveUpTest.awaitStandingBy(h);
        case HALT, UNKNOWN -> {
          h.awaitEnd();
          assertThat(h.state()).isEqualTo("ERROR");
          assertThat(h.lastError()).contains("poison");
        }
        case STOP, STOP_AFTER_DLQ -> {
          assertThat(h.awaitEnd().thrown()).isNull();
          assertThat(h.state()).isEqualTo("STOPPED");
        }
      }
      assertThat(checks.get()).isGreaterThanOrEqualTo(dlq ? 3 : 2);
      assertThat(h.deadLetterEntries()).hasSize(dlq ? 1 : 0);
      assertThat(h.checkpoint()).isEqualTo(action == Action.STOP_AFTER_DLQ ? 1 : 0);
      assertThat(h.calls(Op.ADVANCE)).hasSize(action == Action.STOP_AFTER_DLQ ? 1 : 0);
      assertThat(h.applied()).isEmpty();
    }
  }
}
