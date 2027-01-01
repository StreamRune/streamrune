package org.streamrune.runtime;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.Test;
import org.streamrune.core.projection.ProjectionErrorStrategy;
import org.streamrune.test.FaultInjectingProjectionDeadLetterStore;
import org.streamrune.test.FaultSchedule;
import org.streamrune.test.InMemoryProjectionDeadLetterStore;

/**
 * When a catch-up counts the dead-letter backlog after it wrote an entry and the checkpoint did not
 * move past the batch.
 */
class CatchUpDeadLetterBacklogTest {

  private static final Duration UNIT = Duration.ofMillis(200);

  @Test
  void theBacklogIsCounted_afterTheWaitOfTheFailedAdvance() throws Exception {
    List<Long> countedAt = new CopyOnWriteArrayList<>();
    var store =
        new FaultInjectingProjectionDeadLetterStore(
            new InMemoryProjectionDeadLetterStore(), FaultSchedule.none()) {
          @Override
          public long countPending() {
            long pending = super.countPending();
            if (pending > 0) {
              countedAt.add(System.nanoTime());
            }
            return pending;
          }
        };
    var storeWasAway = new AtomicBoolean();
    try (var harness = new PathHarness(Path.CATCH_UP)) {
      harness
          .strategy(ProjectionErrorStrategy.DLQ)
          .backoff(UNIT)
          .continuous(builder -> builder.deadLetterStore(store))
          .onBatch(
              delivery -> {
                throw new IllegalArgumentException("poison");
              })
          .onCommit(
              (commit, commits) -> {
                if (commit.isAdvance() && storeWasAway.compareAndSet(false, true)) {
                  throw new IllegalStateException("store away");
                }
                commits.run();
              })
          .startWith(1);
      harness.awaitCheckpoint(1);
      harness.awaitThat("a count of the entry", () -> !countedAt.isEmpty());

      long failedAt = harness.calls(PathHarness.Op.ADVANCE).getFirst().nanos();
      // The wait after a first failure is two units.
      assertThat(Duration.ofNanos(countedAt.getFirst() - failedAt))
          .isGreaterThanOrEqualTo(UNIT.multipliedBy(2));
    }
  }
}
