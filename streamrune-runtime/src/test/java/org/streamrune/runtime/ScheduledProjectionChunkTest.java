package org.streamrune.runtime;

import static org.assertj.core.api.Assertions.assertThat;
import static org.streamrune.runtime.ProjectionPathFailedBatchTest.assertLines;
import static org.streamrune.runtime.ProjectionPathFailedBatchTest.awaitHalted;
import static org.streamrune.runtime.ProjectionPathFailedBatchTest.errorCount;
import static org.streamrune.runtime.ProjectionPathFailedBatchTest.rowHeld;
import static org.streamrune.runtime.ProjectionPathFailedBatchTest.transientFailure;
import static org.streamrune.runtime.ProjectionPathGiveUpTest.awaitStandingBy;
import static org.streamrune.runtime.ProjectionPathStartAndLeaseTest.sleepsUntilTheNextDay;

import ch.qos.logback.classic.Level;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.streamrune.core.projection.ProjectionCommitFencedException;
import org.streamrune.core.projection.ProjectionCommitFencedException.Guard;
import org.streamrune.core.projection.ProjectionErrorStrategy;
import org.streamrune.runtime.PathHarness.Op;
import org.streamrune.runtime.ProjectionPathFailedBatchTest.Line;

/**
 * Which failures a scheduled projection counts for a batch, and what one start of the runner leaves
 * to the next.
 */
class ScheduledProjectionChunkTest {

  /** The batch was committed and the answer was lost: its failures are not those of the next. */
  @Test
  void theFailuresOfABatchThatIsPassed_doNotCountForTheNextOne() throws Exception {
    try (var harness = new PathHarness(Path.SCHEDULED).bound(4).sizes(10, 1)) {
      harness.onCommit(
          (commit, store) -> {
            if (commit.number() == 3) {
              store.run();
            }
            if (commit.number() <= 6) {
              throw new IllegalStateException("the batch fails");
            }
            store.run();
          });
      harness.startWith(2);
      harness.awaitThat(
          "the end", () -> harness.checkpoint() == 2 || harness.state().equals("ERROR"));

      assertThat(harness.checkpoint()).isEqualTo(2);
      assertThat(harness.applied()).isEqualTo(Map.of(1L, 1, 2L, 1));
    }
  }

  /** The batch was not given up: whoever leads next tries it as often as any other. */
  @Test
  void aLeaseLostAtTheGiveUp_startsTheCountAgain() throws Exception {
    try (var harness =
        new PathHarness(Path.SCHEDULED).strategy(ProjectionErrorStrategy.DLQ).bound(2).leased()) {
      harness.onBatch(
          delivery -> {
            if (delivery.number() == 2) {
              harness.leadership.revoke();
            }
            throw transientFailure();
          });
      harness.startWith(1);
      awaitStandingBy(harness);
      assertThat(harness.deadLetterEntries()).isEmpty();
      harness.leadership.grant();
      harness.awaitCheckpoint(1);

      assertThat(harness.deliveries()).hasSize(4);
      assertThat(harness.deadLetterEntries())
          .singleElement()
          .satisfies(entry -> assertThat(entry.attempts()).isEqualTo(2));
    }
  }

  @Test
  void aRejectedCommit_keepsTheCount() throws Exception {
    try (var harness = new PathHarness(Path.SCHEDULED).bound(2)) {
      harness.onCommit(
          (commit, store) -> {
            throw commit.number() == 2
                ? new ProjectionCommitFencedException(Guard.OVERLAP, "scripted")
                : new IllegalStateException("the batch fails");
          });
      harness.startWith(1);
      awaitHalted(harness);

      assertThat(harness.lastError()).isEqualTo("the batch fails");
      assertThat(harness.calls(Op.COMMIT)).hasSize(3);
    }
  }

  /** The next fire can be a day away. */
  @Test
  void aCheckpointThatWasNotSavedPastASkippedBatch_isSavedInTheSameFire() throws Exception {
    try (var harness =
        new PathHarness(Path.SCHEDULED)
            .strategy(ProjectionErrorStrategy.SKIP)
            .atLeastOnce()
            .firesOnce()) {
      harness.offsetFaults.failOnce("saveOffset");
      harness.onBatch(
          delivery -> {
            throw new IllegalStateException("a bug");
          });
      harness.startWith(1);
      harness.awaitThat("asleep", () -> sleepsUntilTheNextDay(harness));

      assertThat(harness.checkpoint()).isEqualTo(1);
      assertThat(harness.calls(Op.ADVANCE)).hasSize(2);
    }
  }

  /** Two failures of one batch, then another instance applies it: the next batch has none. */
  @Test
  void aTransientFailureOfTheNextBatch_afterTheLeaseCameBack_isItsFirst() throws Exception {
    try (var harness =
        new PathHarness(Path.SCHEDULED)
            .strategy(ProjectionErrorStrategy.SKIP)
            .bound(3)
            .sizes(10, 1)
            .leased()) {
      harness.onBatch(
          delivery -> {
            if (delivery.number() == 2) {
              harness.leadership.revoke();
            }
            if (delivery.number() <= 3) {
              throw transientFailure();
            }
          });
      harness.startWith(2);
      awaitStandingBy(harness);
      harness.moveTheCheckpointTo(1);
      harness.leadership.grant();
      harness.awaitCheckpoint(2);

      assertThat(harness.applied()).isEqualTo(Map.of(2L, 1));
    }
  }

  /** The line that says how long the runner waits is the only one. */
  @Test
  void aWaitForTheCheckpointRow_isOneLine() throws Exception {
    try (var harness = new PathHarness(Path.SCHEDULED)) {
      harness.onCommit(
          (commit, store) -> {
            if (commit.number() == 1) {
              throw rowHeld();
            }
            store.run();
          });
      harness.startWith(1);
      harness.awaitCheckpoint(1);

      assertLines(
          harness, List.of(Line.warn("waits for its checkpoint row; reading again from the")));
    }
  }

  /** There is no batch whose success would end the count of the waits. */
  @Test
  void aWaitForTheRowBeforeTheStamp_isOverOnceTheEpochIsStamped() throws Exception {
    try (var harness = new PathHarness(Path.SCHEDULED).leased().firesOnce()) {
      var held = new AtomicBoolean(true);
      harness.onStamp(
          epoch -> {
            if (held.getAndSet(false)) {
              throw rowHeld();
            }
          });
      harness.startWith(0);
      harness.awaitThat("asleep", () -> sleepsUntilTheNextDay(harness));

      assertThat(harness.calls(Op.STAMP)).hasSize(2);
      assertThat(errorCount(harness)).isZero();
    }
  }

  // ---- a stop while a batch is tried again ------------------------------------------------------

  @ParameterizedTest
  @EnumSource(ProjectionErrorStrategy.class)
  void aStopWhileABatchIsTriedAgain_isNoRecovery(ProjectionErrorStrategy strategy)
      throws Exception {
    try (var harness = new PathHarness(Path.SCHEDULED).strategy(strategy).bound(10)) {
      harness.onBatch(
          delivery -> {
            if (delivery.number() == 2) {
              harness.stopFromTheRunnersThread();
            }
            throw transientFailure();
          });
      harness.startWith(1);
      harness.awaitEnd();

      assertThat(harness.state()).isEqualTo("STOPPED");
      assertThat(harness.messages(Level.INFO)).noneMatch(line -> line.contains("recovered"));
      assertThat(harness.lastError()).contains("deadlock");
    }
  }

  @Test
  void aBatchThatIsSkippedDuringTheStop_isARecovery() throws Exception {
    try (var harness =
        new PathHarness(Path.SCHEDULED).strategy(ProjectionErrorStrategy.SKIP).bound(2)) {
      harness.onBatch(
          delivery -> {
            throw transientFailure();
          });
      harness.onCommit(
          (commit, store) -> {
            if (commit.isAdvance()) {
              harness.stopFromTheRunnersThread();
            }
            store.run();
          });
      harness.startWith(1);
      harness.awaitEnd();

      assertThat(harness.checkpoint()).isEqualTo(1);
      assertThat(harness.messages(Level.INFO))
          .filteredOn(line -> line.contains("recovered"))
          .hasSize(1);
      assertThat(harness.lastError()).isNull();
    }
  }

  // ---- the same runner, started again -----------------------------------------------------------

  @Test
  void aRunnerThatHalted_countsFromNoneAfterTheNextStart() throws Exception {
    try (var harness = new PathHarness(Path.SCHEDULED).bound(2)) {
      harness.onBatch(
          delivery -> {
            if (delivery.number() <= 3) {
              throw new IllegalStateException("a bug");
            }
          });
      harness.startWith(1);
      awaitHalted(harness);
      assertThat(harness.deliveries()).hasSize(2);
      harness.stop();
      harness.startTheSameScheduledRunner();
      harness.awaitCheckpoint(1);

      assertThat(harness.deliveries()).hasSize(4);
    }
  }

  @Test
  void aRejectionBeforeTheStop_isNoneOfTheNextStart() throws Exception {
    try (var harness =
        new PathHarness(Path.SCHEDULED).firesOnce().backoff(ProjectionPathFailedBatchTest.NEVER)) {
      harness.onCommit(
          (commit, store) -> {
            throw new ProjectionCommitFencedException(Guard.OVERLAP, "scripted");
          });
      harness.startWith(1);
      awaitRejections(harness, 1);
      harness.stop();
      harness.startTheSameScheduledRunner();
      awaitRejections(harness, 2);

      // Tolerated, and waited out, as the first one was.
      assertThat(harness.state()).isEqualTo("RUNNING");
      assertThat(harness.lastError()).isNull();
    }
  }

  private static void awaitRejections(PathHarness harness, int rejections) {
    harness.awaitThat(
        rejections + " rejections",
        () ->
            harness.messages(Level.INFO).stream()
                    .filter(line -> line.contains("atomic commit rejected"))
                    .count()
                == rejections);
  }
}
