package org.streamrune.runtime;

import static org.assertj.core.api.Assertions.assertThat;
import static org.streamrune.runtime.ProjectionPathFailedBatchTest.NEVER;
import static org.streamrune.runtime.ProjectionPathFailedBatchTest.assertFirstLines;
import static org.streamrune.runtime.ProjectionPathFailedBatchTest.assertLines;
import static org.streamrune.runtime.ProjectionPathFailedBatchTest.awaitAlarms;
import static org.streamrune.runtime.ProjectionPathFailedBatchTest.awaitHalted;
import static org.streamrune.runtime.ProjectionPathFailedBatchTest.awaitUninterrupted;
import static org.streamrune.runtime.ProjectionPathFailedBatchTest.errorCount;
import static org.streamrune.runtime.ProjectionPathFailedBatchTest.pathsAnd;
import static org.streamrune.runtime.ProjectionPathFailedBatchTest.pathsWithAStrategy;
import static org.streamrune.runtime.ProjectionPathFailedBatchTest.rowHeld;
import static org.streamrune.runtime.ProjectionPathFailedBatchTest.transientFailure;

import ch.qos.logback.classic.Level;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.stream.Stream;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.streamrune.core.projection.ProjectionCommitFencedException;
import org.streamrune.core.projection.ProjectionCommitFencedException.Guard;
import org.streamrune.core.projection.ProjectionErrorStrategy;
import org.streamrune.runtime.PathHarness.Call;
import org.streamrune.runtime.PathHarness.Delivery;
import org.streamrune.runtime.PathHarness.Op;
import org.streamrune.runtime.ProjectionPathFailedBatchTest.Line;

/**
 * How {@code SKIP} and {@code DLQ} give a failed batch up, on the paths that have a strategy: the
 * dead letter, the move of the checkpoint without a batch, and what happens when either of them
 * fails, or the lease or the runner goes away first.
 *
 * <p>Where the paths differ, the expected value is a {@code switch} over them.
 */
class ProjectionPathGiveUpTest {

  private static final ProjectionErrorStrategy[] GIVING_UP = {
    ProjectionErrorStrategy.SKIP, ProjectionErrorStrategy.DLQ
  };

  static Stream<Arguments> pathsAndStrategies() {
    return pathsAnd(pathsWithAStrategy(), GIVING_UP);
  }

  private static void failTheFirstBatch(PathHarness harness) {
    harness.onBatch(
        delivery -> {
          if (delivery.number() == 1) {
            throw new IllegalStateException("a bug");
          }
        });
  }

  /** A runner that waits after a failed try until it is stopped. */
  private static PathHarness waitingForGood(Path path, ProjectionErrorStrategy strategy) {
    return new PathHarness(path).strategy(strategy).backoff(NEVER).pollingInterval(NEVER);
  }

  // ---- given up ---------------------------------------------------------------------------------

  /**
   * The lease, the dead letter, the checkpoint; then the next batch, of the same page. The lease is
   * looked at before the batch is given up, and again right before each of the two writes.
   */
  @ParameterizedTest
  @MethodSource("pathsAndStrategies")
  void theStepsOfAGiveUp(Path path, ProjectionErrorStrategy strategy) throws Exception {
    try (var harness = new PathHarness(path).strategy(strategy).leased().sizes(10, 2)) {
      harness.onBatch(
          delivery -> {
            if (delivery.offsets().contains(3L)) {
              throw new IllegalStateException("a bug");
            }
          });
      harness.startWith(6);
      harness.awaitCheckpoint(6);

      var expected = new ArrayList<Op>();
      expected.add(Op.LEASE_CHECK);
      if (strategy == ProjectionErrorStrategy.DLQ) {
        expected.add(Op.LEASE_CHECK);
        expected.add(Op.SAVE_DEAD_LETTER);
      }
      expected.add(Op.LEASE_CHECK);
      expected.add(Op.ADVANCE);
      if (path == Path.LIVE) {
        expected.add(Op.SAVE_CHECKPOINT); // by the live subscription, to the same offset
        expected.add(Op.READ_PAGE);
      }
      expected.add(Op.LEASE_CHECK);
      assertThat(callsBetweenTheSecondAndTheThirdBatch(harness)).isEqualTo(expected);

      Call advance = harness.calls(Op.ADVANCE).getFirst();
      assertThat(advance.offset()).isEqualTo(4);
      assertThat(advance.epoch()).isEqualTo(1);
      assertThat(harness.calls(Op.ADVANCE)).hasSize(1);
      assertThat(harness.applied()).isEqualTo(Map.of(1L, 1, 2L, 1, 5L, 1, 6L, 1));
    }
  }

  private static List<Op> callsBetweenTheSecondAndTheThirdBatch(PathHarness harness) {
    List<Call> calls = harness.calls();
    Call failed = harness.calls(Op.HANDLE).get(1);
    Call next = harness.calls(Op.COMMIT).get(2);
    return calls.subList(calls.indexOf(failed) + 1, calls.indexOf(next)).stream()
        .filter(call -> call.thread().equals(failed.thread()))
        .map(Call::op)
        .filter(op -> op != Op.READ_CHECKPOINT)
        .toList();
  }

  static Stream<Arguments> pathsAndTries() {
    return pathsAnd(pathsWithAStrategy(), new Integer[] {1, 3});
  }

  /** The entry holds the failed batch and the tries: one of a bug, all of a transient failure. */
  @ParameterizedTest
  @MethodSource("pathsAndTries")
  void theDeadLetterOfABatch(Path path, int tries) throws Exception {
    try (var harness =
        new PathHarness(path).strategy(ProjectionErrorStrategy.DLQ).bound(3).sizes(10, 2)) {
      RuntimeException failure =
          tries == 1 ? new IllegalStateException("a bug") : transientFailure();
      harness.onBatch(
          delivery -> {
            if (delivery.offsets().contains(3L)) {
              throw failure;
            }
          });
      harness.startWith(5);
      harness.awaitCheckpoint(5);

      assertThat(harness.deadLetterEntries())
          .singleElement()
          .satisfies(
              entry -> {
                assertThat(entry.fromOffset().value()).isEqualTo(3);
                assertThat(entry.toOffset().value()).isEqualTo(4);
                assertThat(entry.batchSize()).isEqualTo(2);
                assertThat(entry.errorType()).isEqualTo(failure.getClass().getName());
                assertThat(entry.errorMessage()).isEqualTo(failure.getMessage());
                assertThat(entry.attempts()).isEqualTo(tries);
              });
      assertThat(harness.deliveries()).hasSize(2 + tries);
      assertThat(harness.metrics.count("projection.failed", harness.name.value())).isEqualTo(tries);
      harness.awaitThat(
          "counted",
          () -> harness.metrics.count("projection.deadLettered", harness.name.value()) == 1);
    }
  }

  static Stream<Arguments> pathsStrategiesAndKinds() {
    return pathsAndStrategies()
        .flatMap(
            given ->
                Stream.of(true, false)
                    .map(bug -> Arguments.of(given.get()[0], given.get()[1], bug)));
  }

  /** A bug, or a transient failure whose tries are used up. */
  @ParameterizedTest
  @MethodSource("pathsStrategiesAndKinds")
  void theLinesOfAGiveUp(Path path, ProjectionErrorStrategy strategy, boolean bug)
      throws Exception {
    try (var harness = new PathHarness(path).strategy(strategy).bound(1)) {
      harness.onBatch(
          delivery -> {
            throw bug ? new IllegalStateException("a bug") : transientFailure();
          });
      harness.startWith(2);
      harness.awaitCheckpoint(2);

      String thrown = bug ? "a bug" : "deadlock";
      if (strategy == ProjectionErrorStrategy.SKIP) {
        assertLines(harness, List.of(skipped(thrown)));
        return;
      }
      Line givenUp =
          bug
              ? Line.warn("dead-lettering after first failure and continuing", thrown)
              : Line.warn("TRANSIENT error exhausted the retry bound (1)");
      assertLines(
          harness,
          List.of(
              givenUp, Line.error("failed batch [1-2] written to dead letter store. Continuing")));
    }
  }

  private static Line skipped(String thrown) {
    return Line.warn("skipping batch [1-2] of 2 event(s) after 1 failure(s) in a row", thrown);
  }

  // ---- a write of the give-up fails -------------------------------------------------------------

  /** The checkpoint stays before a batch whose dead letter is not written. */
  @ParameterizedTest
  @MethodSource("org.streamrune.runtime.ProjectionPathFailedBatchTest#pathsWithAStrategy")
  void aDeadLetterThatCannotBeWritten(Path path) throws Exception {
    try (var harness = waitingForGood(path, ProjectionErrorStrategy.DLQ)) {
      harness.onBatch(
          delivery -> {
            throw new IllegalStateException("a bug");
          });
      harness.deadLetterFaults.failAlways("save").throwing(ProjectionPathGiveUpTest::storeAway);
      harness.startWith(2);

      Line givenUp = Line.warn("dead-lettering after first failure and continuing", "a bug");
      List<Line> expected =
          switch (path) {
            case CATCH_UP, SCHEDULED ->
                List.of(
                    givenUp,
                    Line.error("NOT advancing past the range", "the store is away"),
                    Line.warn("dead-letter WRITE failed (attempt 1/3, backoff 7200000ms)"));
            case LIVE ->
                List.of(
                    givenUp,
                    Line.error("NOT advancing past the range", "the store is away"),
                    Line.warn("dead-letter WRITE failed (attempt 1/3)"),
                    // The live subscription logs the failure of the batch.
                    Line.error("failed (1 consecutive failure(s)); retrying in", "a bug"));
            default -> throw new AssertionError(path);
          };
      awaitAlarms(harness, expected.size());
      assertLines(harness, expected);
      if (path == Path.SCHEDULED) {
        harness.awaitThat("the status", () -> "a bug".equals(harness.lastError()));
      } else {
        assertThat(harness.lastError()).isNull();
      }
      assertThat(harness.calls(Op.ADVANCE)).isEmpty();
      assertThat(harness.checkpoint()).isZero();
      assertThat(errorCount(harness)).isEqualTo(1);
    }
  }

  private static RuntimeException storeAway() {
    return new IllegalStateException("the store is away");
  }

  static Stream<Arguments> pathsAndHeld() {
    return pathsAnd(pathsWithAStrategy(), new Boolean[] {true, false});
  }

  /** The checkpoint cannot be moved past the batch: its row is held, or the store is away. */
  @ParameterizedTest
  @MethodSource("pathsAndHeld")
  void aCheckpointThatCannotBeMovedPastTheBatch(Path path, boolean held) throws Exception {
    try (var harness = waitingForGood(path, ProjectionErrorStrategy.SKIP)) {
      harness.onBatch(
          delivery -> {
            throw new IllegalStateException("a bug");
          });
      harness.onCommit(
          (commit, store) -> {
            if (commit.isAdvance()) {
              throw held ? rowHeld() : storeAway();
            }
            store.run();
          });
      harness.startWith(2);

      Line skipped = skipped("a bug");
      String notMoved = "failed to advance the checkpoint past the SKIP/DLQ'd ";
      List<Line> expected =
          switch (path) {
            case CATCH_UP, SCHEDULED ->
                List.of(
                    skipped,
                    held
                        ? Line.warn("waits for its checkpoint row to move past the SKIP/DLQ'd")
                        : Line.warn(notMoved + "batch [1-2]", "the store is away"));
            case LIVE ->
                held
                    ? List.of(
                        skipped,
                        Line.warn("waits for its checkpoint row to move past the SKIP/DLQ'd batch"))
                    : List.of(
                        skipped,
                        Line.warn(notMoved + "batch [1-2] —", "the store is away"),
                        Line.error("Poll loop", "the store is away"));
            default -> throw new AssertionError(path);
          };
      awaitAlarms(harness, expected.size());
      assertLines(harness, expected);
      assertThat(harness.checkpoint()).isZero();
      // One error is the failed batch, the other one the wait for the row.
      assertThat(errorCount(harness)).isEqualTo(held ? 2 : 1);
    }
  }

  /** The dead letter says that the batch was given up once, not that it is missing. */
  @ParameterizedTest
  @MethodSource("org.streamrune.runtime.ProjectionPathFailedBatchTest#pathsWithAStrategy")
  void aDeadLetterStays_whenTheCheckpointDidNotMove_andTheBatchThenGoesThrough(Path path)
      throws Exception {
    try (var harness = new PathHarness(path).strategy(ProjectionErrorStrategy.DLQ)) {
      failTheFirstBatch(harness);
      harness.onCommit(
          (commit, store) -> {
            if (commit.isAdvance()) {
              throw storeAway();
            }
            store.run();
          });
      harness.startWith(2);
      harness.awaitCheckpoint(2);

      assertThat(harness.calls(Op.ADVANCE)).hasSize(1);
      assertThat(harness.applied()).isEqualTo(Map.of(1L, 1, 2L, 1));
      assertThat(harness.deadLetterEntries()).hasSize(1);
      assertThat(harness.metrics.count("projection.deadLettered", harness.name.value())).isZero();
    }
  }

  // ---- the move of the checkpoint is rejected ---------------------------------------------------

  /** Another writer has moved the checkpoint: tolerated once, and the second time it halts. */
  @ParameterizedTest
  @MethodSource("org.streamrune.runtime.ProjectionPathFailedBatchTest#pathsWithAStrategy")
  void aMovePastTheBatchThatIsRejectedTwice_haltsTheProjection(Path path) throws Exception {
    try (var harness = new PathHarness(path).strategy(ProjectionErrorStrategy.SKIP)) {
      harness.onBatch(
          delivery -> {
            throw new IllegalStateException("a bug");
          });
      harness.onCommit(
          (commit, store) -> {
            if (commit.isAdvance()) {
              throw new ProjectionCommitFencedException(Guard.MONOTONIC, "scripted");
            }
            store.run();
          });
      harness.startWith(2);

      Throwable thrown = awaitHalted(harness);
      if (path == Path.CATCH_UP) {
        assertThat(thrown).isInstanceOf(ProjectionCheckpointDivergedException.class);
      } else {
        assertThat(thrown).isNull();
      }
      assertThat(harness.lastError()).contains("rejected two commits in a row");
      assertThat(harness.checkpoint()).isZero();
      assertThat(harness.allCalls(Op.ADVANCE))
          .extracting(Call::state)
          .startsWith(
              switch (path) {
                case CATCH_UP -> new String[] {"CATCHING_UP", "CATCHING_UP"};
                case LIVE -> new String[] {"LIVE", "LIVE"};
                default -> new String[] {"", ""};
              });
      assertThat(harness.messages(Level.INFO))
          .filteredOn(line -> line.contains("checkpoint advance to 2 rejected (MONOTONIC guard)"))
          .hasSize(1);
      Line halted = Line.error("halting on a configuration error");
      assertFirstLines(
          harness,
          switch (path) {
            case CATCH_UP, SCHEDULED ->
                List.of(
                    skipped("a bug"),
                    // The batch is the same one, and so its count goes on.
                    Line.warn("skipping batch [1-2] of 2 event(s) after 2 failure(s)", "a bug"),
                    halted);
            case LIVE ->
                List.of(
                    skipped("a bug"),
                    Line.warn("skipping batch [1-2] of 2 event(s) after 2 failure(s)", "a bug"),
                    halted,
                    Line.error("; retrying in", harness.lastError()));
            default -> throw new AssertionError(path);
          });
    }
  }

  @ParameterizedTest
  @MethodSource("pathsAndStrategies")
  void aMovePastTheBatchThatANewerLeaderFences_leavesTheBatchToThatLeader(
      Path path, ProjectionErrorStrategy strategy) throws Exception {
    try (var harness = new PathHarness(path).strategy(strategy).leased()) {
      failTheFirstBatch(harness);
      harness.onCommit(
          (commit, store) -> {
            if (commit.isAdvance()) {
              harness.leadership.revoke();
              throw new ProjectionCommitFencedException(Guard.EPOCH_FENCE, "scripted");
            }
            store.run();
          });
      harness.startWith(2);
      awaitStandingBy(harness);

      assertThat(harness.checkpoint()).isZero();
      assertThat(harness.lastError()).isNull();
      assertThat(harness.messages(Level.INFO))
          .filteredOn(line -> line.contains("checkpoint advance to 2 rejected (EPOCH_FENCE guard)"))
          .hasSize(1);
      assertThat(harness.messages(Level.WARN))
          .noneMatch(line -> line.contains("failed to advance"));

      harness.leadership.grant();
      harness.awaitCheckpoint(2);
      assertThat(harness.applied()).isEqualTo(Map.of(1L, 1, 2L, 1));
      assertThat(harness.allCalls(Op.ADVANCE)).hasSize(1);
    }
  }

  /** Waits until a runner whose lease was revoked has asked for it again, and got none. */
  static void awaitStandingBy(PathHarness harness) {
    harness.awaitThat(
        "standing by",
        () -> harness.allCalls(Op.TRY_ACQUIRE).stream().anyMatch(call -> call.epoch() == 0));
    harness.awaitThat(
        "the state of a standby",
        () -> harness.state().equals(harness.path == Path.SCHEDULED ? "SLEEPING" : "STANDBY"));
  }

  // ---- the lease or the runner goes away first --------------------------------------------------

  @ParameterizedTest
  @MethodSource("pathsAndStrategies")
  void aLeaseLostWhileTheBatchFailed_givesNothingUp(Path path, ProjectionErrorStrategy strategy)
      throws Exception {
    try (var harness = new PathHarness(path).strategy(strategy).leased()) {
      harness.onBatch(
          delivery -> {
            if (delivery.number() == 1) {
              harness.leadership.revoke();
              throw new IllegalStateException("a bug");
            }
          });
      harness.startWith(2);
      awaitStandingBy(harness);

      assertNothingGivenUp(harness);
      assertThat(harness.messages(Level.INFO))
          .filteredOn(
              line -> line.contains("lost leadership before a " + strategy + " checkpoint advance"))
          .hasSize(1);

      harness.leadership.grant();
      harness.awaitCheckpoint(2);
      assertThat(harness.applied()).isEqualTo(Map.of(1L, 1, 2L, 1));
    }
  }

  /** The failure may be the stop itself: the next start reads the batch again. */
  @ParameterizedTest
  @MethodSource("pathsAndStrategies")
  void aBatchThatFailsWhileTheRunnerStops_isNotGivenUp(Path path, ProjectionErrorStrategy strategy)
      throws Exception {
    try (var harness = new PathHarness(path).strategy(strategy)) {
      var inFlight = new CountDownLatch(1);
      var release = new CountDownLatch(1);
      harness.onBatch(
          delivery -> {
            if (delivery.number() == 1) {
              inFlight.countDown();
              awaitUninterrupted(release);
              throw new IllegalStateException("a bug");
            }
          });
      harness.startWith(2);
      inFlight.await();
      Thread stopper = harness.stopWhileBusy();
      release.countDown();
      assertThat(stopper.join(PathHarness.LIMIT)).isTrue();

      assertThat(harness.awaitEnd().thrown()).isNull();
      assertThat(harness.state()).isEqualTo("STOPPED");
      assertNothingGivenUp(harness);
      assertThat(harness.messages(Level.INFO))
          .filteredOn(line -> line.contains("is neither skipped nor dead-lettered"))
          .hasSize(1);

      harness.start();
      harness.awaitCheckpoint(2);
      assertThat(harness.deliveries())
          .extracting(Delivery::offsets)
          .containsExactly(List.of(1L, 2L), List.of(1L, 2L));
    }
  }

  private static void assertNothingGivenUp(PathHarness harness) {
    assertThat(harness.allCalls(Op.SAVE_DEAD_LETTER, Op.ADVANCE)).isEmpty();
    assertThat(harness.checkpoint()).isZero();
    assertLines(harness, List.of()); // no line announces what is not done
  }

  /** The dead letter and the checkpoint belong together: a stop between the two waits for both. */
  @ParameterizedTest
  @EnumSource(
      value = Path.class,
      names = {"CATCH_UP", "SCHEDULED", "LIVE"})
  void aStopAfterTheDeadLetter_letsTheCheckpointFollow(Path path) throws Exception {
    try (var harness = new PathHarness(path).strategy(ProjectionErrorStrategy.DLQ)) {
      harness.onBatch(
          delivery -> {
            if (delivery.number() == 1) {
              throw new IllegalStateException("a bug");
            }
          });
      Runnable stop =
          () -> {
            Thread stopper = Thread.ofPlatform().daemon().start(harness::stop);
            while (stopper.getState() != Thread.State.TIMED_WAITING) {
              Thread.onSpinWait();
            }
          };
      try (var _ = OnLogLine.containing("written to dead letter store", stop)) {
        harness.startWith(2);
        harness.awaitThat("stopped", () -> harness.state().equals("STOPPED"));
      }
      assertThat(harness.deadLetterEntries()).hasSize(1);
      assertThat(harness.calls(Op.ADVANCE)).hasSize(1);
      assertThat(harness.messages(Level.INFO)).noneMatch(line -> line.contains("nor dead-letter"));
    }
  }
}
