package org.streamrune.runtime;

import static org.assertj.core.api.Assertions.assertThat;
import static org.streamrune.runtime.ProjectionPathStartAndLeaseTest.ops;
import static org.streamrune.runtime.ProjectionPathStartAndLeaseTest.sleepsUntilTheNextDay;

import ch.qos.logback.classic.Level;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.streamrune.core.projection.ProjectionCommitFencedException;
import org.streamrune.core.projection.ProjectionCommitFencedException.Guard;
import org.streamrune.runtime.PathHarness.Call;
import org.streamrune.runtime.PathHarness.Delivery;
import org.streamrune.runtime.PathHarness.Op;

/**
 * How a projection runner reads its pages, cuts them into batches and commits them, on every path,
 * and what it does when the outcome of a commit is a rejection, a failure or unknown.
 *
 * <p>Where the paths differ, the expected value is a {@code switch} over them.
 */
class ProjectionPathCommitTest {

  private static final Duration NEVER = Duration.ofHours(1);

  // ---- pages and batches ------------------------------------------------------------------------

  @ParameterizedTest
  @EnumSource(Path.class)
  void theSizeOfAPage_andItsBatches(Path path) throws Exception {
    try (var harness = new PathHarness(path).sizes(5, 3)) {
      harness.startWith(7);
      harness.awaitCheckpoint(7);

      assertThat(harness.calls(Op.READ_PAGE))
          .extracting(Call::size)
          .containsOnly(
              switch (path) {
                case CATCH_UP, SCHEDULED, POLLING -> 5;
                case LIVE -> 3; // a live runner reads pages of one batch
              });
      assertThat(harness.deliveries())
          .extracting(delivery -> delivery.offsets().size())
          .isEqualTo(
              switch (path) {
                case CATCH_UP, SCHEDULED, POLLING -> List.of(3, 2, 2);
                case LIVE -> List.of(3, 3, 1);
              });
    }
  }

  /** Only a live runner fills a batch that is larger than the page size. */
  @ParameterizedTest
  @EnumSource(Path.class)
  void aBatchLargerThanAPage(Path path) throws Exception {
    try (var harness = new PathHarness(path).sizes(2, 5)) {
      harness.startWith(5);
      harness.awaitCheckpoint(5);

      assertThat(harness.deliveries())
          .extracting(delivery -> delivery.offsets().size())
          .isEqualTo(
              switch (path) {
                case CATCH_UP, SCHEDULED, POLLING -> List.of(2, 2, 1);
                case LIVE -> List.of(5);
              });
    }
  }

  /** The statements of eight events, in pages of four and batches of two. */
  @ParameterizedTest
  @EnumSource(Path.class)
  void theCallsOfAPageAndABatch(Path path) throws Exception {
    try (var harness = new PathHarness(path).sizes(4, 2).firesOnce().pollingInterval(NEVER)) {
      harness.startWith(8);
      harness.awaitThat("the end is read", () -> lines(harness).contains("READ_PAGE 8"));

      assertThat(lines(harness))
          .isEqualTo(
              switch (path) {
                case CATCH_UP, SCHEDULED, POLLING ->
                    List.of(
                        "READ_CHECKPOINT",
                        "RECORD_START 0", // the first page of a projection that never began
                        "READ_CHECKPOINT",
                        "READ_PAGE 0",
                        "COMMIT 2",
                        "COMMIT 4",
                        "READ_CHECKPOINT",
                        "READ_PAGE 4",
                        "COMMIT 6",
                        "COMMIT 8",
                        "READ_CHECKPOINT",
                        "READ_PAGE 8");
                // The live subscription saves the checkpoint again after each commit.
                case LIVE ->
                    List.of(
                        "READ_CHECKPOINT",
                        "READ_PAGE 0",
                        "COMMIT 2",
                        "SAVE_CHECKPOINT 2",
                        "READ_CHECKPOINT",
                        "READ_PAGE 2",
                        "COMMIT 4",
                        "SAVE_CHECKPOINT 4",
                        "READ_CHECKPOINT",
                        "READ_PAGE 4",
                        "COMMIT 6",
                        "SAVE_CHECKPOINT 6",
                        "READ_CHECKPOINT",
                        "READ_PAGE 6",
                        "COMMIT 8",
                        "SAVE_CHECKPOINT 8",
                        "READ_CHECKPOINT",
                        "READ_PAGE 8");
              });
    }
  }

  // ---- a commit ---------------------------------------------------------------------------------

  @ParameterizedTest
  @EnumSource(Path.class)
  void theLeaseIsLookedAtBeforeEachCommit_whichCarriesItsEpoch(Path path) throws Exception {
    try (var harness = new PathHarness(path).leased().sizes(10, 2)) {
      harness.startWith(4);
      harness.awaitCheckpoint(4);

      List<Call> commits = harness.calls(Op.COMMIT);
      assertThat(commits).hasSize(2);
      for (Call commit : commits) {
        List<Call> before =
            harness.calls().stream()
                .takeWhile(call -> call != commit)
                .filter(call -> call.thread().equals(commit.thread()))
                .toList();
        if (path == Path.POLLING) { // it has no lease
          assertThat(commit.epoch()).isZero();
          assertThat(ops(before)).doesNotContain(Op.LEASE_CHECK);
        } else {
          assertThat(commit.epoch()).isEqualTo(1);
          assertThat(before.getLast().op()).isEqualTo(Op.LEASE_CHECK);
        }
      }
    }
  }

  /** Only a projection that writes in the checkpoint's transaction has a read model there. */
  @ParameterizedTest
  @EnumSource(Path.class)
  void theReadModelIsPreparedBeforeEachBatch_ofATransactionalProjection(Path path)
      throws Exception {
    try (var harness = new PathHarness(path).sizes(10, 2)) {
      harness.startWith(4);
      harness.awaitCheckpoint(4);
      assertThat(harness.prepared()).isEqualTo(2);
    }
    try (var harness = new PathHarness(path).sizes(10, 2).atLeastOnce()) {
      harness.startWith(4);
      harness.awaitCheckpoint(4);
      assertThat(harness.prepared()).isZero();
    }
  }

  @ParameterizedTest
  @EnumSource(Path.class)
  void aStopDuringABatch(Path path) throws Exception {
    try (var harness = new PathHarness(path)) {
      var inFlight = new CountDownLatch(1);
      var release = new CountDownLatch(1);
      var interrupted = new AtomicBoolean();
      harness.onBatch(
          delivery -> {
            inFlight.countDown();
            try {
              release.await();
            } catch (InterruptedException e) {
              interrupted.set(true);
              throw new IllegalStateException(e);
            }
          });
      harness.startWith(2);
      inFlight.await();

      if (path == Path.POLLING) {
        // The polling runner holds nothing back from an interrupt of its caller.
        harness.stop();
        assertThat(harness.awaitEnd().thrown()).hasRootCauseInstanceOf(InterruptedException.class);
        assertThat(interrupted).isTrue();
        assertThat(harness.checkpoint()).isZero();
      } else {
        Thread stopper = harness.stopWhileBusy();
        release.countDown();
        assertThat(stopper.join(PathHarness.LIMIT)).isTrue();
        assertThat(harness.awaitEnd().thrown()).isNull();
        assertThat(interrupted).isFalse();
        assertThat(harness.checkpoint()).isEqualTo(2);
      }
    }
  }

  // ---- a commit that does not succeed -----------------------------------------------------------

  /** How often a batch may fail in a row before the projection halts, across a lost lease. */
  @ParameterizedTest
  @EnumSource(
      value = Path.class,
      names = {"CATCH_UP", "LIVE", "SCHEDULED"})
  void theFailuresCountedBeforeALostLease(Path path) throws Exception {
    try (var harness = new PathHarness(path).leased().bound(3)) {
      harness.onBatch(
          delivery -> {
            if (delivery.number() == 2) {
              harness.leadership.revoke();
            }
            throw new IllegalStateException("the batch fails");
          });
      harness.startWith(1);
      harness.awaitThat("the second failure", () -> harness.deliveries().size() == 2);
      int tries = harness.leadership.attempts();
      harness.awaitThat("standing by", () -> harness.leadership.attempts() > tries);
      harness.leadership.grant();
      harness.awaitEnd();

      assertThat(harness.state()).isEqualTo("ERROR");
      assertThat(harness.deliveries())
          .hasSize(
              switch (path) {
                case CATCH_UP, LIVE -> 2 + 3; // the count starts again with the next lease
                default -> 3; // the scheduled runner goes on with the count it had
              });
    }
  }

  static Stream<Arguments> pathsAndGuards() {
    return Stream.of(Path.values())
        .flatMap(
            path ->
                Stream.of(Guard.OVERLAP, Guard.MONOTONIC).map(guard -> Arguments.of(path, guard)));
  }

  /** A rejection that names no newer leader: the runner leads on and reads the page again. */
  @ParameterizedTest
  @MethodSource("pathsAndGuards")
  void aFirstRejection(Path path, Guard guard) throws Exception {
    try (var harness = new PathHarness(path).leased().firesOnce()) {
      rejectTheFirstCommit(harness, guard);
      harness.startWith(2);

      switch (path) {
        case CATCH_UP -> {
          // The catch-up ends and the runner is live, with its events still to be read.
          harness.awaitCheckpoint(2);
          assertThat(harness.allCalls(Op.COMMIT))
              .extracting(Call::state)
              .containsExactly("CATCHING_UP", "LIVE");
          assertThat(harness.leadership.attempts()).isEqualTo(1);
        }
        case LIVE -> {
          harness.awaitCheckpoint(2);
          assertThat(harness.calls(Op.COMMIT))
              .extracting(Call::state)
              .containsExactly("LIVE", "LIVE");
          assertThat(harness.leadership.attempts()).isEqualTo(1);
        }
        case SCHEDULED -> {
          // The scheduled runner leaves the page to the next fire of its cron, a day away here.
          harness.awaitThat("asleep", () -> sleepsUntilTheNextDay(harness));
          assertThat(harness.calls(Op.READ_PAGE)).hasSize(1);
          assertThat(harness.checkpoint()).isZero();
          assertThat(harness.lastError()).isNull();
        }
        case POLLING ->
            assertThat(harness.awaitEnd().thrown())
                .isInstanceOf(ProjectionCommitFencedException.class);
      }
      assertThat(harness.messages(Level.INFO))
          .filteredOn(line -> line.contains("atomic commit rejected (" + guard + " guard)"))
          .hasSize(path == Path.POLLING ? 0 : 1);
      assertThat(harness.messages(Level.WARN)).isEmpty();
      assertThat(harness.messages(Level.ERROR)).isEmpty();
    }
  }

  @Test
  void aFirstRejection_isResolvedAtTheNextFire() throws Exception {
    try (var harness = new PathHarness(Path.SCHEDULED).leased()) {
      rejectTheFirstCommit(harness, Guard.OVERLAP);
      harness.startWith(2);
      harness.awaitCheckpoint(2);

      assertThat(ops(harness.calls(Op.TRY_ACQUIRE, Op.COMMIT)))
          .startsWith(Op.TRY_ACQUIRE, Op.COMMIT, Op.TRY_ACQUIRE, Op.COMMIT);
    }
  }

  private static void rejectTheFirstCommit(PathHarness harness, Guard guard) {
    harness.onCommit(
        (commit, store) -> {
          if (commit.number() == 1) {
            throw new ProjectionCommitFencedException(guard, "scripted");
          }
          store.run();
        });
  }

  /** What the store holds when the runner is told that its first commit failed. */
  private enum Outcome {
    /** One transaction, committed: the answer was lost. */
    COMMITTED(true, true),
    /** One transaction, rolled back after the projection had written. */
    ROLLED_BACK(true, false),
    /** An idempotent projection wrote, and the checkpoint was saved: the answer was lost. */
    SAVED(false, true),
    /** An idempotent projection wrote, and the checkpoint was not saved. */
    NOT_SAVED(false, false);

    final boolean transactional;
    final boolean moved;

    Outcome(boolean transactional, boolean moved) {
      this.transactional = transactional;
      this.moved = moved;
    }
  }

  static Stream<Arguments> pathsAndOutcomes() {
    return Stream.of(Path.values())
        .flatMap(path -> Stream.of(Outcome.values()).map(outcome -> Arguments.of(path, outcome)));
  }

  /**
   * The runner reads on from what the checkpoint says: a batch behind it is not handed over again,
   * one before it is, and no event is left out.
   */
  @ParameterizedTest
  @MethodSource("pathsAndOutcomes")
  void aCommitThatFailed_afterTheProjectionHadWritten(Path path, Outcome outcome) throws Exception {
    try (var harness = new PathHarness(path).sizes(10, 2)) {
      switch (outcome) {
        case COMMITTED ->
            harness.onCommit(
                (commit, store) -> {
                  store.run();
                  failTheFirst(commit.number());
                });
        case ROLLED_BACK -> harness.onWritten(delivery -> failTheFirst(delivery.number()));
        case SAVED -> harness.atLeastOnce().offsetFaults.crashAfter("saveOffset");
        case NOT_SAVED -> harness.atLeastOnce().offsetFaults.failOnce("saveOffset");
      }
      harness.startWith(4);
      if (path == Path.POLLING && outcome.transactional) {
        // The polling runner throws the failure; its next run goes on from the checkpoint.
        assertThat(harness.awaitEnd().thrown()).hasMessage("the first one fails");
        assertThat(harness.checkpoint()).isEqualTo(outcome.moved ? 2 : 0);
        harness.start();
      }
      harness.awaitCheckpoint(4);

      assertThat(harness.deliveries())
          .extracting(Delivery::offsets)
          .isEqualTo(
              outcome.moved
                  ? List.of(List.of(1L, 2L), List.of(3L, 4L))
                  : List.of(List.of(1L, 2L), List.of(1L, 2L), List.of(3L, 4L)));
      int times = outcome == Outcome.NOT_SAVED ? 2 : 1;
      assertThat(harness.applied()).isEqualTo(Map.of(1L, times, 2L, times, 3L, 1, 4L, 1));
      assertThat(harness.metrics.count("projection.failed", harness.name.value()))
          .as("counted as failed, whatever the store holds")
          .isEqualTo(1);
    }
  }

  private static void failTheFirst(int number) {
    if (number == 1) {
      throw new IllegalStateException("the first one fails");
    }
  }

  /** The calls about pages and checkpoints, each with the offset it names. */
  private static List<String> lines(PathHarness harness) {
    return harness
        .calls(Op.RECORD_START, Op.READ_CHECKPOINT, Op.READ_PAGE, Op.COMMIT, Op.SAVE_CHECKPOINT)
        .stream()
        .map(
            call ->
                call.op() == Op.READ_CHECKPOINT
                    ? "READ_CHECKPOINT"
                    : call.op() + " " + call.offset())
        .toList();
  }
}
