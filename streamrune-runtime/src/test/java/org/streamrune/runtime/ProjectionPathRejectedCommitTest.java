package org.streamrune.runtime;

import static org.assertj.core.api.Assertions.assertThat;
import static org.streamrune.runtime.ProjectionPathFailedBatchTest.assertFirstLines;
import static org.streamrune.runtime.ProjectionPathFailedBatchTest.assertLines;
import static org.streamrune.runtime.ProjectionPathFailedBatchTest.awaitHalted;
import static org.streamrune.runtime.ProjectionPathFailedBatchTest.errorCount;
import static org.streamrune.runtime.ProjectionPathFailedBatchTest.pathsAnd;
import static org.streamrune.runtime.ProjectionPathGiveUpTest.awaitStandingBy;

import ch.qos.logback.classic.Level;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.streamrune.core.projection.ProjectionCommitFencedException;
import org.streamrune.core.projection.ProjectionCommitFencedException.Guard;
import org.streamrune.core.projection.ProjectionErrorStrategy;
import org.streamrune.runtime.PathHarness.Call;
import org.streamrune.runtime.PathHarness.Op;
import org.streamrune.runtime.ProjectionPathFailedBatchTest.Line;

/**
 * What a projection runner does with a commit that the store rejects because of its checkpoint, on
 * every path: a newer leader has fenced it, or the checkpoint is not where the runner read it.
 *
 * <p>Where the paths differ, the expected value is a {@code switch} over them.
 */
class ProjectionPathRejectedCommitTest {

  static Stream<Arguments> pathsAndGivingUp() {
    return pathsAnd(
        Stream.of(Path.values()),
        new ProjectionErrorStrategy[] {ProjectionErrorStrategy.SKIP, ProjectionErrorStrategy.DLQ});
  }

  /** The batch is the newer leader's: it is no failure, and no strategy sees it. */
  @ParameterizedTest
  @MethodSource("pathsAndGivingUp")
  void aCommitThatANewerLeaderFences(Path path, ProjectionErrorStrategy strategy) throws Exception {
    try (var harness = new PathHarness(path).strategy(strategy).leased()) {
      harness.onCommit(
          (commit, store) -> {
            if (commit.number() == 1) {
              harness.leadership.revoke();
              throw new ProjectionCommitFencedException(Guard.EPOCH_FENCE, "scripted");
            }
            store.run();
          });
      harness.startWith(2);

      if (path == Path.POLLING) {
        // The polling runner throws it.
        assertThat(harness.awaitEnd().thrown()).isInstanceOf(ProjectionCommitFencedException.class);
        assertThat(failed(harness)).isZero();
        assertLines(harness, List.of());
        return;
      }
      awaitStandingBy(harness);
      assertThat(failed(harness)).isZero();
      assertThat(errorCount(harness)).isZero();
      assertThat(harness.lastError()).isNull();
      assertThat(harness.allCalls(Op.ADVANCE, Op.SAVE_DEAD_LETTER)).isEmpty();
      assertLines(harness, List.of());
      assertThat(harness.messages(Level.INFO))
          .filteredOn(line -> line.contains("atomic commit rejected (EPOCH_FENCE guard)"))
          .hasSize(1);
      assertThat(harness.messages(Level.INFO))
          .filteredOn(line -> line.contains("pausing: Leadership lost"))
          .satisfies(
              lines -> {
                if (path == Path.LIVE) {
                  assertThat(lines).isNotEmpty(); // at each try until the subscription is closed
                } else {
                  assertThat(lines).isEmpty();
                }
              });

      harness.leadership.grant();
      harness.awaitCheckpoint(2);
      assertThat(harness.allCalls(Op.COMMIT)).extracting(Call::epoch).containsExactly(1L, 2L);
    }
  }

  /** A runner that believes in its lease goes on asking, for as long as the fence rejects it. */
  @ParameterizedTest
  @MethodSource("org.streamrune.runtime.ProjectionPathFailedBatchTest#pathsWithAStrategy")
  void fencedCommitsUnderALeaseThatIsStillHeld_neverHalt(Path path) throws Exception {
    try (var harness = new PathHarness(path).leased().bound(2)) {
      harness.onCommit(
          (commit, store) -> {
            if (commit.number() <= 4) {
              throw new ProjectionCommitFencedException(Guard.EPOCH_FENCE, "scripted");
            }
            store.run();
          });
      harness.startWith(2);
      harness.awaitCheckpoint(2);

      assertThat(harness.state()).isNotEqualTo("ERROR");
      assertThat(harness.allCalls(Op.COMMIT)).hasSize(5);
      assertLines(harness, List.of());
    }
  }

  static Stream<Arguments> pathsAndGuards() {
    return pathsAnd(Stream.of(Path.values()), new Guard[] {Guard.OVERLAP, Guard.MONOTONIC});
  }

  /** The runner and the store do not read the same checkpoint: no further try can succeed. */
  @ParameterizedTest
  @MethodSource("pathsAndGuards")
  void aRejectionThatRepeatsAtOneCheckpoint(Path path, Guard guard) throws Exception {
    try (var harness = new PathHarness(path).leased().firesOnce()) {
      harness.onCommit(
          (commit, store) -> {
            throw new ProjectionCommitFencedException(guard, "scripted");
          });
      harness.startWith(2);
      Throwable thrown = path == Path.POLLING ? harness.awaitEnd().thrown() : awaitHalted(harness);

      assertThat(harness.checkpoint()).isZero();
      if (path == Path.POLLING) {
        // The polling runner throws the first one.
        assertThat(thrown).isInstanceOf(ProjectionCommitFencedException.class);
        assertThat(harness.calls(Op.COMMIT)).hasSize(1);
        assertThat(failed(harness)).isZero();
        return;
      }
      if (path == Path.CATCH_UP) {
        assertThat(thrown)
            .isInstanceOf(ProjectionCheckpointDivergedException.class)
            .hasMessage(harness.lastError());
      } else {
        // The call of run() of a live runner returns as after a stop.
        assertThat(thrown).isNull();
      }
      assertThat(harness.allCalls(Op.COMMIT))
          .extracting(Call::state)
          .startsWith(
              switch (path) {
                case CATCH_UP -> new String[] {"CATCHING_UP", "CATCHING_UP"};
                case LIVE -> new String[] {"LIVE", "LIVE"};
                default -> new String[] {"", ""};
              });
      if (path == Path.SCHEDULED) {
        assertThat(harness.calls(Op.TRY_ACQUIRE)).as("one fire for both").hasSize(1);
      }
      assertThat(harness.lastError()).contains("rejected two commits in a row", guard.name());
      assertThat(failed(harness)).isZero();
      Line halted = Line.error("halting on a configuration error");
      assertFirstLines(
          harness,
          path == Path.LIVE
              ? List.of(halted, Line.error("; retrying in", harness.lastError()))
              : List.of(halted));
    }
  }

  /** A lease that is lost after the first rejection and comes back does not make it forgotten. */
  @Test
  void aRejectionThatRepeatsInTheNextCatchUp_isThrown() throws Exception {
    try (var harness = new PathHarness(Path.CATCH_UP).leased()) {
      harness.onCommit(
          (commit, store) -> {
            if (commit.number() == 1) {
              harness.leadership.revoke();
            }
            throw new ProjectionCommitFencedException(Guard.OVERLAP, "scripted");
          });
      harness.startWith(2);
      awaitStandingBy(harness);
      harness.leadership.grant();

      assertThat(harness.awaitEnd().thrown())
          .isInstanceOf(ProjectionCheckpointDivergedException.class)
          .hasMessage(harness.lastError());
      assertThat(harness.state()).isEqualTo("ERROR");
      assertThat(harness.allCalls(Op.COMMIT))
          .extracting(Call::state)
          .containsExactly("CATCHING_UP", "CATCHING_UP");
      assertLines(harness, List.of(Line.error("halting on a configuration error")));
    }
  }

  /** Whether the checkpoint has moved is unknown then, and the next rejection decides. */
  @ParameterizedTest
  @EnumSource(
      value = Path.class,
      names = {"CATCH_UP", "LIVE", "SCHEDULED"})
  void aSecondRejectionWhoseCheckpointCannotBeRead_isTolerated(Path path) throws Exception {
    try (var harness = new PathHarness(path)) {
      harness.onCommit(
          (commit, store) -> {
            if (commit.number() == 2) {
              harness.offsetFaults.failOnce("getLastOffset");
            }
            if (commit.number() <= 2) {
              throw new ProjectionCommitFencedException(Guard.OVERLAP, "scripted");
            }
            store.run();
          });
      harness.startWith(2);
      harness.awaitCheckpoint(2);

      assertThat(harness.state()).isNotEqualTo("ERROR");
      assertThat(harness.applied()).isEqualTo(Map.of(1L, 1, 2L, 1));
      assertLines(harness, List.of());
    }
  }

  private static long failed(PathHarness harness) {
    return harness.metrics.count("projection.failed", harness.name.value());
  }
}
