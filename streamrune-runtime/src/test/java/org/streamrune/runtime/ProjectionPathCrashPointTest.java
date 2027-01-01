package org.streamrune.runtime;

import static org.assertj.core.api.Assertions.assertThat;
import static org.streamrune.runtime.ProjectionPathReadTest.oneByOne;

import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.streamrune.core.projection.ProjectionErrorStrategy;
import org.streamrune.core.subscription.StartPosition;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.runtime.PathHarness.Call;
import org.streamrune.runtime.PathHarness.Delivery;
import org.streamrune.runtime.PathHarness.Op;

/**
 * A runner that dies at a point of its work, on every path, and the next start over the same
 * stores: whatever the first one left behind, the second one comes to the same read model.
 *
 * <p>The thread dies of an {@link Error}, which no path retries. What was only in memory is gone
 * with the runner; the next start builds a new one.
 */
class ProjectionPathCrashPointTest {

  /** Ends the thread it is thrown on. */
  private static final class Crash extends Error {
    private static final long serialVersionUID = 1L;

    Crash() {
      super("the process dies here");
    }
  }

  /** A fault of a store that is no failure of the store but the end of the caller. */
  private static RuntimeException die() {
    throw new Crash();
  }

  // ---- the start --------------------------------------------------------------------------------

  /** Nothing is recorded, so the head is the one of the next start. */
  @ParameterizedTest
  @EnumSource(
      value = Path.class,
      names = {"CATCH_UP", "SCHEDULED", "POLLING"})
  void beforeTheStartIsRecorded(Path path) throws Exception {
    try (var harness = new PathHarness(path).startAt(StartPosition.HEAD)) {
      harness.offsetFaults.throwing(ProjectionPathCrashPointTest::die).failOnce("beginAt");
      harness.startWith(2);
      harness.awaitEnd();
      assertThat(harness.recordedStart()).isEmpty();

      harness.append(1);
      harness.start();
      harness.awaitThat("the start", () -> harness.recordedStart().isPresent());
      assertThat(harness.recordedStart()).contains(new GlobalOffset(3));
      harness.awaitThat("caught up", () -> readFrom(harness, 3));
      assertThat(harness.deliveries()).isEmpty();
    }
  }

  /** The recorded start stands: what was appended in between is delivered. */
  @ParameterizedTest
  @EnumSource(
      value = Path.class,
      names = {"CATCH_UP", "SCHEDULED", "POLLING"})
  void afterTheStartIsRecorded(Path path) throws Exception {
    try (var harness = new PathHarness(path).startAt(StartPosition.HEAD)) {
      harness.offsetFaults.throwing(ProjectionPathCrashPointTest::die).crashAfter("beginAt");
      harness.startWith(2);
      harness.awaitEnd();
      assertThat(harness.recordedStart()).contains(new GlobalOffset(2));

      harness.append(1);
      harness.start();
      harness.awaitCheckpoint(3);
      assertThat(harness.recordedStart()).contains(new GlobalOffset(2));
      assertThat(harness.applied()).isEqualTo(Map.of(3L, 1));
    }
  }

  // ---- the lease, the read and the commit -------------------------------------------------------

  /** Where the runner dies; the batch is the second of three. */
  enum Point {
    BEFORE_THE_STAMP(false, false),
    BEFORE_THE_FIRST_READ(false, false),
    BEFORE_THE_COMMIT(false, false),
    IN_THE_PROJECTION(false, false),
    AFTER_THE_PROJECTION_HAS_WRITTEN(false, true),
    AFTER_THE_COMMIT(true, false);

    /** The checkpoint has moved past the batch. */
    final boolean moved;

    /** What the projection wrote outlives the crash unless a transaction takes it back. */
    final boolean written;

    Point(boolean moved, boolean written) {
      this.moved = moved;
      this.written = written;
    }

    boolean beforeTheBatches() {
      return ordinal() < BEFORE_THE_COMMIT.ordinal();
    }
  }

  static Stream<Arguments> pathsAndPoints() {
    return Stream.of(Path.values())
        .flatMap(path -> Stream.of(Point.values()).map(point -> Arguments.of(path, point)))
        // The catch-up has taken the lease before a runner is live; the polling runner has none.
        .filter(
            arguments ->
                arguments.get()[1] != Point.BEFORE_THE_STAMP
                    || arguments.get()[0] == Path.CATCH_UP
                    || arguments.get()[0] == Path.SCHEDULED)
        .flatMap(
            arguments ->
                Stream.of(true, false)
                    .map(
                        transactional ->
                            Arguments.of(arguments.get()[0], arguments.get()[1], transactional)))
        // Without a transaction there is no fence, and so no lease.
        .filter(
            arguments ->
                arguments.get()[1] != Point.BEFORE_THE_STAMP || (boolean) arguments.get()[2]);
  }

  @ParameterizedTest
  @MethodSource("pathsAndPoints")
  void aRunnerThatDies_andTheNextStart(Path path, Point point, boolean transactional)
      throws Exception {
    try (var harness = oneByOne(path)) {
      boolean leased = transactional && path != Path.POLLING;
      if (leased) {
        harness.leased();
      } else if (!transactional) {
        harness.atLeastOnce();
      }
      var crashed = new AtomicBoolean();
      dieAt(harness, point, crashed);
      harness.startWith(3);
      harness.awaitThat("the crash", crashed::get);
      harness.awaitEnd();
      if (leased) {
        awaitTheResign(harness);
      }

      int before = point.beforeTheBatches() ? 0 : point.moved ? 2 : 1;
      assertThat(harness.checkpoint()).isEqualTo(before);

      harness.start();
      harness.awaitCheckpoint(3);
      int second = point.written && !transactional ? 2 : 1;
      assertThat(harness.applied()).isEqualTo(Map.of(1L, 1, 2L, second, 3L, 1));
      List<Long> handed = harness.deliveries().stream().map(d -> d.offsets().getFirst()).toList();
      boolean twice =
          point == Point.IN_THE_PROJECTION || point == Point.AFTER_THE_PROJECTION_HAS_WRITTEN;
      assertThat(handed).isEqualTo(twice ? List.of(1L, 2L, 2L, 3L) : List.of(1L, 2L, 3L));
      if (leased) {
        // The next holder of the lease commits under a higher epoch, and has stamped it.
        assertThat(harness.allCalls(Op.COMMIT).getLast().epoch()).isEqualTo(2);
        assertThat(harness.allCalls(Op.STAMP).getLast().epoch()).isEqualTo(2);
      }
    }
  }

  private static void dieAt(PathHarness harness, Point point, AtomicBoolean crashed) {
    Runnable once =
        () -> {
          if (crashed.compareAndSet(false, true)) {
            throw new Crash();
          }
        };
    switch (point) {
      case BEFORE_THE_STAMP -> harness.onStamp(epoch -> once.run());
      case BEFORE_THE_FIRST_READ ->
          harness.onRead(
              (after, atMost) -> {
                // Of a live runner, the first read that would find the events.
                if (harness.path != Path.LIVE || harness.events.lastGlobalOffset().value() > 0) {
                  once.run();
                }
              });
      case BEFORE_THE_COMMIT ->
          harness.onCommit(
              (commit, store) -> {
                if (commit.newOffset() == 2) {
                  once.run();
                }
                store.run();
              });
      case IN_THE_PROJECTION -> harness.onBatch(delivery -> onTheSecond(delivery, once));
      case AFTER_THE_PROJECTION_HAS_WRITTEN ->
          harness.onWritten(delivery -> onTheSecond(delivery, once));
      case AFTER_THE_COMMIT ->
          harness.onCommit(
              (commit, store) -> {
                store.run();
                if (commit.newOffset() == 2) {
                  once.run();
                }
              });
    }
  }

  private static void onTheSecond(Delivery delivery, Runnable step) {
    if (delivery.offsets().getFirst() == 2) {
      step.run();
    }
  }

  // ---- giving a batch up ------------------------------------------------------------------------

  /** Where the runner dies while it gives the second batch of three up. */
  enum GiveUp {
    SKIP_BEFORE_THE_ADVANCE(ProjectionErrorStrategy.SKIP),
    SKIP_AFTER_THE_ADVANCE(ProjectionErrorStrategy.SKIP),
    DLQ_BEFORE_THE_WRITE(ProjectionErrorStrategy.DLQ),
    DLQ_AFTER_THE_WRITE(ProjectionErrorStrategy.DLQ),
    DLQ_BEFORE_THE_ADVANCE(ProjectionErrorStrategy.DLQ),
    DLQ_AFTER_THE_ADVANCE(ProjectionErrorStrategy.DLQ);

    final ProjectionErrorStrategy strategy;

    GiveUp(ProjectionErrorStrategy strategy) {
      this.strategy = strategy;
    }

    boolean moved() {
      return this == SKIP_AFTER_THE_ADVANCE || this == DLQ_AFTER_THE_ADVANCE;
    }

    boolean entryWritten() {
      return strategy == ProjectionErrorStrategy.DLQ && this != DLQ_BEFORE_THE_WRITE;
    }
  }

  static Stream<Arguments> pathsAndGiveUps() {
    return Stream.of(Path.CATCH_UP, Path.LIVE, Path.SCHEDULED)
        .flatMap(
            path ->
                Stream.of(GiveUp.values())
                    .flatMap(
                        giveUp ->
                            Stream.of(true, false)
                                .map(heals -> Arguments.of(path, giveUp, heals))));
  }

  /** The next start reads the batch again unless the checkpoint has passed it. */
  @ParameterizedTest
  @MethodSource("pathsAndGiveUps")
  void aRunnerThatDiesWhileItGivesABatchUp(Path path, GiveUp giveUp, boolean heals)
      throws Exception {
    try (var harness = oneByOne(path).strategy(giveUp.strategy).leased()) {
      var crashed = new AtomicBoolean();
      harness.onBatch(
          delivery ->
              onTheSecond(
                  delivery,
                  () -> {
                    if (!heals || !crashed.get()) {
                      throw new IllegalStateException("the batch fails");
                    }
                  }));
      switch (giveUp) {
        case DLQ_BEFORE_THE_WRITE ->
            harness.deadLetterFaults.throwing(() -> dieOnce(crashed)).failOnce("save");
        case DLQ_AFTER_THE_WRITE ->
            harness.deadLetterFaults.throwing(() -> dieOnce(crashed)).crashAfter("save");
        default ->
            harness.onCommit(
                (commit, store) -> {
                  boolean dies = commit.isAdvance() && !crashed.get();
                  if (dies && !giveUp.moved()) {
                    dieOnce(crashed);
                  }
                  store.run();
                  if (dies) {
                    dieOnce(crashed);
                  }
                });
      }
      harness.startWith(3);
      harness.awaitThat("the crash", crashed::get);
      harness.awaitEnd();
      awaitTheResign(harness);

      assertThat(harness.checkpoint()).isEqualTo(giveUp.moved() ? 2 : 1);
      assertThat(harness.deadLetterEntries()).hasSize(giveUp.entryWritten() ? 1 : 0);

      harness.start();
      harness.awaitCheckpoint(3);
      boolean applied = heals && !giveUp.moved();
      var expected = new TreeMap<>(Map.of(1L, 1, 3L, 1));
      if (applied) {
        expected.put(2L, 1);
      }
      assertThat(harness.applied()).isEqualTo(expected);
      // One entry for the batch however often it is written, which stays if the batch succeeds.
      boolean entry =
          giveUp.entryWritten() || giveUp.strategy == ProjectionErrorStrategy.DLQ && !applied;
      assertThat(harness.deadLetterEntries()).hasSize(entry ? 1 : 0);
      assertThat(harness.allCalls(Op.COMMIT)).extracting(Call::epoch).endsWith(2L);
    }
  }

  private static RuntimeException dieOnce(AtomicBoolean crashed) {
    crashed.set(true);
    throw new Crash();
  }

  /** A process that dies in its sleep has nothing to lose; the next one asks for the lease anew. */
  @Test
  void aLeaseOfARunnerThatIsGone_isTakenWithAHigherEpoch() throws Exception {
    try (var harness = oneByOne(Path.CATCH_UP).leased()) {
      harness.startWith(1);
      harness.awaitThat("live", () -> harness.state().equals("LIVE"));
      harness.stop();
      harness.append(1);
      harness.start();
      harness.awaitCheckpoint(2);

      assertThat(harness.allCalls(Op.STAMP)).extracting(Call::epoch).containsExactly(1L, 2L);
      assertThat(harness.allCalls(Op.COMMIT)).extracting(Call::epoch).containsExactly(1L, 2L);
    }
  }

  /** A scheduled runner reads ERROR a moment before it gives the lease back. */
  private static void awaitTheResign(PathHarness harness) {
    harness.awaitThat("resigned", () -> harness.allCalls(Op.RESIGN).size() == 1);
  }

  private static boolean readFrom(PathHarness harness, long offset) {
    return harness.allCalls(Op.READ_PAGE).stream().anyMatch(call -> call.offset() == offset);
  }
}
