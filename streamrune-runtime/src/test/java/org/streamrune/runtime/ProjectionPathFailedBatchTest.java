package org.streamrune.runtime;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.streamrune.runtime.ProjectionPathStartAndLeaseTest.sleepsUntilTheNextDay;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.spi.ILoggingEvent;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.streamrune.core.EventStoreException;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.projection.AtomicBatchProcessor;
import org.streamrune.core.projection.ProjectionCommitFencedException;
import org.streamrune.core.projection.ProjectionCommitFencedException.Guard;
import org.streamrune.core.projection.ProjectionDeliveryMode;
import org.streamrune.core.projection.ProjectionErrorClassifier;
import org.streamrune.core.projection.ProjectionErrorStrategy;
import org.streamrune.core.subscription.SubscriptionConfig;
import org.streamrune.core.subscription.SubscriptionHealth;
import org.streamrune.core.subscription.SubscriptionLeadership;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.EventType;
import org.streamrune.core.types.ProjectionName;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.SubscriptionName;
import org.streamrune.core.types.Version;
import org.streamrune.runtime.PathHarness.Call;
import org.streamrune.runtime.PathHarness.Op;
import org.streamrune.runtime.jdbc.CheckpointRowHeldException;
import org.streamrune.test.EventStoreFixture;
import org.streamrune.test.InMemoryEventStore;
import org.streamrune.test.InMemoryOffsetStore;

/**
 * What a projection runner does with a batch that failed and is tried again, on every path: how
 * long it waits, what it logs, where it reads on, and how it ends when the batch goes on failing.
 *
 * <p>Where the paths differ, the expected value is a {@code switch} over them.
 */
class ProjectionPathFailedBatchTest {

  /** A wait that no test sits out: the runner stays in it until it is stopped. */
  static final Duration NEVER = Duration.ofHours(1);

  /** One line of the log: its level, the message of the exception it carries, a part of it. */
  record Line(Level level, String thrown, String part) {
    static Line warn(String part) {
      return new Line(Level.WARN, null, part);
    }

    static Line warn(String part, String thrown) {
      return new Line(Level.WARN, thrown, part);
    }

    static Line error(String part) {
      return new Line(Level.ERROR, null, part);
    }

    static Line error(String part, String thrown) {
      return new Line(Level.ERROR, thrown, part);
    }
  }

  /** The WARN and ERROR lines about the projection are these, in this order, and no others. */
  static void assertLines(PathHarness harness, List<Line> expected) {
    assertLines(alarms(harness.log()), expected);
  }

  /**
   * The first WARN and ERROR lines about the projection are these. A live runner that halted is
   * still handed the batch until it looks at its subscription again, and logs each of those tries.
   */
  static void assertFirstLines(PathHarness harness, List<Line> expected) {
    List<ILoggingEvent> lines = alarms(harness.log());
    assertLines(lines.subList(0, Math.min(expected.size(), lines.size())), expected);
  }

  private static void assertLines(List<ILoggingEvent> actual, List<Line> expected) {
    assertThat(actual)
        .as(
            () ->
                actual.stream()
                    .map(line -> line + " <" + thrown(line) + ">")
                    .collect(Collectors.joining("\n", "the lines\n", "\n")))
        .hasSameSizeAs(expected);
    for (int i = 0; i < expected.size(); i++) {
      ILoggingEvent line = actual.get(i);
      assertThat(line.getFormattedMessage()).as("line %d", i + 1).contains(expected.get(i).part());
      assertThat(line.getLevel()).as("level of line %d", i + 1).isEqualTo(expected.get(i).level());
      assertThat(thrown(line))
          .as("exception of line %d", i + 1)
          .isEqualTo(expected.get(i).thrown());
    }
  }

  private static String thrown(ILoggingEvent line) {
    return line.getThrowableProxy() == null ? null : line.getThrowableProxy().getMessage();
  }

  private static List<ILoggingEvent> alarms(List<ILoggingEvent> log) {
    return log.stream().filter(line -> line.getLevel().isGreaterOrEqual(Level.WARN)).toList();
  }

  /** Waits for the last line of a try that is followed by a wait of {@link #NEVER}. */
  static void awaitAlarms(PathHarness harness, int lines) {
    harness.awaitThat(lines + " lines", () -> alarms(harness.log()).size() >= lines);
  }

  /** A failure that a further try may not meet. */
  static RuntimeException transientFailure() {
    return new EventStoreException("deadlock", new SQLException("deadlock detected", "40P01"));
  }

  private static RuntimeException outage() {
    return new EventStoreException("outage", new SQLException("the connection is closed", "08006"));
  }

  static CheckpointRowHeldException rowHeld() {
    return new CheckpointRowHeldException("held", new SQLException("lock timeout", "55P03"));
  }

  static Stream<Path> pathsWithAStrategy() {
    return Stream.of(Path.CATCH_UP, Path.LIVE, Path.SCHEDULED);
  }

  static <T> Stream<Arguments> pathsAnd(Stream<Path> paths, T[] values) {
    return paths.flatMap(path -> Stream.of(values).map(value -> Arguments.of(path, value)));
  }

  static Stream<Arguments> pathsAndStrategies() {
    return pathsAnd(pathsWithAStrategy(), ProjectionErrorStrategy.values());
  }

  // ---- the waits --------------------------------------------------------------------------------

  /** Why a batch is read again after a wait. */
  private enum Retried {
    HALT(ProjectionErrorStrategy.HALT),
    SKIP(ProjectionErrorStrategy.SKIP),
    DLQ(ProjectionErrorStrategy.DLQ),
    DEAD_LETTER_NOT_WRITTEN(ProjectionErrorStrategy.DLQ),
    CHECKPOINT_NOT_MOVED_PAST_IT(ProjectionErrorStrategy.SKIP);

    final ProjectionErrorStrategy strategy;

    Retried(ProjectionErrorStrategy strategy) {
      this.strategy = strategy;
    }
  }

  static Stream<Arguments> pathsAndRetried() {
    return pathsAnd(pathsWithAStrategy(), Retried.values());
  }

  @ParameterizedTest
  @MethodSource("pathsAndRetried")
  void theWaitsAfterFailuresInARow(Path path, Retried retried) throws Exception {
    int failures = path == Path.CATCH_UP ? 6 : 4;
    try (var harness = new PathHarness(path).strategy(retried.strategy).bound(10)) {
      harness
          .backoff(Duration.ofMillis(1))
          .pollingInterval(Duration.ofMillis(20))
          .scheduled(
              builder -> builder.drainRetryBackoff(Duration.ofMillis(10), Duration.ofMillis(40)));
      switch (retried) {
        case HALT, SKIP, DLQ ->
            harness.onBatch(
                delivery -> {
                  if (delivery.number() <= failures) {
                    throw transientFailure();
                  }
                });
        case DEAD_LETTER_NOT_WRITTEN -> {
          failEveryBatch(harness);
          for (int call = 1; call <= failures; call++) {
            harness.deadLetterFaults.failAt("save", call);
          }
        }
        case CHECKPOINT_NOT_MOVED_PAST_IT -> {
          failEveryBatch(harness);
          var advances = new AtomicInteger();
          harness.onCommit(
              (commit, store) -> {
                if (commit.isAdvance() && advances.incrementAndGet() <= failures) {
                  throw new IllegalStateException("the store is away");
                }
                store.run();
              });
        }
      }
      harness.startWith(1);
      harness.awaitCheckpoint(1);

      List<Long> waits = loggedWaits(harness);
      switch (path) {
        // The unit times 2, 4, 8, and so on up to 60, without jitter.
        case CATCH_UP -> assertThat(waits).containsExactly(2L, 4L, 8L, 16L, 32L, 60L);
        // From the polling interval up, doubled, half of it or more.
        case LIVE -> assertJittered(waits, 20, 40, 80, 160);
        // From the first backoff to the longest one, doubled, half of it or more.
        default -> assertJittered(waits, 10, 20, 40, 40);
      }
      assertWaited(harness, waits);
    }
  }

  private static void failEveryBatch(PathHarness harness) {
    harness.onBatch(
        delivery -> {
          throw new IllegalStateException("a bug");
        });
  }

  /** The row waits and failed saves have a schedule of their own, the one of failed reads. */
  @ParameterizedTest
  @EnumSource(Path.class)
  void theWaitsForAHeldCheckpointRow(Path path) throws Exception {
    int tries = path == Path.POLLING ? 2 : 4;
    try (var harness = withReadBackoff(path).bound(2)) {
      harness.onCommit(
          (commit, store) -> {
            if (commit.number() <= tries) {
              throw rowHeld();
            }
            store.run();
          });
      harness.startWith(1);
      harness.awaitCheckpoint(1);

      List<Long> waits = loggedWaits(harness);
      switch (path) {
        case CATCH_UP, SCHEDULED -> {
          assertJittered(waits, 10, 20, 40, 40);
          assertWaited(harness, waits);
        }
        case LIVE -> {
          assertThat(waits).isEmpty(); // no line of a live runner says how long it waits
          assertWaited(harness, List.of(10L, 20L, 40L, 80L));
        }
        case POLLING -> {
          assertJittered(waits, 100, 200);
          assertWaited(harness, waits);
        }
      }
      assertThat(harness.metrics.count("projection.failed", harness.name.value()))
          .as("each wait counts as a failed batch")
          .isEqualTo(tries);
      assertThat(harness.messages(Level.ERROR)).isEmpty();
      assertThat(harness.deliveries()).hasSize(1);
    }
  }

  @ParameterizedTest
  @EnumSource(
      value = Path.class,
      names = {"CATCH_UP", "LIVE", "POLLING"})
  void theWaitsAfterACheckpointThatWasNotSaved(Path path) throws Exception {
    int tries = path == Path.POLLING ? 2 : 4;
    try (var harness = withReadBackoff(path).bound(2).atLeastOnce()) {
      for (int call = 1; call <= tries; call++) {
        harness.offsetFaults.failAt("saveOffset", call);
      }
      harness.startWith(1);
      harness.awaitCheckpoint(1);

      List<Long> waits = loggedWaits(harness);
      switch (path) {
        case CATCH_UP -> assertJittered(waits, 10, 20, 40, 40);
        case LIVE -> assertJittered(waits, 20, 40, 80, 160);
        default -> assertJittered(waits, 100, 200);
      }
      assertWaited(harness, waits);
      assertThat(harness.applied()).isEqualTo(Map.of(1L, tries + 1));
    }
  }

  /** The scheduled runner does not wait and read again: it leaves the batch to the next fire. */
  @Test
  void aCheckpointThatWasNotSaved_endsTheFireOfTheScheduledRunner() throws Exception {
    try (var harness = new PathHarness(Path.SCHEDULED).atLeastOnce().firesOnce()) {
      harness.offsetFaults.failOnce("saveOffset");
      harness.startWith(1);
      harness.awaitThat("asleep", () -> sleepsUntilTheNextDay(harness));

      assertThat(harness.deliveries()).hasSize(1);
      assertThat(harness.checkpoint()).isZero();
      assertThat(harness.applied()).isEqualTo(Map.of(1L, 1));
      assertThat(harness.lastError()).isNull();
      assertThat(errorCount(harness)).isEqualTo(1);
      assertLines(harness, List.of(Line.warn("applied the batch up to 1 but the checkpoint save")));
    }
  }

  private static PathHarness withReadBackoff(Path path) {
    Duration first = Duration.ofMillis(10);
    Duration longest = Duration.ofMillis(40);
    return new PathHarness(path)
        .pollingInterval(Duration.ofMillis(20))
        .continuous(builder -> builder.readRetryBackoff(first, longest))
        .scheduled(builder -> builder.drainRetryBackoff(first, longest));
  }

  /** Each wait lies between half of its longest value and that value. */
  private static void assertJittered(List<Long> waits, long... longest) {
    assertThat(waits).hasSize(longest.length);
    for (int i = 0; i < longest.length; i++) {
      assertThat(waits.get(i)).as("wait %d", i + 1).isBetween(longest[i] / 2, longest[i]);
    }
  }

  /** Between two tries of a batch the runner let at least the wait pass that lies between them. */
  private static void assertWaited(PathHarness harness, List<Long> waits) {
    List<Call> tries = harness.calls(Op.COMMIT);
    assertThat(tries).hasSize(waits.size() + 1);
    for (int i = 0; i < waits.size(); i++) {
      assertThat(Duration.ofNanos(tries.get(i + 1).nanos() - tries.get(i).nanos()))
          .as("time after try %d", i + 1)
          .isGreaterThanOrEqualTo(Duration.ofMillis(waits.get(i)));
    }
  }

  private static final Pattern MILLIS = Pattern.compile("(\\d+) ?ms\\b");

  /** The waits that the WARN and ERROR lines announce. */
  private static List<Long> loggedWaits(PathHarness harness) {
    var waits = new ArrayList<Long>();
    for (ILoggingEvent line : alarms(harness.log())) {
      var millis = MILLIS.matcher(line.getFormattedMessage());
      if (millis.find()) {
        waits.add(Long.valueOf(millis.group(1)));
      }
    }
    return waits;
  }

  /**
   * Waits until the projection has ended in {@code ERROR}: the scheduled runner says so before it
   * has logged the error and marked the health entry.
   *
   * @return what {@code run} threw, or {@code null}
   */
  static Throwable awaitHalted(PathHarness harness) {
    Throwable thrown = harness.awaitEnd().thrown();
    assertThat(harness.state()).isEqualTo("ERROR");
    harness.awaitThat(
        "the health entry is down",
        () -> harness.health().overallStatus() == SubscriptionHealth.Status.DOWN);
    return thrown;
  }

  static int errorCount(PathHarness harness) {
    return harness.health().health().stream().mapToInt(SubscriptionHealth::errorCount).sum();
  }

  // ---- one failed try ---------------------------------------------------------------------------

  /** The lines of a try that failed and is followed by another one. */
  @ParameterizedTest
  @MethodSource("pathsAndStrategies")
  void theLinesOfOneFailedTry(Path path, ProjectionErrorStrategy strategy) throws Exception {
    try (var harness = new PathHarness(path).strategy(strategy)) {
      failTheFirstTries(harness, 1);
      harness.startWith(1);
      harness.awaitCheckpoint(1);

      boolean halt = strategy == ProjectionErrorStrategy.HALT;
      assertLines(
          harness,
          switch (path) {
            case CATCH_UP ->
                List.of(
                    Line.warn(
                        halt
                            ? "(attempt 1/3, backoff 2ms). Events will be re-processed."
                            : "TRANSIENT error (attempt 1/3, backoff 2ms) — not advancing,"
                                + " retrying from checkpoint",
                        "deadlock"));
            // The live subscription logs the same failure again, as an error.
            case LIVE ->
                List.of(
                    Line.warn(
                        halt
                            ? "(attempt 1/3). Events will be re-processed."
                            : "TRANSIENT error (attempt 1/3) — not advancing, retrying from"
                                + " checkpoint",
                        "deadlock"),
                    Line.error("failed (1 consecutive failure(s)); retrying in", "deadlock"));
            // So does the drain of the scheduled runner.
            default ->
                List.of(
                    Line.warn(
                        halt
                            ? "(attempt 1/3). Events will be re-processed."
                            : "TRANSIENT error (attempt 1/3) — not advancing, retrying from"
                                + " checkpoint",
                        "deadlock"),
                    Line.error("drain failed (1 consecutive failure(s)); retrying", "deadlock"));
          });
    }
  }

  /**
   * The batches before the failed one are committed: the page is read again from the failed one.
   */
  @ParameterizedTest
  @MethodSource("pathsAndStrategies")
  void afterAFailedTry_thePageIsReadAgainFromTheCheckpoint(
      Path path, ProjectionErrorStrategy strategy) throws Exception {
    try (var harness = new PathHarness(path).strategy(strategy).sizes(10, 2)) {
      harness.onBatch(
          delivery -> {
            if (delivery.number() == 2) {
              throw transientFailure();
            }
          });
      harness.startWith(4);
      harness.awaitThat(
          "the end is read",
          () -> harness.calls(Op.READ_PAGE).stream().anyMatch(call -> call.offset() == 4));

      assertThat(harness.calls(Op.READ_PAGE))
          .extracting(Call::offset)
          .startsWith(
              path == Path.LIVE
                  ? new Long[] {0L, 2L, 2L, 4L} // a page is one batch
                  : new Long[] {0L, 2L, 4L});
      assertThat(harness.applied()).isEqualTo(Map.of(1L, 1, 2L, 1, 3L, 1, 4L, 1));
    }
  }

  /** The polling runner has no strategy: its caller gets the failure, of whatever kind. */
  @Test
  void aFailedBatchOfThePollingRunner_isThrown() throws Exception {
    try (var harness = new PathHarness(Path.POLLING).sizes(10, 2)) {
      RuntimeException failure = transientFailure();
      harness.onBatch(
          delivery -> {
            if (delivery.number() == 2) {
              throw failure;
            }
          });
      harness.startWith(4);

      assertThat(harness.awaitEnd().thrown()).isSameAs(failure);
      assertThat(harness.deliveries()).hasSize(2);
      assertThat(harness.checkpoint()).isEqualTo(2);
      assertThat(harness.metrics.count("projection.failed", harness.name.value())).isEqualTo(1);
      assertLines(harness, List.of());
    }
  }

  /** {@code HALT} treats every failure alike; the other strategies ask once for each of them. */
  @ParameterizedTest
  @MethodSource("pathsAndStrategies")
  void theClassifierIsAskedOnceForAFailure_andNeverByHalt(
      Path path, ProjectionErrorStrategy strategy) throws Exception {
    var asked = new AtomicInteger();
    ProjectionErrorClassifier counting =
        failure -> {
          asked.incrementAndGet();
          return ProjectionErrorClassifier.DEFAULT.classify(failure);
        };
    try (var harness =
        new PathHarness(path)
            .strategy(strategy)
            .continuous(builder -> builder.classifier(counting))
            .scheduled(builder -> builder.classifier(counting))) {
      failTheFirstTries(harness, 2);
      harness.startWith(1);
      harness.awaitCheckpoint(1);

      assertThat(asked).hasValue(strategy == ProjectionErrorStrategy.HALT ? 0 : 2);
    }
  }

  private static void failTheFirstTries(PathHarness harness, int tries) {
    harness.onBatch(
        delivery -> {
          if (delivery.number() <= tries) {
            throw transientFailure();
          }
        });
  }

  // ---- the end ----------------------------------------------------------------------------------

  private enum Failure {
    BUG,
    TRANSIENT,
    OUTAGE;

    RuntimeException create() {
      return switch (this) {
        case BUG -> new IllegalStateException("a bug");
        case TRANSIENT -> transientFailure();
        case OUTAGE -> outage();
      };
    }
  }

  static Stream<Arguments> pathsAndFailures() {
    return pathsAnd(pathsWithAStrategy(), Failure.values());
  }

  /** {@code HALT} counts every failure, an outage too. */
  @ParameterizedTest
  @MethodSource("pathsAndFailures")
  void aBatchThatFailsAsOftenAsTheBound_haltsTheProjection(Path path, Failure failure)
      throws Exception {
    try (var harness = new PathHarness(path).bound(3)) {
      harness.onBatch(
          delivery -> {
            throw failure.create();
          });
      harness.startWith(1);
      Throwable thrown = awaitHalted(harness);

      String message = failure.create().getMessage();
      assertThat(harness.lastError()).isEqualTo(message);
      assertThat(harness.deliveries()).hasSize(3);
      assertThat(harness.checkpoint()).isZero();
      switch (path) {
        case CATCH_UP -> {
          assertThat(thrown)
              .isExactlyInstanceOf(RuntimeException.class)
              .hasMessageEndingWith("halted after 3 consecutive failures");
          assertThat(thrown.getCause()).hasMessage(message);
        }
        // The call of run() of a live runner returns as after a stop.
        case LIVE -> assertThat(thrown).isNull();
        default -> assertThat(thrown).isNull(); // no caller waits for the scheduled runner
      }
      assertFirstLines(
          harness,
          switch (path) {
            case CATCH_UP ->
                List.of(
                    Line.warn("(attempt 1/3, backoff 2ms)", message),
                    Line.warn("(attempt 2/3, backoff 4ms)", message),
                    Line.warn("(attempt 3/3, backoff 8ms)", message),
                    Line.error("halted after 3 consecutive failures"));
            case LIVE ->
                List.of(
                    Line.warn("(attempt 1/3)", message),
                    Line.error("failed (1 consecutive failure(s)); retrying in", message),
                    Line.warn("(attempt 2/3)", message),
                    Line.error("failed (2 consecutive failure(s)); retrying in", message),
                    Line.warn("(attempt 3/3)", message),
                    Line.error("halted after 3 consecutive failures"),
                    Line.error("failed (3 consecutive failure(s)); retrying in", message));
            default ->
                List.of(
                    Line.warn("(attempt 1/3)", message),
                    Line.error("drain failed (1 consecutive failure(s)); retrying", message),
                    Line.warn("(attempt 2/3)", message),
                    Line.error("drain failed (2 consecutive failure(s)); retrying", message),
                    Line.warn("(attempt 3/3)", message),
                    Line.error("halted after 3 consecutive failures"));
          });
    }
  }

  /** What puts a live runner in {@code ERROR}. */
  private enum Halt {
    FAILURES,
    REJECTIONS
  }

  /**
   * The state says {@code ERROR} at once. The subscription is closed when the runner's own thread
   * looks at it next, once a second; until then it delivers the batch again, and nothing is
   * committed, although the batch would go through.
   */
  @ParameterizedTest
  @EnumSource(Halt.class)
  void aLiveRunnerThatHalted_commitsNothingUntilItsSubscriptionIsClosed(Halt halt)
      throws Exception {
    var looked = new CountDownLatch(1);
    try (var harness = new PathHarness(Path.LIVE).bound(2)) {
      harness
          .leased()
          .continuous(
              builder ->
                  builder.leadership(
                      new ForwardingLeadership(harness.leadership) {
                        @Override
                        public Optional<Lease> current(SubscriptionName consumerName) {
                          if (Thread.currentThread() == harness.runThread()
                              && "LIVE".equals(harness.state())) {
                            awaitUninterrupted(looked);
                          }
                          return super.current(consumerName);
                        }
                      }));
      var stateOfTheTries = new CopyOnWriteArrayList<String>();
      harness.onCommit(
          (commit, store) -> {
            stateOfTheTries.add(harness.state());
            if (commit.number() <= 2) {
              throw halt == Halt.FAILURES
                  ? new IllegalStateException("a bug")
                  : new ProjectionCommitFencedException(Guard.OVERLAP, "scripted");
            }
            store.run();
          });
      harness.startWith(1);
      harness.awaitThat(
          "two deliveries after the halt",
          () ->
              harness.calls(Op.READ_PAGE).stream()
                      .filter(call -> "ERROR".equals(call.state()))
                      .count()
                  >= 3);

      assertThat(stateOfTheTries).containsExactly("LIVE", "LIVE");
      assertThat(harness.checkpoint()).isZero();
      assertThat(harness.runThread().isAlive()).isTrue();
      looked.countDown();
      assertThat(harness.awaitEnd().thrown()).isNull();
      assertThat(harness.state()).isEqualTo("ERROR");
      assertThat(harness.checkpoint()).isZero();
    } finally {
      looked.countDown();
    }
  }

  private static class ForwardingLeadership implements SubscriptionLeadership {
    private final SubscriptionLeadership delegate;

    ForwardingLeadership(SubscriptionLeadership delegate) {
      this.delegate = delegate;
    }

    @Override
    public Optional<Lease> tryAcquire(SubscriptionName consumerName) {
      return delegate.tryAcquire(consumerName);
    }

    @Override
    public Optional<Lease> current(SubscriptionName consumerName) {
      return delegate.current(consumerName);
    }

    @Override
    public void resign(SubscriptionName consumerName) {
      delegate.resign(consumerName);
    }

    @Override
    public void close() {
      delegate.close();
    }
  }

  @ParameterizedTest
  @MethodSource("pathsWithAStrategy")
  void aBatchThatWentThrough_endsTheCountOfTheFailures(Path path) throws Exception {
    try (var harness = new PathHarness(path).bound(2).sizes(10, 1)) {
      harness.onBatch(
          delivery -> {
            if (delivery.number() == 1 || delivery.number() == 3) {
              throw new IllegalStateException("a bug");
            }
          });
      harness.startWith(2);
      harness.awaitCheckpoint(2);

      assertThat(harness.state()).isNotEqualTo("ERROR");
      assertThat(harness.deliveries()).hasSize(4);
    }
  }

  /** The failure of a batch in flight may be the stop itself: no runner halts on it. */
  @ParameterizedTest
  @MethodSource("pathsWithAStrategy")
  void aBatchThatFailsAtTheBoundWhileTheRunnerStops(Path path) throws Exception {
    try (var harness = new PathHarness(path).bound(1)) {
      var inFlight = new CountDownLatch(1);
      var release = new CountDownLatch(1);
      harness.onBatch(
          delivery -> {
            inFlight.countDown();
            awaitUninterrupted(release);
            throw new IllegalStateException("a bug");
          });
      harness.startWith(1);
      inFlight.await();
      Thread stopper = harness.stopWhileBusy();
      release.countDown();
      assertThat(stopper.join(PathHarness.LIMIT)).isTrue();

      Throwable thrown = harness.awaitEnd().thrown();
      assertThat(harness.state()).isEqualTo("STOPPED");
      assertThat(thrown).isNull();
    }
  }

  /**
   * Whoever leads next tries the batch again: the last try of a lease that is lost halts nothing.
   */
  @ParameterizedTest
  @EnumSource(
      value = Path.class,
      names = {"CATCH_UP", "LIVE", "SCHEDULED"})
  void aRunnerThatLosesItsLeaseInTheLastTry_standsBy(Path path) throws Exception {
    try (var harness = new PathHarness(path).bound(1).leased()) {
      harness.onBatch(
          delivery -> {
            if (delivery.number() == 1) {
              harness.leadership.revoke();
              throw new IllegalStateException("a bug");
            }
          });
      harness.startWith(1);
      ProjectionPathGiveUpTest.awaitStandingBy(harness);

      assertThat(harness.lastError()).isNull();
      assertLines(
          harness,
          List.of(
              Line.warn(
                  path == Path.CATCH_UP ? "(attempt 1/1, backoff 2ms)" : "(attempt 1/1)",
                  "a bug")));

      harness.leadership.grant();
      harness.awaitCheckpoint(1);
    }
  }

  /** A rejection takes a catch-up live, and the failures before it stay behind. */
  @Test
  void theFailuresOfACatchUp_doNotCountInTheLivePhaseAfterIt() throws Exception {
    try (var harness = new PathHarness(Path.CATCH_UP).bound(2)) {
      harness.onCommit(
          (commit, store) -> {
            switch (commit.number()) {
              case 1, 3 -> throw new IllegalStateException("a bug");
              case 2 -> throw new ProjectionCommitFencedException(Guard.OVERLAP, "scripted");
              default -> store.run();
            }
          });
      harness.startWith(1);
      harness.awaitThat(
          "the end of the event",
          () -> harness.checkpoint() == 1 || "ERROR".equals(harness.state()));

      assertThat(harness.allCalls(Op.COMMIT))
          .extracting(Call::state)
          .containsExactly("CATCHING_UP", "CATCHING_UP", "LIVE", "LIVE");
      assertThat(harness.state()).isEqualTo("LIVE");
    }
  }

  static void awaitUninterrupted(CountDownLatch latch) {
    try {
      latch.await();
    } catch (InterruptedException e) {
      throw new AssertionError("the batch in flight was interrupted", e);
    }
  }

  // ---- an Error, and an error handler that throws -----------------------------------------------

  /** An {@link Error} ends the projection at once: no strategy is asked, no failure counted. */
  @ParameterizedTest
  @EnumSource(Path.class)
  void anErrorOfTheProjection(Path path) throws Exception {
    try (var harness = new PathHarness(path).strategy(ProjectionErrorStrategy.SKIP)) {
      var error = new AssertionError("broken");
      harness.onBatch(
          delivery -> {
            throw error;
          });
      harness.startWith(1);
      Throwable thrown = path == Path.POLLING ? harness.awaitEnd().thrown() : awaitHalted(harness);

      assertThat(harness.deliveries()).hasSize(1);
      assertThat(harness.checkpoint()).isZero();
      assertThat(harness.metrics.count("projection.failed", harness.name.value())).isZero();
      switch (path) {
        case CATCH_UP, POLLING -> {
          assertThat(thrown).isSameAs(error);
          assertLines(harness, List.of()); // the caller has it
        }
        case LIVE -> {
          // The caller is told that the subscription stopped, not why; two lines name the error.
          assertThat(thrown)
              .isInstanceOf(IllegalStateException.class)
              .hasMessageContaining("stopped unexpectedly")
              .hasNoCause();
          assertThat(harness.lastError()).contains("stopped unexpectedly");
          assertLines(
              harness,
              List.of(
                  Line.error("Poll loop", "broken"),
                  Line.error("poll thread terminated", "broken")));
        }
        case SCHEDULED ->
            assertLines(
                harness, List.of(Line.error("terminated on an unrecoverable error", "broken")));
      }
      if (path == Path.CATCH_UP || path == Path.SCHEDULED) {
        assertThat(harness.lastError()).isEqualTo("broken");
      }
    }
  }

  /** The runner of many projections is the caller of {@code run} and logs what it throws. */
  @ParameterizedTest
  @EnumSource(
      value = Path.class,
      names = {"CATCH_UP", "LIVE"})
  void theLinesOfAnError_underTheRunnerOfManyProjections(Path path) {
    var name = ProjectionName.of("many_" + path.name().toLowerCase(Locale.ROOT));
    var events =
        new InMemoryEventStore(
            SimpleEventTypeRegistry.builder().registerEvent(PathHarness.TestEvent.class).build());
    if (path == Path.CATCH_UP) {
      appendOne(events);
    }
    try (var log = new CapturedLog("org.streamrune.runtime", Level.INFO);
        var runner =
            MultiProjectionRunner.builder()
                .eventStore(events)
                .offsetStore(new InMemoryOffsetStore())
                .atomicProcessor(AtomicBatchProcessor.nonAtomicAtLeastOnce())
                .subscriptionConfig(
                    new SubscriptionConfig(false, Duration.ofMillis(20), Duration.ZERO))
                .register(
                    name,
                    batch -> {
                      throw new AssertionError("broken");
                    },
                    ProjectionDeliveryMode.AT_LEAST_ONCE_IDEMPOTENT)
                .build()) {
      runner.start();
      if (path == Path.LIVE) {
        await()
            .atMost(PathHarness.LIMIT)
            .until(() -> runner.status().get(name).state() == ProjectionState.LIVE);
        appendOne(events);
      }
      String last = "Projection '" + name.value() + "' failed";
      await()
          .atMost(PathHarness.LIMIT)
          .until(() -> log.messages(Level.ERROR).stream().anyMatch(last::equals));

      List<ILoggingEvent> lines =
          alarms(log.events()).stream()
              .filter(line -> line.getFormattedMessage().contains(name.value()))
              .toList();
      if (path == Path.CATCH_UP) {
        assertLines(lines, List.of(Line.error(last, "broken")));
      } else {
        assertThat(lines)
            .extracting(ILoggingEvent::getLevel)
            .containsExactly(Level.ERROR, Level.ERROR, Level.ERROR);
        assertThat(thrown(lines.getLast())).contains("stopped unexpectedly");
      }
    }
  }

  private static void appendOne(InMemoryEventStore events) {
    StreamId stream = StreamId.of(AggregateType.of("many"), AggregateId.of("stream"));
    events.append(
        stream,
        List.of(
            EventStoreFixture.event(
                stream, new Version(1), new EventType("TestEvent"), new PathHarness.TestEvent(1))),
        new Version(0));
  }

  /** Only the continuous runner takes an error handler. */
  @ParameterizedTest
  @EnumSource(
      value = Path.class,
      names = {"CATCH_UP", "LIVE"})
  void anErrorHandlerThatThrows(Path path) throws Exception {
    var broken = new IllegalStateException("the handler is broken");
    try (var harness =
        new PathHarness(path)
            .bound(2)
            .continuous(
                builder ->
                    builder.errorHandler(
                        failure -> {
                          throw broken;
                        }))) {
      harness.onBatch(
          delivery -> {
            throw new IllegalArgumentException("a bug");
          });
      harness.startWith(1);

      // The strategy is applied all the same: the batch halts the projection at the bound.
      Throwable thrown = harness.awaitEnd().thrown();
      assertThat(harness.state()).isEqualTo("ERROR");
      assertThat(harness.lastError()).isEqualTo("a bug");
      assertThat(harness.deliveries()).hasSize(2);
      Line handlerFailed = Line.warn("error handler failed", "the handler is broken");
      if (path == Path.CATCH_UP) {
        assertThat(thrown).hasMessageEndingWith("halted after 2 consecutive failures");
        assertLines(
            harness,
            List.of(
                handlerFailed,
                Line.warn("(attempt 1/2, backoff 2ms)", "a bug"),
                handlerFailed,
                Line.warn("(attempt 2/2, backoff 4ms)", "a bug"),
                Line.error("halted after 2 consecutive failures")));
      } else {
        assertThat(thrown).isNull();
        assertThat(errorCount(harness)).isEqualTo(2);
        assertFirstLines(
            harness,
            List.of(
                handlerFailed,
                Line.warn("(attempt 1/2)", "a bug"),
                Line.error("failed (1 consecutive failure(s)); retrying in", "a bug"),
                handlerFailed,
                Line.warn("(attempt 2/2)", "a bug"),
                Line.error("halted after 2 consecutive failures"),
                Line.error("failed (2 consecutive failure(s)); retrying in", "a bug")));
      }
      assertThat(harness.checkpoint()).isZero();
    }
  }
}
