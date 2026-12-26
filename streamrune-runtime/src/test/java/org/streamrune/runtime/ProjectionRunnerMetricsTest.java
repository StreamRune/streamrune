package org.streamrune.runtime;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatNullPointerException;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.streamrune.core.projection.ProjectionDeliveryMode.AT_LEAST_ONCE_IDEMPOTENT;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import org.streamrune.core.StreamRuneMetrics;
import org.streamrune.core.projection.ProjectionDeadLetterEntry;
import org.streamrune.core.projection.ProjectionDeadLetterStore;
import org.streamrune.core.projection.ProjectionDeliveryMode;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.ProjectionName;

/**
 * The metrics recording both projection runners share: every record reaches the sink, a sink
 * failure is swallowed and logged at WARN by the metrics guard, and the dead-letter backlog sample
 * skips when nothing is wired, disables itself for good against a store that cannot count, and
 * survives a transient count failure.
 */
class ProjectionRunnerMetricsTest {

  private static final ProjectionName ORDERS = ProjectionName.of("orders");

  private final ListAppender<ILoggingEvent> log = new ListAppender<>();
  private Logger logger;
  private Level previousLevel;

  @BeforeEach
  void attach() {
    logger = (Logger) LoggerFactory.getLogger(ProjectionRunnerMetricsTest.class);
    previousLevel = logger.getLevel();
    logger.setLevel(Level.DEBUG);
    log.start();
    logger.addAppender(log);
  }

  @AfterEach
  void detach() {
    logger.detachAppender(log);
    logger.setLevel(previousLevel);
  }

  /** Records every call it receives, or throws from every record when {@code failing}. */
  private static final class RecordingMetrics implements StreamRuneMetrics {
    final boolean failing;
    final List<String> calls = new ArrayList<>();

    RecordingMetrics(boolean failing) {
      this.failing = failing;
    }

    private void record(String call) {
      if (failing) {
        throw new IllegalStateException("sink down");
      }
      calls.add(call);
    }

    @Override
    public void recordProjectionProcessed(ProjectionName projectionName) {
      record("processed:" + projectionName.value());
    }

    @Override
    public void recordProjectionFailed(ProjectionName projectionName) {
      record("failed:" + projectionName.value());
    }

    @Override
    public void recordProjectionDeliveryMode(
        ProjectionName projectionName, ProjectionDeliveryMode mode) {
      record("mode:" + projectionName.value() + ":" + mode);
    }

    @Override
    public void recordProjectionDeadLettered(ProjectionName projectionName) {
      record("deadLettered:" + projectionName.value());
    }

    @Override
    public void recordProjectionSkipped(ProjectionName projectionName) {
      record("skipped:" + projectionName.value());
    }

    @Override
    public void recordProjectionDuration(ProjectionName projectionName, long durationNanos) {
      record("duration:" + projectionName.value() + ":" + durationNanos);
    }

    @Override
    public void recordProjectionDeadLetterBacklog(long count) {
      record("backlog:" + count);
    }
  }

  /** A dead-letter store whose {@code countPending()} answers from a supplier and counts calls. */
  private static final class CountingStore implements ProjectionDeadLetterStore {
    final LongSupplier count;
    final AtomicInteger countCalls = new AtomicInteger();

    CountingStore(LongSupplier count) {
      this.count = count;
    }

    @Override
    public void save(ProjectionDeadLetterEntry entry) {}

    @Override
    public List<ProjectionDeadLetterEntry> read(ProjectionName projectionName, int limit) {
      return List.of();
    }

    @Override
    public List<ProjectionDeadLetterEntry> readAll(int limit) {
      return List.of();
    }

    @Override
    public void discard(ProjectionName projectionName, GlobalOffset fromOffset) {}

    @Override
    public long countPending() {
      countCalls.incrementAndGet();
      return count.getAsLong();
    }
  }

  private List<String> lines(Level level) {
    return log.list.stream()
        .filter(event -> event.getLevel() == level)
        .map(ILoggingEvent::getFormattedMessage)
        .toList();
  }

  @Test
  void everyRecordReachesTheSink() {
    var sink = new RecordingMetrics(false);
    var metrics = new ProjectionRunnerMetrics(sink, new DeadLetterBacklog(null), logger);

    metrics.recordProcessed(ORDERS, 2);
    metrics.recordProcessed(ORDERS, 0);
    metrics.recordFailed(ORDERS);
    metrics.recordDeliveryMode(ORDERS, AT_LEAST_ONCE_IDEMPOTENT);
    metrics.recordDeadLettered(ORDERS);
    metrics.recordSkipped(ORDERS);
    metrics.recordDuration(ORDERS, 42L);

    assertThat(sink.calls)
        .containsExactly(
            "processed:orders",
            "processed:orders",
            "failed:orders",
            "mode:orders:" + AT_LEAST_ONCE_IDEMPOTENT,
            "deadLettered:orders",
            "skipped:orders",
            "duration:orders:42");
    assertThat(log.list).isEmpty();
  }

  @Test
  void aSinkFailureIsSwallowedAndLoggedByTheGuard() {
    var metrics =
        new ProjectionRunnerMetrics(
            new RecordingMetrics(true), new DeadLetterBacklog(null), logger);

    try (GuardedMetricsLog guard = GuardedMetricsLog.attach()) {
      metrics.recordProcessed(ORDERS, 3);
      metrics.recordFailed(ORDERS);
      metrics.recordDeliveryMode(ORDERS, AT_LEAST_ONCE_IDEMPOTENT);
      metrics.recordDeadLettered(ORDERS);
      metrics.recordDuration(ORDERS, 7L);

      // The first failure is logged at once; the ones after it within the interval are counted.
      assertThat(guard.warns())
          .singleElement()
          .satisfies(
              event -> {
                assertThat(event.getFormattedMessage())
                    .startsWith(
                        "Metrics failed in recordProjectionProcessed of"
                            + " ProjectionRunnerMetricsTest[orders] (1 failure(s)");
                assertThat(event.getThrowableProxy().getMessage()).isEqualTo("sink down");
              });
    }
    assertThat(log.list).isEmpty();
  }

  @Test
  void backlogSampleRecordsTheStoresPendingCount() {
    var sink = new RecordingMetrics(false);
    var store = new CountingStore(() -> 5L);
    var metrics =
        new ProjectionRunnerMetrics(
            sink, new DeadLetterBacklog(store, Duration.ZERO, System::nanoTime), logger);

    metrics.sampleDeadLetterBacklog();
    metrics.sampleDeadLetterBacklog();

    assertThat(sink.calls).containsExactly("backlog:5", "backlog:5");
    assertThat(store.countCalls).hasValue(2);
  }

  @Test
  void backlogSampleIsSkippedWithoutMetrics() {
    var store = new CountingStore(() -> 5L);
    var metrics =
        new ProjectionRunnerMetrics(StreamRuneMetrics.NOOP, new DeadLetterBacklog(store), logger);

    metrics.sampleDeadLetterBacklog();

    assertThat(store.countCalls).hasValue(0);
  }

  @Test
  void backlogSampleIsSkippedWithoutADeadLetterStore() {
    var sink = new RecordingMetrics(false);
    var metrics = new ProjectionRunnerMetrics(sink, new DeadLetterBacklog(null), logger);

    metrics.sampleDeadLetterBacklog();

    assertThat(sink.calls).isEmpty();
  }

  @Test
  void aStoreThatCannotCountDisablesTheSampleForGood() {
    var sink = new RecordingMetrics(false);
    var store =
        new CountingStore(
            () -> {
              throw new UnsupportedOperationException("cannot count");
            });
    var metrics =
        new ProjectionRunnerMetrics(
            sink, new DeadLetterBacklog(store, Duration.ZERO, System::nanoTime), logger);

    metrics.sampleDeadLetterBacklog();
    metrics.sampleDeadLetterBacklog();
    metrics.sampleDeadLetterBacklog();

    assertThat(store.countCalls).as("never retried after the first refusal").hasValue(1);
    assertThat(sink.calls).isEmpty();
    assertThat(lines(Level.DEBUG))
        .containsExactly(
            "ProjectionDeadLetterStore CountingStore does not support countPending(); projection"
                + " dead-letter backlog gauge disabled");
    assertThat(lines(Level.WARN)).isEmpty();
  }

  @Test
  void aTransientCountFailureIsLoggedAndSwallowedAndTheNextSampleRetries() {
    var sink = new RecordingMetrics(false);
    var calls = new AtomicInteger();
    var store =
        new CountingStore(
            () -> {
              if (calls.getAndIncrement() == 0) {
                throw new IllegalStateException("database unreachable");
              }
              return 3L;
            });
    var metrics =
        new ProjectionRunnerMetrics(
            sink, new DeadLetterBacklog(store, Duration.ZERO, System::nanoTime), logger);

    metrics.sampleDeadLetterBacklog();
    metrics.sampleDeadLetterBacklog();

    assertThat(lines(Level.WARN))
        .containsExactly(
            "Failed to sample projection dead-letter backlog this cycle: database unreachable");
    assertThat(sink.calls).containsExactly("backlog:3");
    assertThat(store.countCalls).hasValue(2);
  }

  @Test
  void metricsAndLoggerAreRequired() {
    assertThatNullPointerException()
        .isThrownBy(() -> new ProjectionRunnerMetrics(null, new DeadLetterBacklog(null), logger))
        .withMessage("metrics is required");
    assertThatNullPointerException()
        .isThrownBy(
            () ->
                new ProjectionRunnerMetrics(
                    StreamRuneMetrics.NOOP, new DeadLetterBacklog(null), null))
        .withMessage("logger is required");
  }

  /** The count covers every projection, so runners over one store share it. */
  @Test
  void runnersOverOneStoreShareTheSample() {
    var store = mock(ProjectionDeadLetterStore.class);
    var backlog = new DeadLetterBacklog(store);
    var first = new ProjectionRunnerMetrics(new RecordingMetrics(false), backlog, logger);
    var second = new ProjectionRunnerMetrics(new RecordingMetrics(false), backlog, logger);

    for (int cycle = 0; cycle < 5; cycle++) {
      first.sampleDeadLetterBacklog();
      second.sampleDeadLetterBacklog();
    }
    verify(store, times(1)).countPending();
  }

  @Test
  void aDeadLetterIsCountedAtOnce_whenNoSampleIsRecent() {
    var store = mock(ProjectionDeadLetterStore.class);
    var metrics =
        new ProjectionRunnerMetrics(
            new RecordingMetrics(false), new DeadLetterBacklog(store), logger);

    metrics.sampleDeadLetterBacklogAfterWrite();

    verify(store, times(1)).countPending();
  }

  /** A run of dead letters counts the growing table once a second, and none is left uncounted. */
  @Test
  void aRunOfDeadLettersIsCountedOnceASecond_andAtItsEnd() {
    var clock = new AtomicLong();
    var store = mock(ProjectionDeadLetterStore.class);
    var metrics =
        new ProjectionRunnerMetrics(
            new RecordingMetrics(false),
            new DeadLetterBacklog(store, DeadLetterBacklog.INTERVAL, clock::get),
            logger);
    metrics.sampleUncountedDeadLetters();
    verify(store, times(0)).countPending();
    for (int i = 0; i < 100; i++) {
      metrics.sampleDeadLetterBacklogAfterWrite();
    }
    verify(store, times(1)).countPending();

    metrics.sampleUncountedDeadLetters();
    metrics.sampleUncountedDeadLetters();
    verify(store, times(2)).countPending();

    metrics.sampleDeadLetterBacklogAfterWrite();
    metrics.sampleDeadLetterBacklog();
    verify(store, times(2)).countPending();
    clock.addAndGet(Duration.ofSeconds(1).toNanos());
    metrics.sampleDeadLetterBacklog();
    verify(store, times(3)).countPending();
  }
}
