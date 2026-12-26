package org.streamrune.runtime;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.streamrune.core.projection.ProjectionDeliveryMode.AT_LEAST_ONCE_IDEMPOTENT;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import java.io.UncheckedIOException;
import java.net.ConnectException;
import java.sql.SQLException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.OptionalLong;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.IntFunction;
import java.util.function.LongSupplier;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.slf4j.LoggerFactory;
import org.streamrune.core.DomainEvent;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.EventMetadata;
import org.streamrune.core.EventStoreException;
import org.streamrune.core.EventTypeRegistry;
import org.streamrune.core.IdGenerator;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.metrics.MetricNames;
import org.streamrune.core.projection.AtomicBatchProcessor;
import org.streamrune.core.projection.OffsetStore;
import org.streamrune.core.projection.Projection;
import org.streamrune.core.projection.ProjectionCommitFencedException;
import org.streamrune.core.projection.ProjectionCommitFencedException.Guard;
import org.streamrune.core.projection.ProjectionErrorClass;
import org.streamrune.core.projection.ProjectionErrorClassifier;
import org.streamrune.core.projection.ProjectionErrorStrategy;
import org.streamrune.core.subscription.SubscriptionConfig;
import org.streamrune.core.subscription.SubscriptionHealth;
import org.streamrune.core.subscription.SubscriptionLeadership;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.CorrelationId;
import org.streamrune.core.types.EventType;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.ProjectionName;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.Version;
import org.streamrune.test.InMemoryEventStore;
import org.streamrune.test.InMemoryOffsetStore;
import org.streamrune.test.InMemoryProjectionDeadLetterStore;
import org.streamrune.test.RecordingStreamRuneMetrics;
import org.streamrune.test.ScriptedSubscriptionLeadership;

/**
 * {@link ProjectionErrorStrategy#SKIP} on its three paths — a continuous runner's catch-up and live
 * mode, and a scheduled runner's drain: a transient failure is retried from the checkpoint, and the
 * batch is skipped only when the retries are used up or the failure is not transient.
 *
 * <p>A test runs two one-event batches unless it says otherwise: {@code bad}, whose projection
 * fails as the test says, and {@code good}.
 */
class ProjectionSkipTransientTest {

  private enum Path {
    CATCH_UP,
    LIVE,
    SCHEDULED
  }

  record TestEvent(String payload) implements DomainEvent {}

  private static final EventTypeRegistry TYPES =
      SimpleEventTypeRegistry.builder().registerEvent(TestEvent.class).build();

  private static final StreamId STREAM =
      StreamId.of(AggregateType.of("skip"), AggregateId.of("stream"));

  private static final ProjectionName NAME = ProjectionName.of("skip-transient");

  private static final List<Logger> RUNNER_LOGS =
      Stream.of(ContinuousProjectionRunner.class, ScheduledProjectionRunner.class)
          .map(type -> (Logger) LoggerFactory.getLogger(type))
          .toList();

  private static final int RETRY_BOUND = 3;

  private static final Duration FAST = Duration.ofMillis(10);

  /** Long enough that a test which has to sit it out fails on its own timeout. */
  private static final Duration LONG = Duration.ofMinutes(5);

  private final InMemoryEventStore eventStore = new InMemoryEventStore(TYPES);
  private final InMemoryOffsetStore offsets = new InMemoryOffsetStore();
  private final RecordingStreamRuneMetrics metrics = new RecordingStreamRuneMetrics();
  private final SubscriptionHealthContributor health =
      new SubscriptionHealthContributor(eventStore, offsets, 1_000);
  private final ScriptedSubscriptionLeadership leadership =
      ScriptedSubscriptionLeadership.granting();

  /** What the runner asks; a test may put another one before {@link #leadership}. */
  private SubscriptionLeadership lease = leadership;

  /** The payloads {@code process} was handed, one entry per attempt. */
  private final List<String> attempts = new CopyOnWriteArrayList<>();

  /** The offsets the checkpoint was moved to without a batch: one entry per skip. */
  private final List<Long> skippedTo = new CopyOnWriteArrayList<>();

  /** What {@code bad} fails with on its n-th attempt; {@code null} when it is applied. */
  private final AtomicReference<IntFunction<RuntimeException>> failure = new AtomicReference<>();

  private final AtomicInteger badAttempts = new AtomicInteger();

  /** How many commits that move the checkpoint without a batch fail before one succeeds. */
  private final AtomicInteger failingSkips = new AtomicInteger();

  /** How often the backlog had been sampled when the checkpoint moved without a batch. */
  private final AtomicLong samplesAtTheMove = new AtomicLong(-1);

  private RuntimeException skipFailure = new EventStoreException("the checkpoint store is down");

  private final InMemoryProjectionDeadLetterStore deadLetters =
      new InMemoryProjectionDeadLetterStore();

  private final ListAppender<ILoggingEvent> log = new ListAppender<>();

  private String cron = "* * * * * *";
  private Clock clock = Clock.systemUTC();
  private LongSupplier backlogTime = System::nanoTime;
  private int batchSize = 1;
  private ProjectionErrorStrategy strategy = ProjectionErrorStrategy.SKIP;
  private ProjectionErrorClassifier classifier;
  private AutoCloseable runner;

  @BeforeEach
  void captureTheRunnersLog() {
    log.start();
    RUNNER_LOGS.forEach(logger -> logger.addAppender(log));
  }

  @AfterEach
  void tearDown() throws Exception {
    RUNNER_LOGS.forEach(logger -> logger.detachAppender(log));
    if (runner != null) {
      runner.close();
    }
  }

  @ParameterizedTest
  @EnumSource(Path.class)
  void aTransientFailureThatClearsLosesNothing(Path path) throws Exception {
    failure.set(attempt -> attempt < RETRY_BOUND ? deadlock() : null);

    start(path, RETRY_BOUND, FAST);

    awaitCheckpoint(2);
    assertThat(attempts).containsExactly("bad", "bad", "bad", "good");
    assertThat(skippedTo).isEmpty();
    assertCounted(2, 2);
    await().atMost(Duration.ofSeconds(5)).until(() -> errorCount() == 0);
  }

  @ParameterizedTest
  @EnumSource(Path.class)
  void aTransientFailureThatStaysIsSkippedOnceTheRetriesAreUsedUp(Path path) throws Exception {
    failure.set(attempt -> deadlock());

    start(path, RETRY_BOUND, FAST);

    awaitCheckpoint(2);
    assertThat(attempts).containsExactly("bad", "bad", "bad", "good");
    assertThat(skippedTo).containsExactly(1L);
    assertCounted(RETRY_BOUND, 1);
  }

  @ParameterizedTest
  @EnumSource(Path.class)
  void aPermanentFailureIsSkippedAtOnce(Path path) throws Exception {
    failure.set(attempt -> new IllegalStateException("a bug in the projection"));

    start(path, RETRY_BOUND, LONG);

    awaitCheckpoint(2);
    assertThat(attempts).containsExactly("bad", "good");
    assertThat(skippedTo).containsExactly(1L);
    assertCounted(1, 1);
  }

  @ParameterizedTest
  @EnumSource(Path.class)
  void aRetryThatFailsPermanentlyIsSkippedAtOnce(Path path) throws Exception {
    failure.set(attempt -> attempt == 1 ? deadlock() : new IllegalStateException("a bug"));

    start(path, RETRY_BOUND, FAST);

    awaitCheckpoint(2);
    assertThat(attempts).containsExactly("bad", "bad", "good");
    assertThat(skippedTo).containsExactly(1L);
  }

  /** The bound belongs to one batch: a batch after a skipped one has all of its own retries. */
  @ParameterizedTest
  @EnumSource(Path.class)
  void theNextBatchHasItsOwnRetries(Path path) throws Exception {
    failure.set(attempt -> attempt < 2 * RETRY_BOUND ? deadlock() : null);

    start(path, RETRY_BOUND, FAST, "bad", "bad");

    awaitCheckpoint(2);
    assertThat(attempts).hasSize(2 * RETRY_BOUND);
    assertThat(skippedTo).as("the second batch is applied on its last attempt").containsExactly(1L);
  }

  @ParameterizedTest
  @EnumSource(Path.class)
  void theHealthEntryIsDegradedWhileTheBatchIsRetried(Path path) throws Exception {
    failure.set(attempt -> deadlock());

    start(path, Integer.MAX_VALUE, FAST);

    await().atMost(Duration.ofSeconds(5)).until(() -> errorCount() >= 3);
    assertThat(health.health().getFirst().status()).isEqualTo(SubscriptionHealth.Status.DEGRADED);
    assertThat(checkpoint()).isZero();
  }

  /**
   * A stop during the wait returns at once and skips nothing; the next start reads the batch again.
   */
  @ParameterizedTest
  @EnumSource(
      value = Path.class,
      names = {"CATCH_UP", "SCHEDULED"})
  void aStopCutsTheBackoffShortAndSkipsNothing(Path path) throws Exception {
    failure.set(attempt -> deadlock());
    start(path, RETRY_BOUND, LONG);
    await().atMost(Duration.ofSeconds(5)).until(() -> errorCount() == 1);

    long stopRequested = System.nanoTime();
    runner.close();

    assertThat(Duration.ofNanos(System.nanoTime() - stopRequested)).isLessThan(LONG.dividedBy(20));
    assertThat(checkpoint()).isZero();
    assertThat(skippedTo).isEmpty();

    failure.set(attempt -> null);
    attempts.clear();
    startRunner(path, RETRY_BOUND, FAST);
    awaitCheckpoint(2);
    assertThat(attempts).containsExactly("bad", "good");
  }

  /** The live wait is the subscription's own backoff, which its polling interval sets. */
  @Test
  void aStopWhileALiveBatchIsRetriedSkipsNothing() throws Exception {
    failure.set(attempt -> deadlock());
    start(Path.LIVE, Integer.MAX_VALUE, FAST);
    await().atMost(Duration.ofSeconds(5)).until(() -> badAttempts.get() >= 3);

    runner.close();

    assertThat(checkpoint()).isZero();
    assertThat(skippedTo).isEmpty();
    failure.set(attempt -> null);
    startRunner(Path.CATCH_UP, RETRY_BOUND, FAST);
    awaitCheckpoint(2);
    assertThat(skippedTo).isEmpty();
  }

  /**
   * A lease lost between two attempts stops the retries without a skip, and the leader after it —
   * here the same instance, once the lease is free again — reads the batch from the checkpoint.
   */
  @ParameterizedTest
  @EnumSource(Path.class)
  void aLeaseLostDuringTheBackoffSkipsNothing(Path path) throws Exception {
    failure.set(attempt -> deadlock());
    start(path, Integer.MAX_VALUE, FAST);
    await().atMost(Duration.ofSeconds(5)).until(() -> badAttempts.get() >= 2);

    leadership.revoke();

    int polls = leadership.attempts();
    await().atMost(Duration.ofSeconds(10)).until(() -> leadership.attempts() >= polls + 2);
    int attemptsOnceStandingBy = badAttempts.get();
    await().atMost(Duration.ofSeconds(10)).until(() -> leadership.attempts() >= polls + 4);
    assertThat(badAttempts.get()).isEqualTo(attemptsOnceStandingBy);
    assertThat(checkpoint()).isZero();

    failure.set(attempt -> null);
    leadership.grant();
    awaitCheckpoint(2);
    assertThat(skippedTo).isEmpty();
  }

  @ParameterizedTest
  @EnumSource(Path.class)
  void theApplicationsClassifierDecides(Path path) throws Exception {
    failure.set(attempt -> deadlock());
    classifier = error -> ProjectionErrorClass.POISON;

    start(path, RETRY_BOUND, LONG);

    awaitCheckpoint(2);
    assertThat(attempts).containsExactly("bad", "good");
    assertThat(skippedTo).containsExactly(1L);
  }

  /** The default classifier: a row the database refuses is not worth a retry. */
  @ParameterizedTest
  @EnumSource(Path.class)
  void aRowTheDatabaseRefusesIsSkippedAtOnce(Path path) throws Exception {
    failure.set(
        attempt ->
            new EventStoreException(
                "Failed to save projection", new SQLException("duplicate key", "23505")));

    start(path, RETRY_BOUND, LONG);

    awaitCheckpoint(2);
    assertThat(attempts).containsExactly("bad", "good");
    assertThat(skippedTo).containsExactly(1L);
    assertCounted(1, 1);
  }

  @ParameterizedTest
  @EnumSource(Path.class)
  void aClassifierThatThrowsCountsAsPermanentAndIsLoggedOnce(Path path) throws Exception {
    failure.set(attempt -> deadlock());
    classifier =
        error -> {
          throw new IllegalStateException("a bug in the classifier");
        };

    start(path, RETRY_BOUND, LONG);

    awaitCheckpoint(2);
    assertThat(attempts).containsExactly("bad", "good");
    assertThat(skippedTo).containsExactly(1L);
    assertThat(logged(Level.ERROR))
        .singleElement()
        .satisfies(
            event -> {
              assertThat(event.getFormattedMessage())
                  .contains("skip-transient", "ProjectionErrorClassifier", "POISON");
              assertThat(event.getThrowableProxy().getMessage())
                  .isEqualTo("a bug in the classifier");
            });
  }

  /** The hole can be named from the log alone: its first and last offset and its size. */
  @ParameterizedTest
  @EnumSource(Path.class)
  void theWarnNamesTheSkippedRange(Path path) throws Exception {
    batchSize = 2;
    failure.set(attempt -> new IllegalStateException("a bug"));

    start(path, RETRY_BOUND, LONG);

    awaitCheckpoint(2);
    assertThat(logged(Level.WARN))
        .singleElement()
        .satisfies(
            event ->
                assertThat(event.getFormattedMessage())
                    .contains("SKIP", "batch [1-2] of 2 event(s) after 1 failure(s) in a row"));
    await().atMost(Duration.ofSeconds(5)).until(() -> skipped() == 1);
  }

  /** A checkpoint that did not move has skipped nothing: the counter waits for the commit. */
  @ParameterizedTest
  @EnumSource(Path.class)
  void aSkipIsCountedOnlyOnceTheCheckpointHasMoved(Path path) throws Exception {
    failure.set(attempt -> new IllegalStateException("a bug"));
    failingSkips.set(2);

    start(path, RETRY_BOUND, FAST);

    awaitCheckpoint(2);
    assertThat(attempts).containsExactly("bad", "bad", "bad", "good");
    assertThat(skippedTo).containsExactly(1L);
    assertCounted(3, 1);
  }

  /** The WARN of the skip precedes the commit, so the WARN of a failed commit takes it back. */
  @ParameterizedTest
  @EnumSource(Path.class)
  void theWarnOfAFailedAdvanceNamesTheRangeAndSaysItWasNotSkipped(Path path) throws Exception {
    batchSize = 2;
    failure.set(attempt -> new IllegalStateException("a bug"));
    failingSkips.set(1);

    start(path, RETRY_BOUND, FAST);

    awaitCheckpoint(2);
    assertThat(logged(Level.WARN))
        .extracting(ILoggingEvent::getFormattedMessage)
        .satisfiesExactly(
            skip -> assertThat(skip).contains("SKIP", "batch [1-2] of 2 event(s)"),
            failedAdvance ->
                assertThat(failedAdvance)
                    .contains("failed to advance the checkpoint", "batch [1-2]", "was not skipped"),
            skip -> assertThat(skip).contains("SKIP", "batch [1-2] of 2 event(s)"));
  }

  @ParameterizedTest
  @EnumSource(Path.class)
  void theWarnOfAFailedAdvancePastADeadLetteredBatchNamesTheRange(Path path) throws Exception {
    batchSize = 2;
    strategy = ProjectionErrorStrategy.DLQ;
    failure.set(attempt -> new IllegalStateException("a bug"));
    failingSkips.set(1);

    start(path, RETRY_BOUND, FAST);

    awaitCheckpoint(2);
    assertThat(logged(Level.WARN))
        .extracting(ILoggingEvent::getFormattedMessage)
        .satisfiesExactly(
            deadLettered -> assertThat(deadLettered).contains("DLQ", "POISON"),
            failedAdvance ->
                assertThat(failedAdvance)
                    .contains("failed to advance the checkpoint", "batch [1-2]", "was not skipped"),
            deadLettered -> assertThat(deadLettered).contains("DLQ", "POISON"));
  }

  /** An outage is not the batch's fault: however long it lasts, nothing is given up for it. */
  @ParameterizedTest
  @CsvSource({
    "CATCH_UP, SKIP", "LIVE, SKIP", "SCHEDULED, SKIP",
    "CATCH_UP, DLQ", "LIVE, DLQ", "SCHEDULED, DLQ"
  })
  void anOutageLongerThanTheBoundLosesNothing(Path path, ProjectionErrorStrategy strategy)
      throws Exception {
    this.strategy = strategy;
    int outage = RETRY_BOUND + 2;
    failure.set(attempt -> attempt <= outage ? connectionLost() : null);

    start(path, RETRY_BOUND, FAST);

    awaitCheckpoint(2);
    assertThat(attempts).hasSize(outage + 2).endsWith("bad", "good");
    assertThat(skippedTo).isEmpty();
    assertThat(deadLetters.all()).isEmpty();
  }

  /** The failures of an outage are not taken from the tries of a failure after it. */
  @ParameterizedTest
  @EnumSource(Path.class)
  void aFailureAfterAnOutageHasAllOfItsRetries(Path path) throws Exception {
    failure.set(attempt -> attempt <= RETRY_BOUND ? connectionLost() : deadlock());

    start(path, RETRY_BOUND, FAST);

    awaitCheckpoint(2);
    assertThat(attempts).hasSize(2 * RETRY_BOUND + 1);
    assertThat(skippedTo).containsExactly(1L);
  }

  /** The application's classifier is asked first, also about an outage. */
  @ParameterizedTest
  @EnumSource(Path.class)
  void anOutageTheApplicationCallsPoisonIsSkippedAtOnce(Path path) throws Exception {
    failure.set(attempt -> connectionLost());
    classifier = error -> ProjectionErrorClass.POISON;

    start(path, RETRY_BOUND, LONG);

    awaitCheckpoint(2);
    assertThat(attempts).containsExactly("bad", "good");
  }

  /**
   * An entry whose checkpoint did not move is written again and counted once, when it has moved.
   */
  @ParameterizedTest
  @EnumSource(Path.class)
  void aDeadLetterIsCountedOnceTheCheckpointHasMoved(Path path) throws Exception {
    strategy = ProjectionErrorStrategy.DLQ;
    failure.set(attempt -> new IllegalStateException("a bug"));
    failingSkips.set(2);

    start(path, RETRY_BOUND, FAST);

    awaitCheckpoint(2);
    await().atMost(Duration.ofSeconds(5)).until(() -> attempts.contains("good"));
    assertThat(metrics.total(MetricNames.PROJECTIONS_DEAD_LETTERED)).isEqualTo(1);
    assertThat(deadLetters.all()).hasSize(1);
  }

  /** A newer leader handles the batch then, and this instance has not moved past it. */
  @ParameterizedTest
  @EnumSource(Path.class)
  void aDeadLetterWhoseCheckpointMoveIsFencedIsNotCounted(Path path) throws Exception {
    strategy = ProjectionErrorStrategy.DLQ;
    failure.set(attempt -> new IllegalStateException("a bug"));
    skipFailure = new ProjectionCommitFencedException(Guard.EPOCH_FENCE, "a newer leader");
    failingSkips.set(1);

    start(path, RETRY_BOUND, FAST);

    awaitCheckpoint(2);
    await().atMost(Duration.ofSeconds(5)).until(() -> attempts.contains("good"));
    assertThat(metrics.total(MetricNames.PROJECTIONS_DEAD_LETTERED)).isEqualTo(1);
  }

  /** A live batch the stop cut short fails like any other; it is neither skipped nor recorded. */
  @ParameterizedTest
  @EnumSource(
      value = ProjectionErrorStrategy.class,
      names = {"SKIP", "DLQ"})
  void aLiveBatchThatFailsDuringTheStopIsNotGivenUp(ProjectionErrorStrategy strategy)
      throws Exception {
    this.strategy = strategy;
    failure.set(
        attempt -> {
          ((ContinuousProjectionRunner) runner).requestStop();
          return new IllegalStateException("interrupted");
        });

    start(Path.LIVE, RETRY_BOUND, FAST);
    await().atMost(Duration.ofSeconds(5)).until(() -> badAttempts.get() >= 1);
    runner.close();

    assertThat(checkpoint()).isZero();
    assertThat(deadLetters.all()).isEmpty();
    assertThat(logged(Level.WARN)).isEmpty();
  }

  /** A commit the fence refuses says that another instance leads, not that the projection fails. */
  @ParameterizedTest
  @EnumSource(Path.class)
  void aFencedCommitIsNoFailureOfTheProjection(Path path) throws Exception {
    failure.set(
        attempt ->
            attempt == 1
                ? new ProjectionCommitFencedException(Guard.EPOCH_FENCE, "a newer leader")
                : null);

    start(path, RETRY_BOUND, FAST);

    awaitCheckpoint(2);
    assertThat(attempts).startsWith("bad", "bad");
    assertThat(metrics.total(MetricNames.PROJECTIONS_FAILED)).isZero();
  }

  /** The wait before the next try ends with the lease, not with the backoff. */
  @ParameterizedTest
  @EnumSource(
      value = Path.class,
      names = {"CATCH_UP", "SCHEDULED"})
  void aLeaseLostDuringALongBackoffIsNoticed(Path path) throws Exception {
    failure.set(attempt -> connectionLost());
    start(path, RETRY_BOUND, LONG);
    await().atMost(Duration.ofSeconds(5)).until(() -> badAttempts.get() == 1);

    leadership.revoke();

    int polls = leadership.attempts();
    await().atMost(Duration.ofSeconds(10)).until(() -> leadership.attempts() > polls);
    assertThat(checkpoint()).isZero();
  }

  /** One destination that is gone does not hold back the events of all others for good. */
  @ParameterizedTest
  @EnumSource(Path.class)
  void aRefusedConnectionOfTheProjectionsOwnIsGivenUpAfterTheBound(Path path) throws Exception {
    strategy = ProjectionErrorStrategy.DLQ;
    failure.set(attempt -> new UncheckedIOException(new ConnectException("refused")));

    start(path, RETRY_BOUND, FAST);

    awaitCheckpoint(2);
    assertThat(attempts).containsExactly("bad", "bad", "bad", "good");
    assertThat(deadLetters.all()).hasSize(1);
  }

  /** The wait asks every second; a lease store that is away needs one line for it. */
  @ParameterizedTest
  @EnumSource(
      value = Path.class,
      names = {"CATCH_UP", "SCHEDULED"})
  void aLeaseProbeThatFailsIsLoggedOnceForEachWait(Path path) throws Exception {
    var away = new AtomicBoolean();
    lease = mock(SubscriptionLeadership.class, delegatesTo(leadership));
    var asked = new AtomicInteger();
    doAnswer(
            call -> {
              if (away.get()) {
                asked.incrementAndGet();
                throw new IllegalStateException("the lease store is away");
              }
              return leadership.current(call.getArgument(0));
            })
        .when(lease)
        .current(any());
    failure.set(
        attempt -> {
          away.set(true);
          return connectionLost();
        });

    start(path, RETRY_BOUND, LONG);

    await().atMost(Duration.ofSeconds(10)).until(() -> asked.get() >= 3);
    assertThat(logged(Level.WARN))
        .filteredOn(event -> event.getFormattedMessage().contains("could not re-check"))
        .hasSize(1);
  }

  /** The rest of a wait below a millisecond is one sleep, not a loop of looks at the lease. */
  @Test
  void aShortWaitLooksAtTheLeaseAFewTimes() throws Exception {
    int batches = 40;
    var asked = new AtomicInteger();
    lease = mock(SubscriptionLeadership.class, delegatesTo(leadership));
    doAnswer(
            call -> {
              asked.incrementAndGet();
              return leadership.current(call.getArgument(0));
            })
        .when(lease)
        .current(any());
    failure.set(attempt -> attempt % 2 == 1 ? connectionLost() : null);

    start(
        Path.CATCH_UP,
        RETRY_BOUND,
        Duration.ofMillis(1),
        Collections.nCopies(batches, "bad").toArray(String[]::new));

    awaitCheckpoint(batches);
    assertThat(asked.get()).isLessThan(batches * 10);
  }

  @Test
  void aDrainThatEndsWithItsLeaseHasNotRecovered() throws Exception {
    Logger scheduledLog = (Logger) LoggerFactory.getLogger(ScheduledProjectionRunner.class);
    Level configured = scheduledLog.getLevel();
    scheduledLog.setLevel(Level.INFO);
    try {
      loseTheLeaseDuringADrain();
    } finally {
      scheduledLog.setLevel(configured);
    }
    assertThat(logged(Level.INFO))
        .extracting(ILoggingEvent::getFormattedMessage)
        .isNotEmpty()
        .noneMatch(line -> line.contains("drain recovered"));
  }

  private void loseTheLeaseDuringADrain() throws Exception {
    failure.set(attempt -> connectionLost());
    start(Path.SCHEDULED, RETRY_BOUND, LONG);
    await().atMost(Duration.ofSeconds(5)).until(() -> badAttempts.get() == 1);

    leadership.revoke();

    int polls = leadership.attempts();
    await().atMost(Duration.ofSeconds(10)).until(() -> leadership.attempts() > polls);
  }

  /** The count of a large table does not stand between the entry and the move. */
  @Test
  void theBacklogIsCountedAfterTheCheckpointHasMoved() throws Exception {
    strategy = ProjectionErrorStrategy.DLQ;
    failure.set(attempt -> new IllegalStateException("a bug"));
    startRunner(Path.LIVE, RETRY_BOUND, FAST);
    var continuous = (ContinuousProjectionRunner) runner;
    await().atMost(Duration.ofSeconds(5)).until(() -> continuous.state() == ProjectionState.LIVE);
    long before = metrics.samples(MetricNames.PROJECTIONS_DEAD_LETTER_BACKLOG).size();

    append("bad", "good");

    awaitCheckpoint(2);
    assertThat(samplesAtTheMove).hasValue(before);
    await()
        .atMost(Duration.ofSeconds(5))
        .until(() -> metrics.samples(MetricNames.PROJECTIONS_DEAD_LETTER_BACKLOG).size() > before);
    assertThat(metrics.lastGauge(MetricNames.PROJECTIONS_DEAD_LETTER_BACKLOG)).hasValue(1);
  }

  /** A long catch-up shows the entries that a write a moment before left uncounted. */
  @Test
  void aCatchUpCountsTheDeadLettersBetweenItsBatches() throws Exception {
    strategy = ProjectionErrorStrategy.DLQ;
    var backlogClock = new AtomicLong();
    backlogTime = backlogClock::get;
    var shown = new AtomicReference<OptionalLong>();
    failure.set(
        attempt -> {
          if (attempt <= 2) {
            return new IllegalStateException("a bug");
          }
          if (attempt == 3) {
            backlogClock.addAndGet(Duration.ofSeconds(1).toNanos());
          } else {
            shown.set(metrics.lastGauge(MetricNames.PROJECTIONS_DEAD_LETTER_BACKLOG));
          }
          return null;
        });

    start(Path.CATCH_UP, RETRY_BOUND, FAST, "bad", "bad", "bad", "bad");

    awaitCheckpoint(4);
    assertThat(shown.get()).hasValue(2);
  }

  /** The next tick may be a day away, and only the first of these entries is counted at once. */
  @Test
  void aDrainCountsItsLastDeadLettersBeforeItSleeps() throws Exception {
    strategy = ProjectionErrorStrategy.DLQ;
    failure.set(attempt -> new IllegalStateException("a bug"));
    Instant aMoment = Instant.now();
    Instant midnight = aMoment.truncatedTo(ChronoUnit.DAYS).plus(1, ChronoUnit.DAYS);
    clock =
        Clock.offset(
            Clock.systemUTC(), Duration.between(aMoment, midnight).minus(Duration.ofSeconds(1)));
    cron = "0 0 0 * * *";

    start(Path.SCHEDULED, RETRY_BOUND, FAST, "bad", "bad", "bad");

    awaitCheckpoint(3);
    await()
        .atMost(Duration.ofSeconds(5))
        .untilAsserted(
            () ->
                assertThat(metrics.lastGauge(MetricNames.PROJECTIONS_DEAD_LETTER_BACKLOG))
                    .hasValue(3));
  }

  private List<ILoggingEvent> logged(Level level) {
    return log.list.stream().filter(event -> event.getLevel() == level).toList();
  }

  private long skipped() {
    return metrics.count(
        MetricNames.PROJECTIONS_SKIPPED, MetricNames.TAG_PROJECTION_NAME, NAME.value());
  }

  private static RuntimeException connectionLost() {
    return new EventStoreException(
        "Failed to save projection", new SQLException("the connection is closed", "08006"));
  }

  private static RuntimeException deadlock() {
    return new EventStoreException(
        "Failed to save projection", new SQLException("deadlock detected", "40P01"));
  }

  private void start(Path path, int retryBound, Duration backoff, String... payloads)
      throws Exception {
    String[] events = payloads.length == 0 ? new String[] {"bad", "good"} : payloads;
    if (path != Path.LIVE) {
      append(events);
    }
    startRunner(path, retryBound, backoff);
    if (path == Path.LIVE) {
      var continuous = (ContinuousProjectionRunner) runner;
      await().atMost(Duration.ofSeconds(5)).until(() -> continuous.state() == ProjectionState.LIVE);
      append(events);
    }
  }

  private void startRunner(Path path, int retryBound, Duration backoff) {
    Projection projection =
        events -> {
          String payload = ((TestEvent) events.getFirst().event()).payload();
          attempts.add(payload);
          RuntimeException error =
              "bad".equals(payload) ? failure.get().apply(badAttempts.incrementAndGet()) : null;
          if (error != null) {
            throw error;
          }
        };
    AtomicBatchProcessor processor = TestFencingProcessor.fencing(this::commit);
    if (path == Path.SCHEDULED) {
      var scheduled =
          ScheduledProjectionRunner.builder()
              .atomicProcessor(processor)
              .eventStore(eventStore)
              .offsetStore(offsets)
              .fetchSize(batchSize)
              .batchSize(batchSize)
              .metrics(metrics)
              .leadership(lease)
              .healthContributor(health)
              .classifier(classifier)
              .deadLetterStore(deadLetters)
              .clock(clock)
              .drainRetryBackoff(backoff, backoff.multipliedBy(6))
              .maxTransientRetries(retryBound)
              .register(NAME, projection, cron, strategy, AT_LEAST_ONCE_IDEMPOTENT)
              .build();
      runner = scheduled;
      scheduled.start();
      return;
    }
    var continuous =
        ContinuousProjectionRunner.builder()
            .atomicProcessor(processor)
            .eventStore(eventStore)
            .offsetStore(offsets)
            .fetchSize(batchSize)
            .batchSize(batchSize)
            .errorStrategy(strategy)
            .deadLetterStore(deadLetters)
            .subscriptionConfig(new SubscriptionConfig(false, Duration.ofMillis(50), FAST))
            .metrics(metrics)
            .leadership(lease)
            .healthContributor(health)
            .classifier(classifier)
            .errorRetry(retryBound, backoff)
            .deadLetterBacklog(
                new DeadLetterBacklog(deadLetters, DeadLetterBacklog.INTERVAL, backlogTime))
            .build();
    runner = continuous;
    Thread.ofVirtual().start(() -> continuous.run(NAME, projection, AT_LEAST_ONCE_IDEMPOTENT));
  }

  /** Runs the batch, then saves the checkpoint, and records a checkpoint move without a batch. */
  private void commit(
      ProjectionName name,
      List<EventEnvelope> batch,
      GlobalOffset newOffset,
      long epoch,
      AtomicBatchProcessor.ProjectionUpdater updater,
      OffsetStore offsetStore) {
    if (batch.isEmpty() && failingSkips.getAndUpdate(left -> Math.max(0, left - 1)) > 0) {
      throw skipFailure;
    }
    if (batch.isEmpty()) {
      samplesAtTheMove.set(metrics.samples(MetricNames.PROJECTIONS_DEAD_LETTER_BACKLOG).size());
    }
    updater.update(null);
    offsetStore.saveOffset(name, newOffset);
    if (batch.isEmpty()) {
      skippedTo.add(newOffset.value());
    }
  }

  /** One append, so a live runner sees the events together. */
  private void append(String... payloads) {
    var events = new ArrayList<EventEnvelope>();
    for (String payload : payloads) {
      long version = events.size() + 1L;
      events.add(
          new EventEnvelope(
              GlobalOffset.of(version),
              STREAM,
              new Version(version),
              new EventType("TestEvent"),
              new TestEvent(payload),
              new EventMetadata(
                  IdGenerator.generateEventId(),
                  IdGenerator.generateCommandId(),
                  null,
                  CorrelationId.of("corr-" + version),
                  null,
                  null,
                  Instant.EPOCH)));
    }
    eventStore.append(STREAM, events, Version.initial());
  }

  private long checkpoint() {
    return offsets.getLastOffset(NAME).value();
  }

  private void awaitCheckpoint(long offset) {
    await().atMost(Duration.ofSeconds(15)).until(() -> checkpoint() == offset);
  }

  private int errorCount() {
    return health.health().stream().mapToInt(SubscriptionHealth::errorCount).sum();
  }

  /** Every failed attempt is counted as a failure and every skip as a skip; no dead letter is. */
  private void assertCounted(long failedAttempts, long appliedEvents) {
    await()
        .atMost(Duration.ofSeconds(5))
        .untilAsserted(
            () ->
                assertThat(metrics.total(MetricNames.PROJECTIONS_PROCESSED))
                    .isEqualTo(appliedEvents));
    assertThat(metrics.total(MetricNames.PROJECTIONS_FAILED)).isEqualTo(failedAttempts);
    assertThat(skipped()).isEqualTo(skippedTo.size());
    assertThat(metrics.total(MetricNames.PROJECTIONS_DEAD_LETTERED)).isZero();
  }
}
