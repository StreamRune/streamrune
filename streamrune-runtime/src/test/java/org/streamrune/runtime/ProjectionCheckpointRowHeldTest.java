package org.streamrune.runtime;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.streamrune.core.projection.ProjectionDeliveryMode.AT_LEAST_ONCE_IDEMPOTENT;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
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
import org.streamrune.core.IdGenerator;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.projection.AtomicBatchProcessor;
import org.streamrune.core.projection.OffsetStore;
import org.streamrune.core.projection.Projection;
import org.streamrune.core.projection.ProjectionErrorStrategy;
import org.streamrune.core.subscription.SubscriptionConfig;
import org.streamrune.core.subscription.SubscriptionHealth;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.CorrelationId;
import org.streamrune.core.types.EventType;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.ProjectionName;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.Version;
import org.streamrune.runtime.jdbc.CheckpointRowHeldException;
import org.streamrune.test.InMemoryEventStore;
import org.streamrune.test.InMemoryOffsetStore;
import org.streamrune.test.InMemoryProjectionDeadLetterStore;
import org.streamrune.test.ScriptedSubscriptionLeadership;

/**
 * A checkpoint row that another transaction holds: a runner tries the batch, or the takeover stamp,
 * again until the row is free. No strategy gives the batch up, and no failure bound stops the
 * projection.
 */
class ProjectionCheckpointRowHeldTest {

  private enum Path {
    CATCH_UP,
    LIVE,
    SCHEDULED
  }

  record TestEvent(int n) implements DomainEvent {}

  private static final StreamId STREAM =
      StreamId.of(AggregateType.of("held"), AggregateId.of("stream"));
  private static final ProjectionName NAME = ProjectionName.of("held-row");
  private static final Duration FAST = Duration.ofMillis(5);

  /** The failures in a row after which a strategy gives a batch up or halts. */
  private static final int FAILURE_BOUND = 2;

  private static final int HELD_FOR = 5;

  private final InMemoryEventStore eventStore =
      new InMemoryEventStore(
          SimpleEventTypeRegistry.builder().registerEvent(TestEvent.class).build());
  private final InMemoryOffsetStore offsets = new InMemoryOffsetStore();
  private final InMemoryProjectionDeadLetterStore deadLetters =
      new InMemoryProjectionDeadLetterStore();
  private final SubscriptionHealthContributor health =
      new SubscriptionHealthContributor(eventStore, offsets, 1_000);
  private final ScriptedSubscriptionLeadership leadership =
      ScriptedSubscriptionLeadership.granting();
  private final List<Integer> applied = new CopyOnWriteArrayList<>();
  private final AtomicInteger batches = new AtomicInteger();
  private final AtomicInteger errorCountOnRetry = new AtomicInteger();
  private final AtomicInteger batchesHeld = new AtomicInteger();
  private final AtomicInteger stamps = new AtomicInteger();
  private final AtomicInteger stampsHeld = new AtomicInteger();
  private final Projection projection =
      events -> events.forEach(e -> applied.add(((TestEvent) e.event()).n()));
  private final ListAppender<ILoggingEvent> log = new ListAppender<>();
  private Duration backoff = FAST;
  private AutoCloseable runner;

  @BeforeEach
  void captureTheRunnersLogs() {
    log.start();
    for (Logger logger : runnerLoggers()) {
      logger.addAppender(log);
    }
  }

  private static List<Logger> runnerLoggers() {
    return List.of(
        (Logger) LoggerFactory.getLogger(ContinuousProjectionRunner.class),
        (Logger) LoggerFactory.getLogger(ScheduledProjectionRunner.class),
        (Logger) LoggerFactory.getLogger(PollingEventSubscription.class),
        (Logger) LoggerFactory.getLogger(ResilientPollLoop.class));
  }

  @AfterEach
  void tearDown() throws Exception {
    for (Logger logger : runnerLoggers()) {
      logger.detachAppender(log);
    }
    if (runner != null) {
      runner.close();
    }
  }

  @ParameterizedTest
  @CsvSource({
    "CATCH_UP, HALT", "CATCH_UP, SKIP", "CATCH_UP, DLQ",
    "LIVE, HALT", "LIVE, SKIP", "LIVE, DLQ",
    "SCHEDULED, HALT", "SCHEDULED, SKIP", "SCHEDULED, DLQ"
  })
  void theBatchIsTriedUntilTheRowIsFree(Path path, ProjectionErrorStrategy strategy) {
    batchesHeld.set(HELD_FOR);

    start(path, strategy);

    awaitCheckpoint(2);
    assertThat(errorCountOnRetry).as("the health entry showed the wait").hasPositiveValue();
    assertThat(applied).containsExactly(1, 2);
    assertThat(batches.get()).isGreaterThan(HELD_FOR);
    assertThat(deadLetters.read(NAME, 10)).isEmpty();
    await().atMost(Duration.ofSeconds(5)).until(() -> errorCount() == 0);
  }

  @ParameterizedTest
  @EnumSource(
      value = Path.class,
      names = {"CATCH_UP", "SCHEDULED"})
  void nothingIsAppliedBeforeTheStampHasLanded(Path path) {
    stampsHeld.set(5);

    start(path, ProjectionErrorStrategy.HALT);

    awaitCheckpoint(2);
    assertThat(stamps.get()).isGreaterThan(5);
    assertThat(applied).containsExactly(1, 2);
  }

  /** The stamp is tried again under the same lease, and not at the next fire of a cron. */
  @ParameterizedTest
  @EnumSource(
      value = Path.class,
      names = {"CATCH_UP", "SCHEDULED"})
  void theLeaseOutlastsAHeldRow(Path path) {
    stampsHeld.set(5);

    start(path, ProjectionErrorStrategy.HALT);

    await().atMost(Duration.ofSeconds(5)).until(() -> stamps.get() >= 6);
    assertThat(leadership.attempts()).isEqualTo(1);
  }

  /** One WARN a try, without a stack trace, and nothing that speaks of a lost lease. */
  @ParameterizedTest
  @EnumSource(
      value = Path.class,
      names = {"CATCH_UP", "SCHEDULED"})
  void aWaitIsLoggedAsAWait(Path path) {
    stampsHeld.set(3);
    batchesHeld.set(3);

    start(path, ProjectionErrorStrategy.HALT);
    awaitCheckpoint(2);

    var events = List.copyOf(log.list);
    assertThat(events)
        .filteredOn(e -> e.getFormattedMessage().contains("waits for its checkpoint row"))
        .hasSize(6)
        .allSatisfy(e -> assertThat(e.getLevel()).isEqualTo(Level.WARN));
    assertThat(events)
        .allSatisfy(e -> assertThat(e.getThrowableProxy()).isNull())
        .noneMatch(e -> e.getFormattedMessage().contains("lost leadership"));
  }

  /** The live path: the runner's WARN alone, no ERROR of the loop that delivers the batch. */
  @Test
  void aLiveWaitIsNoError() {
    batchesHeld.set(3);

    start(Path.LIVE, ProjectionErrorStrategy.HALT);
    awaitCheckpoint(2);

    assertThat(List.copyOf(log.list))
        .noneMatch(e -> e.getLevel() == Level.ERROR)
        .allSatisfy(e -> assertThat(e.getThrowableProxy()).isNull())
        .filteredOn(e -> e.getFormattedMessage().contains("waits for its checkpoint row"))
        .hasSize(3);
  }

  /** The wait ends with the lease, however long the backoff is. */
  @ParameterizedTest
  @EnumSource(
      value = Path.class,
      names = {"CATCH_UP", "SCHEDULED"})
  void aLeaseLostDuringALongWaitIsNoticed(Path path) {
    backoff = Duration.ofMinutes(5);
    stampsHeld.set(Integer.MAX_VALUE);
    start(path, ProjectionErrorStrategy.HALT);
    await().atMost(Duration.ofSeconds(5)).until(() -> stamps.get() == 1);

    leadership.revoke();

    int attempts = leadership.attempts();
    await().atMost(Duration.ofSeconds(10)).until(() -> leadership.attempts() > attempts);
    assertThat(stamps).hasValue(1);
  }

  /** A wait leaves no hole in the read model, so it ends with the lease. */
  @ParameterizedTest
  @EnumSource(Path.class)
  void aStandbyDoesNotKeepTheWaits(Path path) {
    batchesHeld.set(Integer.MAX_VALUE);
    start(path, ProjectionErrorStrategy.HALT);
    await().atMost(Duration.ofSeconds(5)).until(() -> batches.get() >= 2 && errorCount() > 0);

    leadership.revoke();

    await().atMost(Duration.ofSeconds(10)).until(() -> errorCount() == 0);
    assertThat(applied).isEmpty();
  }

  /** Superseded while it waited: it leaves the projection to the next leader. */
  @ParameterizedTest
  @EnumSource(
      value = Path.class,
      names = {"CATCH_UP", "SCHEDULED"})
  void theWaitEndsWhenTheLeaseIsLost(Path path) {
    stampsHeld.set(Integer.MAX_VALUE);
    start(path, ProjectionErrorStrategy.HALT);
    await().atMost(Duration.ofSeconds(5)).until(() -> stamps.get() >= 3);

    leadership.revoke();

    int attempts = leadership.attempts();
    await().atMost(Duration.ofSeconds(10)).until(() -> leadership.attempts() >= attempts + 1);
    int stampsOnStandby = stamps.get();
    await().atMost(Duration.ofSeconds(10)).until(() -> leadership.attempts() >= attempts + 2);
    assertThat(stamps.get()).isEqualTo(stampsOnStandby);
    assertThat(applied).isEmpty();
  }

  @Test
  @SuppressWarnings("deprecation")
  void aPollingRunReadsAgainUntilTheRowIsFree() {
    append();
    batchesHeld.set(2);

    new PollingProjectionRunner(eventStore, offsets, 10, 10, processor())
        .run(NAME, projection, AT_LEAST_ONCE_IDEMPOTENT);

    assertThat(applied).containsExactly(1, 2);
    assertThat(batches.get()).isEqualTo(3);
  }

  private static CheckpointRowHeldException held() {
    return new CheckpointRowHeldException(
        "the row is held", new SQLException("canceling statement due to lock timeout", "55P03"));
  }

  private AtomicBatchProcessor processor() {
    return new AtomicBatchProcessor() {
      @Override
      public boolean fencesCheckpoint() {
        return true;
      }

      @Override
      public void executeAtomically(
          ProjectionName name,
          List<EventEnvelope> batch,
          GlobalOffset newOffset,
          long epoch,
          ProjectionUpdater updater,
          OffsetStore offsetStore) {
        errorCountOnRetry.accumulateAndGet(errorCount(), Math::max);
        // A checkpoint moved without a batch is a batch given up; let it through, to be seen.
        if (!batch.isEmpty() && batches.incrementAndGet() <= batchesHeld.get()) {
          throw held();
        }
        updater.update(null);
        offsetStore.saveOffset(name, newOffset);
      }

      @Override
      public void stampFencingEpoch(ProjectionName name, long epoch) {
        if (stamps.incrementAndGet() <= stampsHeld.get()) {
          throw held();
        }
      }
    };
  }

  private void start(Path path, ProjectionErrorStrategy strategy) {
    if (path != Path.LIVE) {
      append();
    }
    if (path == Path.SCHEDULED) {
      var scheduled =
          ScheduledProjectionRunner.builder()
              .atomicProcessor(processor())
              .eventStore(eventStore)
              .offsetStore(offsets)
              .fetchSize(10)
              .batchSize(10)
              .leadership(leadership)
              .healthContributor(health)
              .deadLetterStore(deadLetters)
              .drainRetryBackoff(backoff, backoff)
              .maxTransientRetries(FAILURE_BOUND)
              .register(NAME, projection, "* * * * * *", strategy, AT_LEAST_ONCE_IDEMPOTENT)
              .build();
      runner = scheduled;
      scheduled.start();
      return;
    }
    var continuous =
        ContinuousProjectionRunner.builder()
            .atomicProcessor(processor())
            .eventStore(eventStore)
            .offsetStore(offsets)
            .fetchSize(10)
            .batchSize(10)
            .errorStrategy(strategy)
            .deadLetterStore(deadLetters)
            .subscriptionConfig(new SubscriptionConfig(false, FAST, FAST))
            .leadership(leadership)
            .healthContributor(health)
            .errorRetry(FAILURE_BOUND, FAST)
            .readRetryBackoff(backoff, backoff)
            .build();
    runner = continuous;
    Thread.ofVirtual().start(() -> continuous.run(NAME, projection, AT_LEAST_ONCE_IDEMPOTENT));
    if (path == Path.LIVE) {
      await().atMost(Duration.ofSeconds(5)).until(() -> continuous.state() == ProjectionState.LIVE);
      append();
    }
  }

  /** Two events in one append. */
  private void append() {
    var events = new ArrayList<EventEnvelope>();
    for (int n = 1; n <= 2; n++) {
      events.add(
          new EventEnvelope(
              GlobalOffset.of(n),
              STREAM,
              new Version(n),
              new EventType("TestEvent"),
              new TestEvent(n),
              new EventMetadata(
                  IdGenerator.generateEventId(),
                  IdGenerator.generateCommandId(),
                  null,
                  CorrelationId.of("corr-" + n),
                  null,
                  null,
                  Instant.EPOCH)));
    }
    eventStore.append(STREAM, events, Version.initial());
  }

  private void awaitCheckpoint(long offset) {
    await()
        .atMost(Duration.ofSeconds(30))
        .until(() -> offsets.getLastOffset(NAME).value() == offset);
  }

  private int errorCount() {
    return health.health().stream().mapToInt(SubscriptionHealth::errorCount).sum();
  }
}
