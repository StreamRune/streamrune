package org.streamrune.runtime;

import static org.assertj.core.api.Assertions.assertThat;
import static org.streamrune.core.projection.ProjectionDeliveryMode.AT_LEAST_ONCE_IDEMPOTENT;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.slf4j.LoggerFactory;
import org.streamrune.core.DomainEvent;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.EventStore;
import org.streamrune.core.EventStoreException;
import org.streamrune.core.EventTypeRegistry;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.UnknownEventTypeException;
import org.streamrune.core.projection.AtomicBatchProcessor;
import org.streamrune.core.projection.Projection;
import org.streamrune.core.projection.ProjectionErrorStrategy;
import org.streamrune.core.subscription.EventSubscription;
import org.streamrune.core.subscription.LeaseRole;
import org.streamrune.core.subscription.SubscriptionConfig;
import org.streamrune.core.subscription.SubscriptionHealth;
import org.streamrune.core.subscription.SubscriptionLifecycleState;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.ProjectionName;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.SubscriptionName;
import org.streamrune.core.types.Version;
import org.streamrune.test.EventStoreFixture;
import org.streamrune.test.FaultInjectingEventStore;
import org.streamrune.test.InMemoryEventStore;
import org.streamrune.test.InMemoryOffsetStore;
import org.streamrune.test.ScriptedSubscriptionLeadership;

/**
 * The health entry of a projection whose reads of the event stream fail: while its continuous
 * runner catches up, once it is live, and in the drains of a scheduled one. The entry reads {@code
 * DEGRADED} with the reads that failed in a row in {@code errorCount}; a read that succeeds, a lost
 * lease and a restart end the count.
 */
@Timeout(value = 60, unit = TimeUnit.SECONDS)
class ProjectionRunnerReadFailureHealthTest {

  record Placed(String id) implements DomainEvent {}

  private static final EventTypeRegistry TYPES =
      SimpleEventTypeRegistry.builder().registerEvent(Placed.class).build();
  private static final ProjectionName ORDERS = ProjectionName.of("orders");
  private static final SubscriptionConfig FAST =
      new SubscriptionConfig(false, Duration.ofMillis(20), Duration.ofMillis(5));
  private static final Duration PATIENCE = Duration.ofSeconds(20);

  /** What the event store's global-stream reads do. */
  enum Reads {
    SUCCEED,
    /** What a store that cannot be reached throws: retried without a bound. */
    FAIL,
    /** An event of a type the registry does not know: a read poison, bounded. */
    POISON,
    /** Wait for {@link #release}, then succeed. */
    BLOCK,
    /** Wait until interrupted, then fail: a read that a stop cuts short. */
    WAIT_FOR_INTERRUPT
  }

  private final InMemoryEventStore events = new InMemoryEventStore(TYPES);
  private final InMemoryOffsetStore offsets = new InMemoryOffsetStore();
  private final SubscriptionHealthContributor contributor =
      new SubscriptionHealthContributor(events, offsets, 100);
  private final AtomicReference<Reads> reads = new AtomicReference<>(Reads.SUCCEED);
  private final AtomicInteger failedReads = new AtomicInteger();
  private final CountDownLatch readBlocked = new CountDownLatch(1);
  private final CountDownLatch release = new CountDownLatch(1);

  /**
   * The event store the runners read: {@link #events}, its global-stream reads per {@link #reads}.
   */
  private final EventStore store =
      new FaultInjectingEventStore(events) {
        @Override
        public List<EventEnvelope> readGlobalStream(GlobalOffset afterOffset, int maxCount) {
          switch (reads.get()) {
            case FAIL -> {
              failedReads.incrementAndGet();
              throw new EventStoreException("connection reset", new SQLException("08006"));
            }
            case POISON -> {
              failedReads.incrementAndGet();
              throw new EventStoreException(
                  "cannot read",
                  new UnknownEventTypeException("event type", "Gone", List.of("Placed")));
            }
            case BLOCK -> {
              readBlocked.countDown();
              try {
                release.await();
              } catch (InterruptedException _) {
                Thread.currentThread().interrupt();
              }
              return super.readGlobalStream(afterOffset, maxCount);
            }
            case WAIT_FOR_INTERRUPT -> {
              readBlocked.countDown();
              try {
                release.await();
              } catch (InterruptedException interrupted) {
                // The flag is not restored, so the runner's backoff after this failure runs whole.
                throw new EventStoreException("read cut short", interrupted);
              }
              return super.readGlobalStream(afterOffset, maxCount);
            }
            default -> {
              return super.readGlobalStream(afterOffset, maxCount);
            }
          }
        }
      };

  private void append(int count) {
    StreamId stream = StreamId.of(AggregateType.of("order"), AggregateId.of("o-1"));
    List<EventEnvelope> batch = new ArrayList<>();
    for (int i = 1; i <= count; i++) {
      batch.add(
          EventStoreFixture.event(
              stream, new Version(i), TYPES.eventTypeOf(Placed.class), new Placed("o-" + i)));
    }
    events.append(stream, batch, Version.initial());
  }

  /** The projection's entry; {@code null} until it is registered. */
  private SubscriptionHealth health() {
    return contributor.health().stream()
        .filter(h -> h.name().value().equals(ORDERS.value()))
        .findFirst()
        .orElse(null);
  }

  /** Waits until the entry counts at least {@code errors} failed reads, and returns it. */
  private SubscriptionHealth awaitErrors(int errors) {
    AtomicReference<SubscriptionHealth> seen = new AtomicReference<>();
    Awaitility.await()
        .atMost(PATIENCE)
        .pollInterval(Duration.ofMillis(10))
        .until(
            () -> {
              SubscriptionHealth h = health();
              seen.set(h);
              return h != null && h.errorCount() >= errors;
            });
    return seen.get();
  }

  private void awaitUpAtTheHead() {
    Awaitility.await()
        .atMost(PATIENCE)
        .untilAsserted(
            () -> {
              SubscriptionHealth h = health();
              assertThat(h).isNotNull();
              assertThat(h.errorCount()).isZero();
              assertThat(h.lag()).isZero();
              assertThat(h.status()).isEqualTo(SubscriptionHealth.Status.UP);
            });
  }

  private ContinuousProjectionRunner.Builder continuous(Duration readBackoff) {
    return ContinuousProjectionRunner.builder()
        .atomicProcessor(AtomicBatchProcessor.nonAtomicAtLeastOnce())
        .eventStore(store)
        .offsetStore(offsets)
        .fetchSize(10)
        .batchSize(10)
        .subscriptionConfig(FAST)
        .readRetryBackoff(readBackoff, readBackoff)
        .healthContributor(contributor);
  }

  private ScheduledProjectionRunner.Builder scheduled(
      Duration drainBackoff, Projection projection) {
    return ScheduledProjectionRunner.builder()
        .atomicProcessor(AtomicBatchProcessor.nonAtomicAtLeastOnce())
        .eventStore(store)
        .offsetStore(offsets)
        .fetchSize(10)
        .batchSize(10)
        .drainRetryBackoff(drainBackoff, drainBackoff)
        .healthContributor(contributor)
        .register(
            ORDERS,
            projection,
            "* * * * * *",
            ProjectionErrorStrategy.HALT,
            AT_LEAST_ONCE_IDEMPOTENT);
  }

  private static Thread runInBackground(ContinuousProjectionRunner runner, Projection projection) {
    return Thread.ofVirtual()
        .start(
            () -> {
              try {
                runner.run(ORDERS, projection, AT_LEAST_ONCE_IDEMPOTENT);
              } catch (RuntimeException _) {
                // A halted run rethrows its cause; the test reads the outcome from the runner.
              }
            });
  }

  @Test
  void aLiveReadThatFails_readsDegraded_untilAReadSucceeds() throws Exception {
    ContinuousProjectionRunner runner = continuous(Duration.ofMillis(5)).build();
    Thread thread = runInBackground(runner, batch -> {});
    try {
      Awaitility.await().atMost(PATIENCE).until(() -> runner.state() == ProjectionState.LIVE);

      reads.set(Reads.FAIL);

      SubscriptionHealth failing = awaitErrors(1);
      assertThat(failing.status()).isEqualTo(SubscriptionHealth.Status.DEGRADED);

      reads.set(Reads.SUCCEED);

      awaitUpAtTheHead();
    } finally {
      runner.close();
      thread.join(TimeUnit.SECONDS.toMillis(5));
    }
  }

  @Test
  void aCatchUpReadThatFails_readsDegraded_untilAReadSucceeds() throws Exception {
    append(3);
    reads.set(Reads.FAIL);
    AtomicInteger delivered = new AtomicInteger();
    ContinuousProjectionRunner runner = continuous(Duration.ofMillis(5)).build();
    Thread thread = runInBackground(runner, batch -> delivered.addAndGet(batch.size()));
    try {
      SubscriptionHealth first = awaitErrors(1);
      assertThat(first.status()).isEqualTo(SubscriptionHealth.Status.DEGRADED);
      assertThat(first.state()).isEqualTo(SubscriptionLifecycleState.RUNNING);
      assertThat(runner.state()).isEqualTo(ProjectionState.CATCHING_UP);
      // Every read that fails in a row is counted while the runner retries.
      awaitErrors(first.errorCount() + 1);

      reads.set(Reads.SUCCEED);

      awaitUpAtTheHead();
      Awaitility.await().atMost(PATIENCE).until(() -> runner.state() == ProjectionState.LIVE);
      assertThat(delivered).hasValue(3);
    } finally {
      runner.close();
      thread.join(TimeUnit.SECONDS.toMillis(5));
    }
  }

  @Test
  void aReadThatSucceedsDuringACatchUp_endsTheCount_beforeTheCatchUpEnds() throws Exception {
    append(3);
    reads.set(Reads.FAIL);
    CountDownLatch batchEntered = new CountDownLatch(1);
    CountDownLatch batchReleased = new CountDownLatch(1);
    ContinuousProjectionRunner runner = continuous(Duration.ofMillis(5)).build();
    Thread thread =
        runInBackground(
            runner,
            batch -> {
              batchEntered.countDown();
              try {
                batchReleased.await();
              } catch (InterruptedException _) {
                Thread.currentThread().interrupt();
              }
            });
    try {
      awaitErrors(2);

      reads.set(Reads.SUCCEED);

      assertThat(batchEntered.await(20, TimeUnit.SECONDS)).isTrue();
      // The page was read and its batch is held: the catch-up goes on, its failed reads are over.
      assertThat(runner.state()).isEqualTo(ProjectionState.CATCHING_UP);
      SubscriptionHealth held = health();
      assertThat(held.errorCount()).isZero();
      assertThat(held.status()).isEqualTo(SubscriptionHealth.Status.UP);
    } finally {
      batchReleased.countDown();
      runner.close();
      thread.join(TimeUnit.SECONDS.toMillis(5));
    }
  }

  @Test
  void aCatchUpThatLosesItsLease_showsNoFailedRead_andCountsAfreshUnderTheNextLease()
      throws Exception {
    append(3);
    reads.set(Reads.FAIL);
    ScriptedSubscriptionLeadership leadership = ScriptedSubscriptionLeadership.granting();
    AtomicInteger delivered = new AtomicInteger();
    ContinuousProjectionRunner runner =
        continuous(Duration.ofMillis(300))
            .atomicProcessor(TestFencingProcessor.fencingClaimOnly())
            .leadership(leadership)
            .build();
    Thread thread = runInBackground(runner, batch -> delivered.addAndGet(batch.size()));
    try {
      SubscriptionHealth leading = awaitErrors(3);
      assertThat(leading.role()).isEqualTo(LeaseRole.LEADING);
      assertThat(leading.status()).isEqualTo(SubscriptionHealth.Status.DEGRADED);

      leadership.revoke();

      Awaitility.await().atMost(PATIENCE).until(() -> runner.state() == ProjectionState.STANDBY);
      SubscriptionHealth standby = health();
      assertThat(standby.role()).isEqualTo(LeaseRole.STANDBY);
      assertThat(standby.errorCount()).isZero();
      assertThat(standby.status()).isEqualTo(SubscriptionHealth.Status.UP);

      int failedBeforeTheNextLease = failedReads.get();
      leadership.grant();

      SubscriptionHealth again = awaitErrors(1);
      int failedUnderTheNextLease = failedReads.get() - failedBeforeTheNextLease;
      assertThat(again.role()).isEqualTo(LeaseRole.LEADING);
      assertThat(again.errorCount())
          .as("the count starts afresh under the next lease")
          .isLessThanOrEqualTo(failedUnderTheNextLease);

      reads.set(Reads.SUCCEED);

      awaitUpAtTheHead();
      assertThat(delivered).hasValue(3);
    } finally {
      runner.close();
      thread.join(TimeUnit.SECONDS.toMillis(5));
    }
  }

  @Test
  void aCatchUpHaltedOnAReadPoison_keepsItsFailedReadsOnTheDownEntry_untilTheNextRun()
      throws Exception {
    append(1);
    reads.set(Reads.POISON);
    ContinuousProjectionRunner runner = continuous(Duration.ofMillis(5)).build();
    Thread halted = runInBackground(runner, batch -> {});
    Thread again = null;
    try {
      assertThat(halted.join(PATIENCE)).isTrue();
      assertThat(runner.state()).isEqualTo(ProjectionState.ERROR);
      SubscriptionHealth down = health();
      assertThat(down.status()).isEqualTo(SubscriptionHealth.Status.DOWN);
      assertThat(down.errorCount()).isEqualTo(failedReads.get()).isPositive();

      // The next run's first read is held, so no read that succeeds can end the old count.
      reads.set(Reads.BLOCK);
      again = runInBackground(runner, batch -> {});

      assertThat(readBlocked.await(20, TimeUnit.SECONDS)).isTrue();
      SubscriptionHealth fresh = health();
      assertThat(fresh.errorCount()).isZero();
      assertThat(fresh.status()).isEqualTo(SubscriptionHealth.Status.UP);
    } finally {
      release.countDown();
      runner.close();
      halted.join(TimeUnit.SECONDS.toMillis(5));
      if (again != null) {
        again.join(TimeUnit.SECONDS.toMillis(5));
      }
    }
  }

  @Test
  void aFactoryBuiltLiveSubscriptionThatIsNoLifecycle_hasItsFailedReadsCounted() throws Exception {
    AtomicReference<PollingEventSubscription> built = new AtomicReference<>();
    ContinuousProjectionRunner runner =
        continuous(Duration.ofMillis(5))
            .subscriptionFactory(
                (name, listener, readPoisonBound, checkpoints) -> {
                  PollingEventSubscription polling =
                      PollingEventSubscription.builder()
                          .subscriptionName(SubscriptionName.of(name.value()))
                          .eventStore(store)
                          .offsetStore(checkpoints)
                          .listener(listener)
                          .config(FAST)
                          .fetchSize(10)
                          .readPoisonBound(readPoisonBound)
                          .build();
                  built.set(polling);
                  return new CountingButNoLifecycle(polling);
                })
            .build();
    Thread thread = runInBackground(runner, batch -> {});
    try {
      Awaitility.await().atMost(PATIENCE).until(() -> runner.state() == ProjectionState.LIVE);

      reads.set(Reads.FAIL);

      SubscriptionHealth failing = awaitErrors(2);
      assertThat(failing.status()).isEqualTo(SubscriptionHealth.Status.DEGRADED);
      assertThat(built.get().consecutiveReadFailures()).isPositive();

      reads.set(Reads.SUCCEED);

      awaitUpAtTheHead();
    } finally {
      runner.close();
      thread.join(TimeUnit.SECONDS.toMillis(5));
    }
  }

  @Test
  void aScheduledDrainReadThatFails_readsDegraded_untilAReadSucceeds() throws Exception {
    append(1);
    reads.set(Reads.FAIL);
    AtomicInteger delivered = new AtomicInteger();
    ScheduledProjectionRunner runner =
        scheduled(Duration.ofMillis(2), batch -> delivered.addAndGet(batch.size())).build();
    runner.start();
    try {
      SubscriptionHealth first = awaitErrors(1);
      assertThat(first.status()).isEqualTo(SubscriptionHealth.Status.DEGRADED);
      awaitErrors(first.errorCount() + 1);
      // The first failure's lastError is written once the count has risen again.
      assertThat(runner.status().get(ORDERS).lastError()).isEqualTo("connection reset");

      reads.set(Reads.SUCCEED);

      awaitUpAtTheHead();
      assertThat(delivered).hasValue(1);
    } finally {
      runner.stop();
    }
  }

  @Test
  void aScheduledProjectionThatLosesItsLease_countsAfreshUnderTheNextLease() throws Exception {
    append(1);
    reads.set(Reads.FAIL);
    ScriptedSubscriptionLeadership leadership = ScriptedSubscriptionLeadership.granting();
    ScheduledProjectionRunner runner =
        scheduled(Duration.ofMillis(300), batch -> {})
            .atomicProcessor(TestFencingProcessor.fencingClaimOnly())
            .leadership(leadership)
            .build();
    runner.start();
    try {
      SubscriptionHealth leading = awaitErrors(3);
      assertThat(leading.role()).isEqualTo(LeaseRole.LEADING);

      leadership.revoke();

      assertThat(health().errorCount()).isZero();
      // Two denied ticks: the first ends the count, as a standby reads nothing.
      int attemptsAtRevoke = leadership.attempts();
      Awaitility.await()
          .atMost(PATIENCE)
          .until(() -> leadership.attempts() >= attemptsAtRevoke + 2);
      int failedBeforeTheNextLease = failedReads.get();
      leadership.grant();

      SubscriptionHealth again = awaitErrors(1);
      int failedUnderTheNextLease = failedReads.get() - failedBeforeTheNextLease;
      assertThat(again.role()).isEqualTo(LeaseRole.LEADING);
      assertThat(again.errorCount())
          .as("the count starts afresh under the next lease")
          .isLessThanOrEqualTo(failedUnderTheNextLease);

      reads.set(Reads.SUCCEED);

      awaitUpAtTheHead();
    } finally {
      runner.stop();
    }
  }

  @Test
  void aScheduledRunnerStartedAgain_doesNotCarryTheFailedReadsOfItsLastRun() throws Exception {
    append(1);
    reads.set(Reads.FAIL);
    ScheduledProjectionRunner runner = scheduled(Duration.ofMillis(20), batch -> {}).build();
    runner.start();
    try {
      awaitErrors(2);
      runner.stop();

      // The first read of the new run is held, so no read that succeeds can end an old count.
      reads.set(Reads.BLOCK);
      runner.start();

      assertThat(readBlocked.await(20, TimeUnit.SECONDS)).isTrue();
      SubscriptionHealth restarted = health();
      assertThat(restarted.state()).isEqualTo(SubscriptionLifecycleState.RUNNING);
      assertThat(restarted.errorCount()).isZero();
      assertThat(restarted.status()).isEqualTo(SubscriptionHealth.Status.UP);
    } finally {
      release.countDown();
      runner.stop();
    }
  }

  /** The stop's own interrupt is no failure: it is not logged, counted or waited out. */
  @Test
  void aScheduledReadThatAStopCutsShort_isNoFailedRead() throws Exception {
    append(1);
    reads.set(Reads.WAIT_FOR_INTERRUPT);
    var log = new ListAppender<ILoggingEvent>();
    log.start();
    var logger = (Logger) LoggerFactory.getLogger(ScheduledProjectionRunner.class);
    logger.addAppender(log);
    ScheduledProjectionRunner runner = scheduled(Duration.ofMinutes(4), batch -> {}).build();
    runner.start();
    try {
      assertThat(readBlocked.await(20, TimeUnit.SECONDS)).isTrue();

      runner.stop();

      assertThat(log.list).noneMatch(event -> event.getLevel() == Level.ERROR);
      assertThat(runner.status().get(ORDERS).lastError()).isNull();
    } finally {
      logger.detachAppender(log);
      release.countDown();
      runner.stop();
    }
  }

  /** A live subscription that counts its failed reads but exposes no lifecycle state. */
  private static final class CountingButNoLifecycle
      implements EventSubscription, ReadFailureAware, ReadPoisonAware {

    private final PollingEventSubscription inner;

    CountingButNoLifecycle(PollingEventSubscription inner) {
      this.inner = inner;
    }

    @Override
    public void start() {
      inner.start();
    }

    @Override
    public boolean isRunning() {
      return inner.isRunning();
    }

    @Override
    public void close() {
      inner.close();
    }

    @Override
    public int consecutiveReadFailures() {
      return inner.consecutiveReadFailures();
    }

    @Override
    public ProjectionReadPoisonException readPoisonError() {
      return inner.readPoisonError();
    }
  }
}
