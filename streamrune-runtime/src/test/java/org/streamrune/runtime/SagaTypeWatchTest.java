package org.streamrune.runtime;

import static org.assertj.core.api.Assertions.assertThat;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.slf4j.LoggerFactory;
import org.streamrune.core.saga.SagaId;
import org.streamrune.core.saga.SagaState;
import org.streamrune.core.saga.SagaStatus;
import org.streamrune.core.types.SagaType;
import org.streamrune.core.types.SubscriptionName;
import org.streamrune.runtime.BackgroundRelayHealthContributor.Status;
import org.streamrune.test.InMemorySagaDeadLetterStore;
import org.streamrune.test.InMemorySagaStore;
import org.streamrune.test.MutableClock;
import org.streamrune.test.ScriptedSubscriptionLeadership;

/**
 * The watch over the stored saga types ({@link SagaTypeWatch}): it reads what the startup check
 * reads, at most once per interval, and the health component {@code saga-types} is DEGRADED while a
 * type is stranded or the read fails.
 */
@Timeout(value = 60, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class SagaTypeWatchTest {

  record State(SagaStatus status) implements SagaState {}

  private static final Duration INTERVAL = Duration.ofMinutes(1);
  private static final SagaType REFUND = SagaType.of("refund");
  private static final SubscriptionName REFUND_LEASE = SubscriptionName.of("saga:refund");

  private final MutableClock clock = MutableClock.startingAt(Instant.parse("2026-12-14T00:00:00Z"));
  private final InMemorySagaStore store = new InMemorySagaStore();
  private final InMemorySagaDeadLetterStore deadLetters = new InMemorySagaDeadLetterStore(store);
  private final ScriptedSubscriptionLeadership leadership =
      new ScriptedSubscriptionLeadership().heldElsewhere(REFUND_LEASE);
  private final AtomicInteger reads = new AtomicInteger();
  private final AtomicReference<RuntimeException> failure = new AtomicReference<>();
  private final Logger log = (Logger) LoggerFactory.getLogger(SagaTypeWatch.class);
  private final ListAppender<ILoggingEvent> appender = new ListAppender<>();

  private Level levelBefore;
  private SagaTypeWatch watch;
  private BackgroundRelayHealthContributor health;

  @BeforeEach
  void setUp() {
    levelBefore = log.getLevel();
    log.setLevel(Level.INFO);
    appender.start();
    log.addAppender(appender);
    store.create(SagaId.of("r-1"), REFUND, new State(SagaStatus.RUNNING), SagaStatus.RUNNING);
    watch =
        new SagaTypeWatch(
            () -> {
              reads.incrementAndGet();
              if (failure.get() != null) {
                throw failure.get();
              }
              return SagaTypeOwnership.assess(
                      Set.of("fulfillment"),
                      Set.of(),
                      new SagaTypeOwnership.Stores(List.of(store), List.of(deadLetters)),
                      leadership,
                      false)
                  .refused();
            },
            clock,
            INTERVAL);
    health = new BackgroundRelayHealthContributor();
    health.registerSagaTypeWatch(watch);
  }

  @AfterEach
  void tearDown() {
    log.detachAppender(appender);
    log.setLevel(levelBefore);
  }

  private List<ILoggingEvent> logged(Level level) {
    return appender.list.stream().filter(e -> e.getLevel() == level).toList();
  }

  @Test
  void aTypeLedElsewhereIsNotStranded_andTheStoresAreReadOncePerInterval() {
    assertThat(health.overallStatus()).isEqualTo(Status.UP);
    assertThat(reads).as("the startup check has just read the stores").hasValue(0);

    clock.advance(INTERVAL);
    assertThat(health.overallStatus()).isEqualTo(Status.UP);
    assertThat(health.overallStatus()).isEqualTo(Status.UP);
    assertThat(reads).hasValue(1);
    assertThat(watch.stranded()).isEmpty();
  }

  @Test
  void aTypeWhoseLeaseIsGoneIsStranded_onceTwoReadsAgree_withTheTypesInTheDetails() {
    leadership.expireElsewhere(REFUND_LEASE);
    clock.advance(INTERVAL);

    assertThat(health.overallStatus()).as("one read: a lease hand-over gap").isEqualTo(Status.UP);
    assertThat(logged(Level.ERROR)).isEmpty();

    clock.advance(INTERVAL);
    assertThat(health.components())
        .singleElement()
        .satisfies(
            c -> {
              assertThat(c.name()).isEqualTo("saga-types");
              assertThat(c.status()).isEqualTo(Status.DEGRADED);
              assertThat(c.consecutiveFailures()).isZero();
              assertThat(c.details())
                  .containsExactly(
                      Map.entry(BackgroundRelayHealthContributor.STRANDED_SAGA_TYPES, "refund"));
            });
    assertThat(watch.stranded()).containsExactly("refund");
    assertThat(logged(Level.ERROR))
        .singleElement()
        .satisfies(
            e ->
                assertThat(e.getFormattedMessage())
                    .contains("{refund=RUNNING=1}")
                    .contains("no runner delivers their replies, compensates them")
                    .contains("the next start of this application is refused"));

    clock.advance(INTERVAL);
    assertThat(health.overallStatus()).isEqualTo(Status.DEGRADED);
    assertThat(logged(Level.ERROR)).as("logged when the set changes").hasSize(1);

    store.update(
        SagaId.of("r-1"), REFUND, new State(SagaStatus.COMPLETED), SagaStatus.COMPLETED, 1L);
    clock.advance(INTERVAL);
    assertThat(health.overallStatus()).as("cleared by one read").isEqualTo(Status.UP);
    assertThat(watch.stranded()).isEmpty();
    assertThat(health.components().getFirst().details()).isEmpty();
    assertThat(logged(Level.INFO)).hasSize(1);
  }

  /** A read in a lease hand-over gap, followed by one that finds the lease, raises nothing. */
  @Test
  void aLeaseHandOverGapMetByOneRead_raisesNothing() {
    leadership.expireElsewhere(REFUND_LEASE);
    clock.advance(INTERVAL);
    assertThat(health.overallStatus()).isEqualTo(Status.UP);

    leadership.heldElsewhere(REFUND_LEASE);
    clock.advance(INTERVAL);
    assertThat(health.overallStatus()).isEqualTo(Status.UP);
    leadership.expireElsewhere(REFUND_LEASE);
    clock.advance(INTERVAL);
    assertThat(health.overallStatus()).isEqualTo(Status.UP);
    assertThat(logged(Level.ERROR)).isEmpty();
  }

  @Test
  void aFailedReadIsDegraded_loggedOncePerRun_andAReadThatSucceedsClearsIt() {
    failure.set(new IllegalStateException("database unreachable"));
    clock.advance(INTERVAL);
    assertThat(health.overallStatus()).isEqualTo(Status.DEGRADED);
    clock.advance(INTERVAL);
    assertThat(health.overallStatus()).isEqualTo(Status.DEGRADED);
    assertThat(watch.consecutiveFailures()).isEqualTo(2);
    assertThat(logged(Level.WARN)).hasSize(1);

    failure.set(null);
    clock.advance(INTERVAL);
    assertThat(health.overallStatus()).isEqualTo(Status.UP);
    assertThat(watch.consecutiveFailures()).isZero();
  }

  @Test
  void aReadInProgressIsNotWaitedFor() throws Exception {
    var entered = new java.util.concurrent.CountDownLatch(1);
    var release = new java.util.concurrent.CountDownLatch(1);
    SagaTypeWatch slow =
        new SagaTypeWatch(
            () -> {
              entered.countDown();
              try {
                release.await();
              } catch (InterruptedException _) {
                Thread.currentThread().interrupt();
              }
              return Map.of("refund", "RUNNING=1; saga dead letters: 0");
            },
            clock,
            INTERVAL);
    clock.advance(INTERVAL);
    Thread reader = Thread.ofVirtual().start(slow::refreshIfDue);
    entered.await();

    slow.refreshIfDue();
    assertThat(slow.stranded()).as("the latest result, while the read runs").isEmpty();

    release.countDown();
    reader.join();
    clock.advance(INTERVAL);
    slow.refreshIfDue();
    assertThat(slow.stranded()).as("found by two reads in a row").containsExactly("refund");
  }

  /** A lock on the saga table, or a connection whose peer is gone: a probe is not held by it. */
  @Test
  void aReadThatDoesNotAnswerIsLeftBehindAndReportedAsFailed_andItsLateAnswerCounts()
      throws Exception {
    var release = new java.util.concurrent.CountDownLatch(1);
    var answering = new java.util.concurrent.atomic.AtomicBoolean();
    var watch =
        new SagaTypeWatch(
            () -> {
              if (!answering.get()) {
                awaitUninterruptibly(release);
              }
              return Map.of("refund", "RUNNING=1; saga dead letters: 0");
            },
            clock,
            INTERVAL,
            new HealthReads(Duration.ofMillis(100), Duration.ZERO));
    var health = new BackgroundRelayHealthContributor();
    health.registerSagaTypeWatch(watch);
    clock.advance(INTERVAL);

    assertThat(health.overallStatus()).isEqualTo(Status.DEGRADED);
    assertThat(watch.consecutiveFailures()).isEqualTo(1);
    assertThat(logged(Level.WARN)).hasSize(1);
    assertThat(health.overallStatus()).as("not read again before the interval").isNotNull();
    assertThat(watch.consecutiveFailures()).isEqualTo(1);

    release.countDown();
    org.awaitility.Awaitility.await()
        .atMost(Duration.ofSeconds(10))
        .until(() -> watch.consecutiveFailures() == 0);
    assertThat(watch.stranded()).as("found by one read").isEmpty();
    answering.set(true);
    clock.advance(INTERVAL);
    watch.refreshIfDue();
    assertThat(watch.stranded()).containsExactly("refund");
  }

  /** The answer of a read that a later one has overtaken is older than what is known. */
  @Test
  void aStuckReadHoldsUpNoLaterRead_andItsAnswerIsDropped() throws Exception {
    var release = new java.util.concurrent.CountDownLatch(1);
    var left = new java.util.concurrent.CountDownLatch(1);
    var number = new AtomicInteger();
    var watch =
        new SagaTypeWatch(
            () -> {
              if (number.incrementAndGet() > 1) {
                throw new IllegalStateException("database unreachable");
              }
              awaitUninterruptibly(release);
              left.countDown();
              return Map.of();
            },
            clock,
            INTERVAL,
            new HealthReads(Duration.ofMillis(500), Duration.ZERO));
    clock.advance(INTERVAL);
    watch.refreshIfDue();
    assertThat(watch.consecutiveFailures()).isEqualTo(1);

    clock.advance(INTERVAL);
    watch.refreshIfDue();
    assertThat(number).as("the second read ran beside the stuck one").hasValue(2);
    assertThat(watch.consecutiveFailures()).isEqualTo(2);

    release.countDown();
    left.await();
    Thread.sleep(100);
    assertThat(watch.consecutiveFailures()).isEqualTo(2);
  }

  private static void awaitUninterruptibly(java.util.concurrent.CountDownLatch latch) {
    boolean interrupted = false;
    while (true) {
      try {
        latch.await();
        break;
      } catch (InterruptedException _) {
        interrupted = true;
      }
    }
    if (interrupted) {
      Thread.currentThread().interrupt();
    }
  }
}
