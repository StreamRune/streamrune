package org.streamrune.runtime;

import static org.assertj.core.api.Assertions.assertThat;
import static org.streamrune.runtime.SagaTimeoutRunnerFollowerTest.statusOf;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.slf4j.LoggerFactory;
import org.streamrune.core.StreamRuneMetrics;
import org.streamrune.core.saga.SagaStatus;
import org.streamrune.core.subscription.SubscriptionLeadership;
import org.streamrune.runtime.BackgroundRelayHealthContributor.Status;
import org.streamrune.runtime.SagaStepLockFixture.Opened;
import org.streamrune.runtime.SagaStepLockFixture.State;

/**
 * A compensation-retry sweeper built from a saga runner that carries a lease follows that lease
 * instead of taking a lease of its own; a sweeper of a runner without one keeps its own lease.
 */
class SagaCompensationRetrySweeperFollowerTest {

  private static final String LEASE = "saga:" + SagaStepLockFixture.TYPE.value();
  private static final String OWN_LEASE =
      "saga-compensation-retry:" + SagaStepLockFixture.TYPE.value();

  private final RecordingLeadership leadership = new RecordingLeadership();
  private final Logger log = (Logger) LoggerFactory.getLogger(SagaCompensationRetrySweeper.class);
  private final ListAppender<ILoggingEvent> appender = new ListAppender<>();
  private Level levelBefore;

  @BeforeEach
  void captureTheSweepersLog() {
    levelBefore = log.getLevel();
    log.setLevel(Level.INFO);
    appender.start();
    log.addAppender(appender);
  }

  @AfterEach
  void releaseTheSweepersLog() {
    log.detachAppender(appender);
    log.setLevel(levelBefore);
  }

  @Test
  void aSweeperOfAGatedRunnerFollowsItsLease_andNeverAcquiresOrResigns() {
    leadership.grant(LEASE);
    try (var p = new SagaStepLockFixture(leadership, Duration.ofHours(1))) {
      var store = new CountingSagaStore(p.sagaStore);
      SagaCompensationRetrySweeper<State> sweeper = sweeper(p, store, leadership);

      sweeper.sweepOnce();
      sweeper.close();

      assertThat(store.findCompensatingCalls).isZero();
      assertThat(leadership.tryAcquires(LEASE)).isZero();
      assertThat(leadership.resigns(LEASE)).isZero();
      assertThat(leadership.tryAcquires(OWN_LEASE)).isZero();
      assertThat(leadership.resigns(OWN_LEASE)).isZero();
    }
  }

  /** How the thread of a sweeper ends while it retries a compensation. */
  private enum End {
    A_CLOSE_FROM_INSIDE,
    AN_ERROR,
    AN_INTERRUPT_THAT_IS_NO_STOP
  }

  /** The lease belongs to the subscription, whatever ends the sweeper that follows it. */
  @ParameterizedTest
  @EnumSource(End.class)
  void theFollowedLeaseIsLeftAlone_howeverTheSweepThreadEnds(End end) {
    leadership.grant(LEASE);
    try (var p = new SagaStepLockFixture(leadership, Duration.ZERO)) {
      SubscriptionLease.Anchor anchor = p.runner.lease().anchor();
      assertThat(anchor.lead(Duration.ZERO)).isTrue();
      compensatingRowDue(p);
      p.bus.runOnceBefore(
          SagaStepLockFixture.Release.class,
          () -> {
            switch (end) {
              case A_CLOSE_FROM_INSIDE -> p.sweeper.close();
              case AN_ERROR -> throw new SagaStepLockFixture.ProcessDeath();
              case AN_INTERRUPT_THAT_IS_NO_STOP -> Thread.currentThread().interrupt();
            }
          });

      p.sweeper.start();
      LoopHarness.awaitThat("the sweep thread ends", () -> !p.sweeper.isAlive());
      p.sweeper.close();

      assertThat(p.runner.lease().isLeadingHere()).isTrue();
      assertThat(leadership.resigns(LEASE)).isZero();
      assertThat(leadership.resigns(OWN_LEASE)).isZero();

      p.sweeper.start();
      LoopHarness.awaitThat(
          "a restarted sweeper retries the compensation",
          () -> p.row("1").status() == SagaStatus.COMPENSATED);
      p.sweeper.close();
      assertThat(leadership.resigns(LEASE)).isZero();
      anchor.close();
    }
  }

  @Test
  void aLeadingFollowerReDrives() {
    leadership.grant(LEASE);
    try (var p = new SagaStepLockFixture(leadership, Duration.ZERO)) {
      SubscriptionLease.Anchor anchor = p.runner.lease().anchor();
      assertThat(anchor.lead(Duration.ZERO)).isTrue();
      compensatingRowDue(p);

      p.sweeper.sweepOnce();

      assertThat(p.row("1").status()).isEqualTo(SagaStatus.COMPENSATED);
      assertThat(p.sweeper.leaseUnanchored()).isFalse();
      anchor.close();
    }
  }

  @Test
  void anUngatedRunnerWithLeadership_anchorsItsOwnLease() {
    leadership.grant(OWN_LEASE);
    try (var p = new SagaStepLockFixture()) {
      var store = new CountingSagaStore(p.sagaStore);
      SagaCompensationRetrySweeper<State> sweeper = sweeper(p, store, leadership);

      sweeper.sweepOnce();
      sweeper.sweepOnce();
      sweeper.close();

      assertThat(leadership.tryAcquires(OWN_LEASE)).isEqualTo(2);
      assertThat(leadership.resigns(OWN_LEASE)).isEqualTo(1);
      assertThat(store.findCompensatingCalls).isEqualTo(2);
      assertThat(leadership.tryAcquires(LEASE)).isZero();
      assertThat(sweeper.leaseUnanchored()).isFalse();
    }
  }

  @Test
  void theGaugesAreSampledOnEveryReplica() {
    try (var p = new SagaStepLockFixture(leadership, Duration.ZERO)) {
      SubscriptionLease.Anchor anchor = p.runner.lease().anchor();
      assertThat(anchor.lead(Duration.ZERO)).isFalse();
      List<Long> backlog = new CopyOnWriteArrayList<>();
      var store = new CountingSagaStore(p.sagaStore);
      SagaCompensationRetrySweeper<State> sweeper =
          SagaCompensationRetrySweeper.<State>builder()
              .sagaRunner(p.runner)
              .sagaStore(store)
              .leadership(leadership)
              .clock(p.clock)
              .metrics(
                  new StreamRuneMetrics() {
                    @Override
                    public void recordSagaCompensatingBacklog(String sagaType, long count) {
                      backlog.add(count);
                    }
                  })
              .build();

      sweeper.sweepOnce();
      sweeper.sweepOnce();

      assertThat(backlog).hasSize(2);
      assertThat(store.findCompensatingCalls).isZero();
      anchor.close();
    }
  }

  @Test
  void withinTheGraceItSaysSoOnceAtInfo() {
    try (var p = new SagaStepLockFixture(leadership, Duration.ofHours(1))) {
      p.sweeper.sweepOnce();
      p.sweeper.sweepOnce();

      assertThat(lines(Level.INFO))
          .singleElement()
          .satisfies(
              line ->
                  assertThat(line)
                      .contains(
                          "compensation retries are run by the process that delivers its events"));
      assertThat(lines(Level.WARN)).isEmpty();
      assertThat(p.sweeper.leaseUnanchored()).isFalse();
    }
  }

  @Test
  void aRestartedFollowerWarnsAgain() {
    try (var p = new SagaStepLockFixture(leadership, Duration.ZERO)) {
      for (int starts = 1; starts <= 2; starts++) {
        int expected = starts;
        p.sweeper.start();
        SagaStepLockFixture.awaitUntil(
            "start " + starts + " writes its WARN", () -> lines(Level.WARN).size() == expected);
        p.sweeper.close();
      }
    }
  }

  @Test
  void pastTheGraceWithNoAnchorEver_itWarnsOnce_andItsHealthIsDegraded() {
    try (var p = new SagaStepLockFixture(leadership, Duration.ZERO)) {
      var relay = new BackgroundRelayHealthContributor();
      relay.registerSagaCompensationRetrySweeper(p.sweeper);
      p.sweeper.start();
      try {
        p.sweeper.sweepOnce();
        p.sweeper.sweepOnce();

        // The started sweeper's own thread sweeps too, and whichever sweep comes first past the
        // grace writes the WARN: it may still be writing it when the sweeps above return.
        SagaStepLockFixture.awaitUntil(
            "the WARN about the unanchored lease is written", () -> !lines(Level.WARN).isEmpty());
        p.sweeper.sweepOnce();
        assertThat(lines(Level.WARN))
            .singleElement()
            .satisfies(line -> assertThat(line).contains("has anchored its lease").contains(LEASE));
        assertThat(p.sweeper.leaseUnanchored()).isTrue();
        assertThat(statusOf(relay, "saga-compensation-retry:" + SagaStepLockFixture.TYPE.value()))
            .isEqualTo(Status.DEGRADED);
      } finally {
        p.sweeper.close();
      }
    }
  }

  @Test
  void anAnchorGraceIsRequired() {
    try (var _ = new SagaStepLockFixture()) {
      org.assertj.core.api.Assertions.assertThatThrownBy(
              () -> SagaCompensationRetrySweeper.<State>builder().anchorGrace(null))
          .isInstanceOf(NullPointerException.class)
          .hasMessage("anchorGrace is required");
    }
  }

  @Test
  void twoClosesAtOnceOfALeadingSweeper_logOneLine() {
    leadership.grant(LEASE);
    try (var p = new SagaStepLockFixture(leadership, Duration.ZERO)) {
      SubscriptionLease.Anchor anchor = p.runner.lease().anchor();
      assertThat(anchor.lead(Duration.ZERO)).isTrue();
      compensatingRowDue(p);
      var hold = new LoopHarness.Hold();
      p.bus.runOnceBefore(SagaStepLockFixture.Release.class, hold::stay);
      p.sweeper.start();
      hold.awaitEntered();

      Thread one = Thread.ofPlatform().start(p.sweeper::close);
      LoopHarness.awaitThat("one waits", () -> one.getState() == Thread.State.TIMED_WAITING);
      Thread two = Thread.ofPlatform().start(p.sweeper::close);
      LoopHarness.awaitThat("both wait", () -> two.getState() == Thread.State.WAITING);
      hold.release();
      LoopHarness.awaitEnd(one);
      LoopHarness.awaitEnd(two);

      assertThat(closeLines(Level.INFO)).hasSize(1);
      p.sweeper.start();
      p.sweeper.close();
      assertThat(closeLines(Level.INFO)).as("a new start may say it again").hasSize(2);
      anchor.close();
    }
  }

  @Test
  void closingALeadingSweeper_logsInfoNotWarn() {
    leadership.grant(LEASE);
    try (var p = new SagaStepLockFixture(leadership, Duration.ZERO)) {
      SubscriptionLease.Anchor anchor = p.runner.lease().anchor();
      assertThat(anchor.lead(Duration.ZERO)).isTrue();
      p.sweeper.start();

      p.sweeper.close();

      assertThat(closeLines(Level.INFO))
          .singleElement()
          .satisfies(
              line ->
                  assertThat(line)
                      .contains(SagaStepLockFixture.TYPE.value())
                      .contains("closes while this process leads that saga type")
                      .contains("no replica retries its compensations"));
      assertThat(closeLines(Level.WARN)).isEmpty();
      anchor.close();
    }
  }

  @Test
  void aLeadingSweeperAskedToStopAheadOfItsClose_logsTheInfoOnce() {
    leadership.grant(LEASE);
    try (var p = new SagaStepLockFixture(leadership, Duration.ZERO)) {
      SubscriptionLease.Anchor anchor = p.runner.lease().anchor();
      assertThat(anchor.lead(Duration.ZERO)).isTrue();
      p.sweeper.start();

      p.sweeper.askToStop();
      assertThat(closeLines(Level.INFO)).hasSize(1);
      p.sweeper.close();

      assertThat(closeLines(Level.INFO)).hasSize(1);
      anchor.close();
    }
  }

  @Test
  void closingAStandbySweeper_logsNothing() {
    try (var p = new SagaStepLockFixture(leadership, Duration.ZERO)) {
      SubscriptionLease.Anchor anchor = p.runner.lease().anchor();
      assertThat(anchor.lead(Duration.ZERO)).isFalse();
      p.sweeper.start();

      p.sweeper.close();

      assertThat(closeLines(Level.INFO)).isEmpty();
      assertThat(closeLines(Level.WARN)).isEmpty();
      anchor.close();
    }
  }

  @Test
  void closingASamplingOnlySweeper_doesNotWarn() {
    leadership.grant(LEASE);
    try (var p = new SagaStepLockFixture(leadership, Duration.ZERO)) {
      SubscriptionLease.Anchor anchor = p.runner.lease().anchor();
      assertThat(anchor.lead(Duration.ZERO)).isTrue();
      SagaCompensationRetrySweeper<State> sampling =
          SagaCompensationRetrySweeper.<State>builder()
              .sagaRunner(p.runner)
              .sagaStore(p.sagaStore)
              .leadership(SubscriptionLeadership.NOOP)
              .compensationRetryEnabled(false)
              .clock(p.clock)
              .build();
      sampling.start();

      sampling.close();

      assertThat(closeLines(Level.INFO)).isEmpty();
      assertThat(closeLines(Level.WARN)).isEmpty();
      anchor.close();
    }
  }

  /**
   * A copy of the captured events. A started sweeper logs from its own thread; the appender adds
   * each event while holding its own monitor, so the copy is taken under it.
   */
  private List<ILoggingEvent> events() {
    synchronized (appender) {
      return List.copyOf(appender.list);
    }
  }

  private List<String> closeLines(Level level) {
    return events().stream()
        .filter(e -> e.getLevel() == level)
        .map(ILoggingEvent::getFormattedMessage)
        .filter(m -> m.contains("closes while this process leads"))
        .toList();
  }

  // ---- helpers ----

  /** A saga of order 1 left COMPENSATING by a failed release, due for a re-drive. */
  private static void compensatingRowDue(SagaStepLockFixture p) {
    p.deliver(p.append(new Opened("1")));
    p.release.failure = () -> new IllegalStateException("the release service is down");
    p.timeOut();
    assertThat(p.row("1").status()).isEqualTo(SagaStatus.COMPENSATING);
    p.release.failure = null;
    p.clock.advance(Duration.ofMinutes(5));
  }

  private static SagaCompensationRetrySweeper<State> sweeper(
      SagaStepLockFixture p, CountingSagaStore store, RecordingLeadership leadership) {
    return SagaCompensationRetrySweeper.<State>builder()
        .sagaRunner(p.runner)
        .sagaStore(store)
        .leadership(leadership)
        .clock(p.clock)
        .build();
  }

  private List<String> lines(Level level) {
    return events().stream()
        .filter(e -> e.getLevel() == level)
        .map(ILoggingEvent::getFormattedMessage)
        .filter(m -> m.contains("anchored"))
        .toList();
  }

  /** Counts the sweeps' reads of the compensating population. */
  static final class CountingSagaStore extends ForwardingSagaStore {
    volatile int findCompensatingCalls;

    CountingSagaStore(org.streamrune.core.saga.SagaStore delegate) {
      super(delegate);
    }

    @Override
    public List<CompensatingSaga> findCompensating(
        org.streamrune.core.types.SagaType type, java.time.Instant dueBefore, int limit) {
      findCompensatingCalls++;
      return super.findCompensating(type, dueBefore, limit);
    }
  }
}
