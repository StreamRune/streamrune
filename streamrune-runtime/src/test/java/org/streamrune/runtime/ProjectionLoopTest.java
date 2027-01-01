package org.streamrune.runtime;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.streamrune.core.projection.ProjectionDeliveryMode.AT_LEAST_ONCE_IDEMPOTENT;
import static org.streamrune.runtime.ProjectionPathFailedBatchTest.awaitHalted;
import static org.streamrune.runtime.ProjectionPathReadTest.healthOf;
import static org.streamrune.runtime.ProjectionPathReadTest.oneByOne;
import static org.streamrune.runtime.ProjectionPathStartAndLeaseTest.ops;

import ch.qos.logback.classic.Level;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.streamrune.core.EventDeserializationException;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.EventStore;
import org.streamrune.core.projection.AtomicBatchProcessor;
import org.streamrune.core.projection.Projection;
import org.streamrune.core.projection.ProjectionCommitFencedException;
import org.streamrune.core.projection.ProjectionCommitFencedException.Guard;
import org.streamrune.core.projection.ProjectionErrorStrategy;
import org.streamrune.core.subscription.StartPosition;
import org.streamrune.core.subscription.SubscriptionConfig;
import org.streamrune.core.subscription.SubscriptionHealth;
import org.streamrune.core.subscription.SubscriptionLeadership;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.ProjectionName;
import org.streamrune.core.types.SubscriptionName;
import org.streamrune.runtime.PathHarness.Call;
import org.streamrune.runtime.PathHarness.Delivery;
import org.streamrune.runtime.PathHarness.Op;
import org.streamrune.runtime.jdbc.CheckpointRowHeldException;
import org.streamrune.test.FaultInjectingEventStore;
import org.streamrune.test.FaultSchedule;
import org.streamrune.test.InMemoryOffsetStore;
import org.streamrune.test.ScriptedSubscriptionLeadership;

/**
 * The loop of a continuous projection between its steps: the lease and the stamp when an answer is
 * lost or a view of the lease is stale, the end of a run from every step, and what one run leaves
 * to the next.
 */
class ProjectionLoopTest {

  private static final Duration LIMIT = Duration.ofSeconds(30);

  // ---- the lease and the stamp ------------------------------------------------------------------

  /** The epoch is on the row, and the runner was told that the stamp failed. */
  @ParameterizedTest
  @EnumSource(
      value = Path.class,
      names = {"CATCH_UP", "SCHEDULED"})
  void aStampWhoseAnswerIsLost_isRepeatedAndProcessingGoesOn(Path path) throws Exception {
    try (var harness = new PathHarness(path).leased().firesOnce()) {
      harness.onStamp(
          epoch -> {
            if (harness.allCalls(Op.STAMP).size() == 1) {
              harness.stampTheRow(epoch);
              throw new IllegalStateException("the answer is lost");
            }
          });
      harness.startWith(2);
      harness.awaitCheckpoint(2);

      assertThat(harness.allCalls(Op.STAMP)).extracting(Call::epoch).containsExactly(1L, 1L);
      assertThat(harness.applied()).isEqualTo(Map.of(1L, 1, 2L, 1));
      assertThat(harness.lastError()).isNull();
    }
  }

  /** A batch of the leader before holds the row, and moves the checkpoint when it commits. */
  @Test
  void aStampThatWaitsForABatchOfTheLeaderBefore_isFollowedByAReadBehindThatBatch()
      throws Exception {
    try (var harness = oneByOne(Path.CATCH_UP).leased()) {
      harness.onStamp(
          epoch -> {
            int stamps = harness.allCalls(Op.STAMP).size();
            if (stamps <= 2) {
              throw new CheckpointRowHeldException("the row is held", null);
            }
            harness.moveTheCheckpointTo(1);
          });
      harness.startWith(2);
      harness.awaitCheckpoint(2);

      assertThat(harness.deliveries()).extracting(Delivery::offsets).containsExactly(List.of(2L));
      assertThat(ops(harness.calls(Op.TRY_ACQUIRE, Op.STAMP, Op.COMMIT)))
          .containsExactly(Op.TRY_ACQUIRE, Op.STAMP, Op.STAMP, Op.STAMP, Op.COMMIT);
    }
  }

  /**
   * A leader that was superseded while its own view of the lease still says that it leads: it must
   * neither stamp on that view, which would end it in ERROR on the newer epoch, nor process.
   */
  @Test
  void aLeaderWhoseCommitIsFenced_standsBy_untilTheStoreGivesItTheLease() throws Exception {
    var leadership = new StaleView();
    try (var harness = new PathHarness(Path.CATCH_UP).leased()) {
      leadership.follow(harness.leadership);
      harness.continuous(builder -> builder.leadership(leadership));
      harness.onCommit(
          (commit, store) -> {
            if (commit.number() == 1) {
              leadership.takenByAnother = true;
              throw new ProjectionCommitFencedException(Guard.EPOCH_FENCE, "scripted");
            }
            store.run();
          });
      harness.startWith(2);
      harness.awaitThat("three refusals", () -> leadership.refusals.get() >= 3);

      assertThat(harness.state()).isEqualTo("STANDBY");
      assertThat(harness.allCalls(Op.STAMP)).hasSize(1);
      assertThat(harness.allCalls(Op.COMMIT)).hasSize(1);

      leadership.takenByAnother = false;
      harness.awaitCheckpoint(2);
      // The same epoch came back, and is stamped again after the gap.
      assertThat(harness.allCalls(Op.STAMP)).extracting(Call::epoch).containsExactly(1L, 1L);
    }
  }

  /** Shows the lease it was given for good, whatever became of it. */
  static final class StaleView implements SubscriptionLeadership {
    private SubscriptionLeadership leases;
    volatile boolean takenByAnother;
    final AtomicInteger refusals = new AtomicInteger();

    void follow(SubscriptionLeadership leases) {
      this.leases = leases;
    }

    @Override
    public Optional<Lease> tryAcquire(SubscriptionName name) {
      if (takenByAnother) {
        refusals.incrementAndGet();
        return Optional.empty();
      }
      return leases.tryAcquire(name);
    }

    @Override
    public Optional<Lease> current(SubscriptionName name) {
      return leases.current(name);
    }

    @Override
    public void resign(SubscriptionName name) {
      leases.resign(name);
    }

    @Override
    public void close() {
      leases.close();
    }
  }

  /** The first rejection is waited out as a leader, and the wait ends with the lease. */
  @Test
  void theWaitAfterARejection_endsWhenTheLeaseIsLost() throws Exception {
    try (var harness = new PathHarness(Path.CATCH_UP).leased().backoff(Duration.ofHours(1))) {
      harness.onCommit(
          (commit, store) -> {
            if (commit.number() == 1) {
              throw new ProjectionCommitFencedException(Guard.OVERLAP, "scripted");
            }
            store.run();
          });
      harness.startWith(2);
      // The look at the lease before the batch, the one of its commit, and the first of the wait.
      harness.awaitThat("the wait", () -> harness.allCalls(Op.LEASE_CHECK).size() >= 4);
      assertThat(harness.state()).isEqualTo("CATCHING_UP");
      assertThat(harness.allCalls(Op.COMMIT)).hasSize(1);

      harness.leadership.revoke();
      harness.awaitThat("standing by", () -> harness.state().equals("STANDBY"));
      harness.leadership.grant();
      harness.awaitCheckpoint(2);
      assertThat(harness.allCalls(Op.COMMIT)).extracting(Call::epoch).containsExactly(1L, 2L);
    }
  }

  // ---- the end of a run -------------------------------------------------------------------------

  /** The steps of a catch-up that call a collaborator. */
  private enum Step {
    STATED_START,
    REQUEST_FOR_THE_LEASE,
    LOOK_AT_THE_LEASE,
    CHECKPOINT,
    PAGE,
    ADVANCE
  }

  @ParameterizedTest
  @EnumSource(Step.class)
  void anErrorAtAStep_endsTheRunAsItself_andTheNextRunStartsOver(Step step) throws Exception {
    var error = new NoClassDefFoundError("an optional class");
    var once = new AtomicBoolean(true);
    Runnable fail =
        () -> {
          if (once.getAndSet(false)) {
            throw error;
          }
        };
    try (var harness = new PathHarness(Path.CATCH_UP).leased()) {
      switch (step) {
        case STATED_START -> {
          harness.startAt(StartPosition.BEGINNING);
          failOnce(harness.offsetFaults, "beginAt", fail);
        }
        case REQUEST_FOR_THE_LEASE, LOOK_AT_THE_LEASE ->
            harness.continuous(
                builder -> builder.leadership(failing(harness.leadership, step, fail)));
        case CHECKPOINT -> failOnce(harness.offsetFaults, "getLastOffset", fail);
        case PAGE -> harness.onRead((after, atMost) -> fail.run());
        case ADVANCE -> {
          harness.strategy(ProjectionErrorStrategy.SKIP);
          harness.onBatch(
              delivery -> {
                if (delivery.number() == 1) {
                  throw new IllegalStateException("a bug");
                }
              });
          harness.onCommit(
              (commit, store) -> {
                if (commit.isAdvance()) {
                  fail.run();
                }
                store.run();
              });
        }
      }
      harness.startWith(2);

      assertThat(awaitHalted(harness)).isSameAs(error);
      assertThat(harness.lastError()).isEqualTo("an optional class");
      // Who takes the lease over finds the end of this run in its state.
      assertThat(harness.allCalls(Op.RESIGN)).extracting(Call::state).containsExactly("ERROR");
      assertThat(harness.checkpoint()).isZero();

      harness.start();
      harness.awaitCheckpoint(2);
      assertThat(harness.applied()).isEqualTo(Map.of(1L, 1, 2L, 1));
    }
  }

  /** The class of an application may do that; its name is then the reason of the end. */
  @Test
  void anErrorWhoseGetMessageThrows_endsTheRunAsItself() throws Exception {
    class Broken extends Error {
      @Override
      public String getMessage() {
        throw new IllegalArgumentException("no message");
      }
    }
    var error = new Broken();
    try (var harness = new PathHarness(Path.CATCH_UP)) {
      var thrown = new AtomicReference<Throwable>();
      Projection projection =
          batch -> {
            throw error;
          };
      harness.append(1);
      try (var runner = builder(harness.events, new InMemoryOffsetStore()).build()) {
        assertThat(runCatching(runner, harness.name, projection, thrown).join(LIMIT)).isTrue();

        assertThat(thrown.get() == error).as("the projection's own error").isTrue();
        assertThat(runner.state()).isEqualTo(ProjectionState.ERROR);
        assertThat(runner.lastError()).isEqualTo(Broken.class.getName());
      }
    }
  }

  /** Nobody else waits for the thread of such a runner: the line is all an operator gets. */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void anErrorWhoseGetMessageThrows_isLoggedByItsClassName(boolean scheduled) throws Exception {
    class Broken extends Error {
      @Override
      public String getMessage() {
        throw new IllegalArgumentException("no message");
      }
    }
    var name = ProjectionName.of("broken");
    Projection projection =
        batch -> {
          throw new Broken();
        };
    try (var harness = new PathHarness(Path.POLLING);
        var log =
            new CapturedLog(
                scheduled ? ScheduledProjectionRunner.class : MultiProjectionRunner.class)) {
      harness.append(1);
      var multi =
          MultiProjectionRunner.builder()
              .eventStore(harness.events)
              .offsetStore(new InMemoryOffsetStore())
              .atomicProcessor(AtomicBatchProcessor.nonAtomicAtLeastOnce())
              .register(name, projection, AT_LEAST_ONCE_IDEMPOTENT)
              .build();
      var cron =
          ScheduledProjectionRunner.builder()
              .eventStore(harness.events)
              .offsetStore(new InMemoryOffsetStore())
              .atomicProcessor(AtomicBatchProcessor.nonAtomicAtLeastOnce())
              .register(name, projection, "* * * * * *", AT_LEAST_ONCE_IDEMPOTENT)
              .build();
      try {
        if (scheduled) {
          cron.start();
        } else {
          multi.start();
        }
        harness.awaitThat(
            "the line", () -> log.events().stream().anyMatch(e -> e.getLevel() == Level.ERROR));

        var line = log.events().getLast();
        assertThat(line.getThrowableProxy().getMessage()).isEqualTo(Broken.class.getName());
        assertThat(line.getThrowableProxy().getStackTraceElementProxyArray()).isNotEmpty();
      } finally {
        multi.stop();
        cron.stop();
      }
    }
  }

  private static void failOnce(FaultSchedule faults, String method, Runnable fail) {
    faults
        .throwing(
            () -> {
              fail.run();
              return new IllegalStateException("not reached");
            })
        .failOnce(method);
  }

  private static SubscriptionLeadership failing(
      SubscriptionLeadership leases, Step step, Runnable fail) {
    return new SubscriptionLeadership() {
      @Override
      public Optional<Lease> tryAcquire(SubscriptionName name) {
        if (step == Step.REQUEST_FOR_THE_LEASE) {
          fail.run();
        }
        return leases.tryAcquire(name);
      }

      @Override
      public Optional<Lease> current(SubscriptionName name) {
        if (step == Step.LOOK_AT_THE_LEASE) {
          fail.run();
        }
        return leases.current(name);
      }

      @Override
      public void resign(SubscriptionName name) {
        leases.resign(name);
      }

      @Override
      public void close() {
        leases.close();
      }
    };
  }

  /** The thread that would have to end cannot wait for itself. */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  @Timeout(20)
  void aCloseFromTheProjection_orFromTheErrorHandler_endsTheRunAfterTheBatch(boolean fromHandler)
      throws Exception {
    var runner = new AtomicReference<ContinuousProjectionRunner>();
    var handled = new AtomicInteger();
    var offsets = new InMemoryOffsetStore();
    Projection projection =
        batch -> {
          handled.incrementAndGet();
          if (fromHandler) {
            throw new IllegalStateException("a bug");
          }
          runner.get().close();
        };
    try (var harness = new PathHarness(Path.CATCH_UP)) {
      harness.append(2);
      runner.set(
          builder(harness.events, offsets)
              .batchSize(1)
              .errorStrategy(ProjectionErrorStrategy.SKIP)
              .errorHandler(failure -> runner.get().close())
              .build());

      runner.get().run(harness.name, projection, AT_LEAST_ONCE_IDEMPOTENT);

      assertThat(runner.get().state()).isEqualTo(ProjectionState.STOPPED);
      assertThat(handled).hasValue(1);
      // The batch that was applied is committed, and the one that failed is not skipped.
      assertThat(offsets.getLastOffset(harness.name).value()).isEqualTo(fromHandler ? 0 : 1);
    }
  }

  /** Where the thread that called {@code run} waits when it is interrupted. */
  private enum Waiting {
    FOR_THE_START_TO_BE_RECORDED("STANDBY"),
    FOR_THE_LEASE("STANDBY"),
    AFTER_A_FAILED_READ("CATCHING_UP"),
    LIVE("LIVE");

    private final String state;

    Waiting(String state) {
      this.state = state;
    }
  }

  @ParameterizedTest
  @EnumSource(Waiting.class)
  void anInterruptWithoutAStop_endsTheRun_andSaysSo(Waiting waiting) throws Exception {
    try (var harness =
        new PathHarness(Path.CATCH_UP)
            .leased()
            .backoff(Duration.ofHours(1))
            .pollingInterval(Duration.ofHours(1))) {
      switch (waiting) {
        case FOR_THE_START_TO_BE_RECORDED -> {
          harness.startAt(StartPosition.BEGINNING);
          harness.offsetFaults.failAlways("beginAt");
        }
        case FOR_THE_LEASE -> harness.leadership.deny();
        case AFTER_A_FAILED_READ -> harness.eventFaults.failOnce("readGlobalStream");
        case LIVE -> {
          // Nothing fails: the runner has read everything.
        }
      }
      harness.startWith(1);
      harness.awaitThat("waiting", () -> harness.state().equals(waiting.state));
      if (waiting == Waiting.AFTER_A_FAILED_READ
          || waiting == Waiting.FOR_THE_START_TO_BE_RECORDED) {
        harness.awaitThat("the failure", () -> !harness.messages(Level.ERROR).isEmpty());
      }

      harness.runThread().interrupt();

      assertThat(harness.awaitEnd().thrown()).isNull();
      assertThat(harness.state()).isEqualTo("STOPPED");
      assertThat(harness.allCalls(Op.RESIGN)).hasSize(1);
      assertThat(harness.messages(Level.WARN))
          .singleElement()
          .asString()
          .contains("its thread was interrupted");
    }
  }

  /** It does not wait for the next wait: the rest of the page is left to the next start. */
  @Test
  void anInterruptDuringABatch_endsTheRunAfterThatBatch() throws Exception {
    try (var harness = new PathHarness(Path.CATCH_UP).sizes(10, 1)) {
      harness.onBatch(
          delivery -> {
            if (delivery.number() == 2) {
              Thread.currentThread().interrupt();
            }
          });
      harness.startWith(5);

      assertThat(harness.awaitEnd().thrown()).isNull();
      assertThat(harness.state()).isEqualTo("STOPPED");
      assertThat(harness.checkpoint()).isEqualTo(2);
      assertThat(harness.deliveries()).hasSize(2);
      assertThat(harness.messages(Level.WARN))
          .singleElement()
          .asString()
          .contains("its thread was interrupted");
    }
  }

  /** As above, between two pages. */
  @Test
  void anInterruptDuringTheLastBatchOfAPage_leavesTheNextPageUnread() throws Exception {
    try (var harness = new PathHarness(Path.CATCH_UP).sizes(1, 1)) {
      harness.onBatch(
          delivery -> {
            if (delivery.number() == 2) {
              Thread.currentThread().interrupt();
            }
          });
      harness.startWith(5);

      assertThat(harness.awaitEnd().thrown()).isNull();
      assertThat(harness.checkpoint()).isEqualTo(2);
      assertThat(harness.allCalls(Op.READ_PAGE)).hasSize(2);
    }
  }

  @Test
  @Timeout(20)
  void anErrorOfTheResign_leavesARunnerThatStarted_andCanStartAgain() throws Exception {
    var error = new NoClassDefFoundError("an optional class");
    var once = new AtomicBoolean(true);
    var leases =
        new ScriptedSubscriptionLeadership() {
          @Override
          public void resign(SubscriptionName name) {
            super.resign(name);
            if (once.getAndSet(false)) {
              throw error;
            }
          }
        };
    leases.grant();
    var offsets = new InMemoryOffsetStore();
    try (var harness = new PathHarness(Path.CATCH_UP);
        var runner =
            builder(harness.events, offsets)
                .atomicProcessor(TestFencingProcessor.fencingClaimOnly())
                .leadership(leases)
                .build()) {
      var thrown = new AtomicReference<Throwable>();
      Thread first = runCatching(runner, harness.name, batch -> {}, thrown);
      await().atMost(LIMIT).until(() -> runner.state() == ProjectionState.LIVE);
      runner.close();
      assertThat(first.join(LIMIT)).isTrue();
      assertThat(thrown).hasValue(error);
      assertThat(runner.state()).isEqualTo(ProjectionState.STOPPED);
      assertThat(runner.lastError()).isNull();

      runCatching(runner, harness.name, batch -> {}, thrown);
      await().atMost(LIMIT).until(() -> runner.state() == ProjectionState.LIVE);
    }
  }

  // ---- from one run to the next -----------------------------------------------------------------

  /** The first run ends on a page that cannot be read; the same runner is started again. */
  @Test
  void theNextRunOfARunner_beginsWithoutTheStateOfOneThatFailed() throws Exception {
    var unreadable = new AtomicBoolean(true);
    try (var harness = new PathHarness(Path.CATCH_UP)) {
      harness.append(1);
      var offsets = new InMemoryOffsetStore();
      var health = new SubscriptionHealthContributor(harness.events, offsets);
      var events =
          new FaultInjectingEventStore(harness.events, FaultSchedule.none()) {
            @Override
            public List<EventEnvelope> readGlobalStream(GlobalOffset after, int atMost) {
              if (unreadable.get()) {
                throw new EventDeserializationException(
                    "no such field", new IllegalStateException());
              }
              return super.readGlobalStream(after, atMost);
            }
          };
      var handed = new CountDownLatch(1);
      var release = new CountDownLatch(1);
      Projection holding =
          batch -> {
            handed.countDown();
            ProjectionPathFailedBatchTest.awaitUninterrupted(release);
          };
      try (var runner = builder(events, offsets).healthContributor(health).build()) {
        var thrown = new AtomicReference<Throwable>();
        Thread first = runCatching(runner, harness.name, batch -> {}, thrown);
        assertThat(first.join(LIMIT)).isTrue();
        assertThat(thrown.get()).isInstanceOf(ProjectionReadPoisonException.class);
        assertThat(runner.state()).isEqualTo(ProjectionState.ERROR);
        assertThat(health.health().getFirst().errorCount()).isPositive();

        unreadable.set(false);
        runCatching(runner, harness.name, holding, thrown);
        assertThat(handed.await(10, TimeUnit.SECONDS)).isTrue();
        assertThat(runner.state()).isEqualTo(ProjectionState.CATCHING_UP);
        assertThat(runner.lastError()).isNull();
        assertThat(health.health().getFirst().errorCount()).isZero();
        assertThat(health.overallStatus()).isNotEqualTo(SubscriptionHealth.Status.DOWN);
        release.countDown();
        await().atMost(LIMIT).until(() -> offsets.getLastOffset(harness.name).value() == 1);
      }
    }
  }

  // ---- the end of a failure ---------------------------------------------------------------------

  /** A failed read between two failed tries of a batch: one line, once the batch went through. */
  @Test
  void aBatchThatGoesThroughAfterFailures_isOneRecovery() throws Exception {
    try (var harness = new PathHarness(Path.CATCH_UP).bound(5)) {
      harness.onBatch(
          delivery -> {
            if (delivery.number() == 1) {
              harness.eventFaults.failOnce("readGlobalStream");
            }
            if (delivery.number() <= 2) {
              throw new IllegalStateException("a bug");
            }
          });
      harness.startWith(1);
      harness.awaitThat("live", () -> harness.state().equals("LIVE"));

      assertThat(harness.messages(Level.INFO))
          .filteredOn(line -> line.contains("recovered"))
          .singleElement()
          .asString()
          .contains("recovered after 3 consecutive failure(s)");
      assertThat(healthOf(harness).errorCount()).isZero();
    }
  }

  /** Four reads fail, one goes through and its batch fails, and one more read fails: 5 in all. */
  @ParameterizedTest
  @EnumSource(
      value = Path.class,
      names = {"CATCH_UP", "SCHEDULED"})
  void aPageThatWasRead_endsTheCountOfTheUnreadableOnes(Path path) throws Exception {
    var reads = new AtomicInteger();
    try (var harness = new PathHarness(path)) {
      harness.onRead(
          (after, atMost) -> {
            int read = reads.incrementAndGet();
            if (read <= 4 || read == 6) {
              throw new EventDeserializationException("no such field", new IllegalStateException());
            }
          });
      harness.onBatch(
          delivery -> {
            if (delivery.number() == 1) {
              throw new IllegalStateException("a bug");
            }
          });
      harness.startWith(1);
      harness.awaitThat(
          "applied, or halted", () -> harness.checkpoint() == 1 || harness.state().equals("ERROR"));

      assertThat(harness.checkpoint()).isEqualTo(1);
      // The loop clears the error right after the commit that moves the checkpoint.
      harness.awaitThat("no error", () -> harness.lastError() == null);
    }
  }

  /** A stop in the wait after a failure is no sign that the failure is over. */
  @Test
  void aStopAfterAFailedBatch_isNoRecovery() throws Exception {
    try (var harness = new PathHarness(Path.CATCH_UP).backoff(Duration.ofHours(1))) {
      harness.onBatch(
          delivery -> {
            throw new IllegalStateException("a bug");
          });
      harness.startWith(1);
      harness.awaitThat("the failure", () -> !harness.messages(Level.WARN).isEmpty());

      harness.stop();

      assertThat(harness.awaitEnd().thrown()).isNull();
      assertThat(harness.messages(Level.INFO)).noneMatch(line -> line.contains("recovered"));
    }
  }

  // ---- fixtures ---------------------------------------------------------------------------------

  private static ContinuousProjectionRunner.Builder builder(
      EventStore events, InMemoryOffsetStore offsets) {
    return ContinuousProjectionRunner.builder()
        .eventStore(events)
        .offsetStore(offsets)
        .atomicProcessor(AtomicBatchProcessor.nonAtomicAtLeastOnce())
        .readRetryBackoff(Duration.ofMillis(1), Duration.ofMillis(1))
        .subscriptionConfig(new SubscriptionConfig(false, Duration.ofMillis(20), Duration.ZERO));
  }

  private static Thread runCatching(
      ContinuousProjectionRunner runner,
      ProjectionName name,
      Projection projection,
      AtomicReference<Throwable> thrown) {
    return Thread.ofVirtual()
        .start(
            () -> {
              try {
                runner.run(name, projection, AT_LEAST_ONCE_IDEMPOTENT);
              } catch (Throwable t) {
                thrown.set(t);
              }
            });
  }
}
