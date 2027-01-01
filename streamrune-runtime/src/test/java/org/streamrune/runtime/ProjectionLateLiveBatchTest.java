package org.streamrune.runtime;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.awaitility.Awaitility.await;
import static org.streamrune.core.projection.ProjectionDeliveryMode.AT_LEAST_ONCE_IDEMPOTENT;

import ch.qos.logback.classic.Level;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.streamrune.core.DomainEvent;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.EventMetadata;
import org.streamrune.core.IdGenerator;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.projection.AtomicBatchProcessor;
import org.streamrune.core.projection.OffsetStore;
import org.streamrune.core.projection.Projection;
import org.streamrune.core.projection.ProjectionCommitFencedException;
import org.streamrune.core.projection.ProjectionErrorStrategy;
import org.streamrune.core.subscription.EventListener;
import org.streamrune.core.subscription.EventSubscription;
import org.streamrune.core.subscription.SubscriptionConfig;
import org.streamrune.core.subscription.SubscriptionLeadership;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.CorrelationId;
import org.streamrune.core.types.EventType;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.ProjectionName;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.SubscriptionName;
import org.streamrune.core.types.Version;
import org.streamrune.runtime.jdbc.CheckpointRowHeldException;
import org.streamrune.test.FaultInjectingOffsetStore;
import org.streamrune.test.InMemoryEventStore;
import org.streamrune.test.InMemoryOffsetStore;
import org.streamrune.test.InMemoryProjectionDeadLetterStore;
import org.streamrune.test.ScriptedSubscriptionLeadership;

/**
 * A live batch that outlasts the {@code close()} of its run belongs to the projection it was
 * delivered for, also when the same runner already runs another one. Projection {@code a} has
 * processed events 1 to 5 and holds event 6 while projection {@code b} starts and is held in event
 * 1; then the batch of {@code a} ends. Whatever it ends in, it gives nothing up, because its own
 * run was stopped, and it does not halt the run of {@code b}. The same holds within one run, when
 * the batch outlasts the lease it began under.
 */
class ProjectionLateLiveBatchTest {

  private static final Duration PATIENCE = Duration.ofSeconds(10);
  private static final ProjectionName A = ProjectionName.of("a");
  private static final ProjectionName B = ProjectionName.of("b");
  private static final StreamId STREAM =
      StreamId.of(AggregateType.of("stream"), AggregateId.of("one"));

  record Happened(String what) implements DomainEvent {}

  private final InMemoryEventStore events =
      new InMemoryEventStore(
          SimpleEventTypeRegistry.builder().registerEvent(Happened.class).build());
  private final InMemoryOffsetStore offsets = new InMemoryOffsetStore();
  private final InMemoryProjectionDeadLetterStore deadLetters =
      new InMemoryProjectionDeadLetterStore();
  private final CountDownLatch bStarted = new CountDownLatch(1);
  private final CountDownLatch bMayGoOn = new CountDownLatch(1);
  private final CountDownLatch aHoldsEvent6 = new CountDownLatch(1);
  private final CountDownLatch aMayGoOn = new CountDownLatch(1);
  private final CountDownLatch aEnded = new CountDownLatch(1);
  private final List<Long> handledByB = new CopyOnWriteArrayList<>();
  private ContinuousProjectionRunner runner;

  private final Projection b =
      batch -> {
        long offset = batch.getLast().globalOffset().value();
        if (offset == 1) {
          bStarted.countDown();
          holdThroughInterrupts(bMayGoOn);
        }
        handledByB.add(offset);
      };

  @BeforeEach
  void storeFiveEvents() {
    for (int version = 1; version <= 5; version++) {
      append(version);
    }
  }

  @AfterEach
  void releaseEverything() {
    aMayGoOn.countDown();
    bMayGoOn.countDown();
    runner.close();
  }

  @ParameterizedTest
  @EnumSource(
      value = ProjectionErrorStrategy.class,
      names = {"SKIP", "DLQ"})
  void aLateBatchThatFails_isNotGivenUp_whileAnotherRunGoesOn(ProjectionErrorStrategy strategy)
      throws Exception {
    runner =
        runner(strategy, AtomicBatchProcessor.nonAtomicAtLeastOnce(), this::closingWithoutAJoin);
    Projection a =
        batch -> {
          if (batch.getLast().globalOffset().value() == 6) {
            aHoldsEvent6.countDown();
            holdThroughInterrupts(aMayGoOn);
            throw new IllegalArgumentException("poison");
          }
        };
    Thread runOfA = run(A, a);
    awaitLive();
    append(6);
    assertThat(aHoldsEvent6.await(10, SECONDS)).isTrue();
    closeAndStartB(runOfA);

    aMayGoOn.countDown();
    assertThat(aEnded.await(10, SECONDS)).isTrue();

    assertThat(offsets.getLastOffset(A)).isEqualTo(GlobalOffset.of(5));
    assertThat(deadLetters.all()).isEmpty();
    assertThat(offsets.getLastOffset(B)).isEqualTo(GlobalOffset.initial());
    bHandlesEveryEvent();
  }

  /**
   * The run is stopped while the failure of a live batch is being settled, here in the message of
   * the exception. The batch is neither skipped nor dead-lettered: the next run reads it again.
   */
  @ParameterizedTest
  @EnumSource(
      value = ProjectionErrorStrategy.class,
      names = {"SKIP", "DLQ"})
  void oldDecisionCannotMoveTheCheckpointAfterClose(ProjectionErrorStrategy strategy)
      throws Exception {
    var listener = new AtomicReference<EventListener>();
    runner =
        runner(
            strategy,
            AtomicBatchProcessor.nonAtomicAtLeastOnce(),
            keepingTheFirstListener(listener));
    Thread first =
        run(
            A,
            batch -> {
              if (batch.getLast().globalOffset().value() == 6) {
                throw new IllegalArgumentException("poison") {
                  @Override
                  public String getMessage() {
                    aHoldsEvent6.countDown();
                    holdThroughInterrupts(aMayGoOn);
                    return super.getMessage();
                  }
                };
              }
            });
    awaitLive(listener);
    append(6);
    Thread delivery =
        Thread.ofVirtual()
            .start(
                () -> {
                  try {
                    listener.get().onEvents(event6());
                  } catch (RuntimeException abandoned) {
                  }
                });
    assertThat(aHoldsEvent6.await(10, SECONDS)).isTrue();
    runner.close();
    assertThat(first.join(PATIENCE)).isTrue();
    assertThat(offsets.getLastOffset(A)).isEqualTo(GlobalOffset.of(5));
    aMayGoOn.countDown();
    assertThat(delivery.join(PATIENCE)).isTrue();
    var beforeRestart = offsets.getLastOffset(A);
    var replayed = new CopyOnWriteArrayList<Long>();
    run(A, batch -> batch.forEach(e -> replayed.add(e.globalOffset().value())));
    awaitLive();
    assertThat(replayed).containsExactly(6L);
    assertThat(beforeRestart).isEqualTo(GlobalOffset.of(5));
    assertThat(deadLetters.all()).isEmpty();
  }

  @ParameterizedTest
  @EnumSource(
      value = ProjectionErrorStrategy.class,
      names = {"SKIP", "DLQ"})
  void aRunThatEndsWhileTheDeliveredListIsRead_movesNoCheckpoint(ProjectionErrorStrategy strategy)
      throws Exception {
    var listener = new AtomicReference<EventListener>();
    runner =
        runner(
            strategy,
            AtomicBatchProcessor.nonAtomicAtLeastOnce(),
            keepingTheFirstListener(listener));
    Thread first = run(A, ProjectionLateLiveBatchTest::failOnEvent6);
    awaitLive(listener);
    append(6);
    var page = event6();
    var armed = new AtomicBoolean();
    var access = new AtomicBoolean();
    var ready = new CountDownLatch(1);
    // The list of a subscription of the application's own runs code of the application.
    List<EventEnvelope> delivered =
        new java.util.AbstractList<>() {
          @Override
          public int size() {
            return page.size();
          }

          @Override
          public EventEnvelope get(int index) {
            if (armed.get() && access.compareAndSet(false, true)) {
              ready.countDown();
              holdThroughInterrupts(aMayGoOn);
            }
            return page.get(index);
          }
        };
    String line =
        strategy == ProjectionErrorStrategy.SKIP
            ? "skipping batch"
            : "written to dead letter store";
    try (var _ = OnLogLine.containing(line, () -> armed.set(true))) {
      Thread delivery =
          Thread.ofVirtual()
              .start(
                  () -> {
                    try {
                      listener.get().onEvents(delivered);
                    } catch (RuntimeException abandoned) {
                    } finally {
                      ready.countDown();
                    }
                  });
      assertThat(ready.await(10, SECONDS)).isTrue();
      assertThat(armed).isTrue();
      runner.close();
      assertThat(first.join(PATIENCE)).isTrue();
      long atClose = offsets.getLastOffset(A).value();
      aMayGoOn.countDown();
      assertThat(delivery.join(PATIENCE)).isTrue();
      long beforeRestart = offsets.getLastOffset(A).value();
      var replayed = new CopyOnWriteArrayList<Long>();
      run(A, batch -> batch.forEach(e -> replayed.add(e.globalOffset().value())));
      awaitLive();
      // A runner that has read the range before its last look moves on before the close.
      assertThat(atClose).isEqualTo(access.get() ? 5L : 6L);
      assertThat(beforeRestart).isEqualTo(atClose);
      assertThat(replayed).isEqualTo(atClose == 5 ? List.of(6L) : List.of());
    }
  }

  @Test
  void aBatchDeliveredAfterTheClose_isNotApplied_andIsReadOnTheNextStart() throws Exception {
    var listener = new AtomicReference<EventListener>();
    runner =
        runner(
            ProjectionErrorStrategy.HALT,
            AtomicBatchProcessor.nonAtomicAtLeastOnce(),
            keepingTheFirstListener(listener));
    var handled = new CopyOnWriteArrayList<Long>();
    Projection a = batch -> batch.forEach(e -> handled.add(e.globalOffset().value()));
    Thread runOfA = run(A, a);
    awaitLive(listener);
    closeAndStartB(runOfA);
    append(6);

    assertThat(catchThrowable(() -> listener.get().onEvents(event6())))
        .hasMessageContaining("is stopping");

    assertThat(offsets.getLastOffset(A)).isEqualTo(GlobalOffset.of(5));
    assertThat(offsets.getLastOffset(B)).isEqualTo(GlobalOffset.initial());
    bHandlesEveryEvent();
    runner.close();
    await().atMost(PATIENCE).until(() -> runner.state() == ProjectionState.STOPPED);
    run(A, a);
    awaitPosition(A, 6);
    assertThat(handled).containsExactly(1L, 2L, 3L, 4L, 5L, 6L);
  }

  /**
   * The list of the batch is held while the run ends and the same projection begins again under
   * epoch 2. The lease the batch finds then is the one of the new run, and the database would take
   * its commit.
   */
  @Test
  void aBatchHeldBeforeItBegins_doesNotCommitUnderTheLeaseOfTheNextRun() throws Exception {
    List<String> commits = new CopyOnWriteArrayList<>();
    var leadership = ScriptedSubscriptionLeadership.granting();
    var listener = new AtomicReference<EventListener>();
    runner =
        ContinuousProjectionRunner.builder()
            .eventStore(events)
            .offsetStore(offsets)
            .atomicProcessor(recordingCommitsOfEvent6(commits))
            .errorStrategy(ProjectionErrorStrategy.DLQ)
            .deadLetterStore(deadLetters)
            .leadership(leadership)
            .fetchSize(1)
            .batchSize(1)
            .subscriptionFactory(keepingTheFirstListener(listener))
            .build();
    var old = new CopyOnWriteArrayList<Long>();
    Thread first = run(A, batch -> batch.forEach(e -> old.add(e.globalOffset().value())));
    awaitLive(listener);
    append(6);
    var page = event6();
    List<EventEnvelope> delivered =
        new java.util.AbstractList<>() {
          @Override
          public int size() {
            return page.size();
          }

          @Override
          public EventEnvelope get(int index) {
            aHoldsEvent6.countDown();
            holdThroughInterrupts(aMayGoOn);
            return page.get(index);
          }
        };
    var end = new CompletableFuture<Throwable>();
    Thread.ofVirtual()
        .start(() -> end.complete(catchThrowable(() -> listener.get().onEvents(delivered))));
    assertThat(aHoldsEvent6.await(10, SECONDS)).isTrue();
    runner.close();
    assertThat(first.join(PATIENCE)).isTrue();
    leadership.revoke();
    leadership.grant();
    run(A, batch -> batch.forEach(e -> handledByB.add(e.globalOffset().value())));
    assertThat(bStarted.await(10, SECONDS)).isTrue(); // it stamps epoch 2

    aMayGoOn.countDown();
    assertThat(end.get(10, SECONDS)).hasMessageContaining("is stopping");

    assertThat(commits).isEmpty();
    assertThat(old).doesNotContain(6L);
    bMayGoOn.countDown();
    awaitPosition(A, 6);
    assertThat(commits).containsExactly("apply@2");
    assertThat(handledByB).containsExactly(6L);
  }

  /** Whether a rejection repeats is asked of the checkpoint of the projection it was for. */
  @Test
  void theRejectionOfALateBatch_isJudgedByItsOwnCheckpoint() throws Exception {
    AtomicBatchProcessor processor =
        (name, batch, newOffset, epoch, updater, store) -> {
          if (name.equals(A) && newOffset.value() == 6) {
            aHoldsEvent6.countDown();
            holdThroughInterrupts(aMayGoOn);
            throw rejected();
          }
          AtomicBatchProcessor.nonAtomicAtLeastOnce()
              .executeAtomically(name, batch, newOffset, epoch, updater, store);
        };
    List<ProjectionName> asked = new CopyOnWriteArrayList<>();
    var checkpoints =
        new FaultInjectingOffsetStore(offsets) {
          @Override
          public GlobalOffset getLastOffset(ProjectionName name) {
            asked.add(name);
            return super.getLastOffset(name);
          }
        };
    var listener = new AtomicReference<EventListener>();
    runner =
        ContinuousProjectionRunner.builder()
            .eventStore(events)
            .offsetStore(checkpoints)
            .atomicProcessor(processor)
            .errorStrategy(ProjectionErrorStrategy.HALT)
            .fetchSize(1)
            .batchSize(1)
            .subscriptionFactory(keepingTheFirstListener(listener))
            .build();
    Thread runOfA = run(A, batch -> {});
    awaitLive(listener);
    append(6);
    CompletableFuture<Throwable> late = deliverEvent6(listener);
    closeAndStartB(runOfA);
    asked.clear(); // b is held in its first event and asks for nothing

    aMayGoOn.countDown();
    assertThat(late.get(10, SECONDS)).isNotNull();

    assertThat(asked).isNotEmpty().containsOnly(A);
    bIsNotHalted();
    bHandlesEveryEvent();
  }

  @Test
  void aRejectionThatRepeatsInALateBatch_doesNotHaltTheOtherRun() throws Exception {
    var tries = new AtomicInteger();
    AtomicBatchProcessor processor =
        (name, batch, newOffset, epoch, updater, store) -> {
          if (name.equals(A) && newOffset.value() == 6) {
            if (tries.incrementAndGet() == 2) {
              aHoldsEvent6.countDown();
              holdThroughInterrupts(aMayGoOn);
            }
            throw rejected();
          }
          AtomicBatchProcessor.nonAtomicAtLeastOnce()
              .executeAtomically(name, batch, newOffset, epoch, updater, store);
        };
    runner = runner(ProjectionErrorStrategy.HALT, processor, this::closingWithoutAJoin);
    Thread runOfA = run(A, batch -> {});
    awaitLive();
    append(6);
    assertThat(aHoldsEvent6.await(10, SECONDS)).isTrue();
    closeAndStartB(runOfA);

    aMayGoOn.countDown();
    assertThat(aEnded.await(10, SECONDS)).isTrue();

    bIsNotHalted();
    bHandlesEveryEvent();
  }

  @Test
  void aLateBatchThatReachesTheBoundOfItsFailures_doesNotHaltTheOtherRun() throws Exception {
    var listener = new AtomicReference<EventListener>();
    runner = haltingAtTheFirstFailure(listener);
    Thread runOfA = run(A, holdingEvent6(true));
    awaitLive(listener);
    append(6);
    CompletableFuture<Throwable> late = deliverEvent6(listener);
    closeAndStartB(runOfA);

    aMayGoOn.countDown();
    assertThat(late.get(10, SECONDS)).hasMessageContaining("is stopping");

    bIsNotHalted();
    bHandlesEveryEvent();
  }

  @Test
  void aLateBatchThatReachesTheBoundOfItsFailures_leavesAStoppedRunnerStopped() throws Exception {
    var listener = new AtomicReference<EventListener>();
    runner = haltingAtTheFirstFailure(listener);
    Thread runOfA = run(A, holdingEvent6(true));
    awaitLive(listener);
    append(6);
    CompletableFuture<Throwable> late = deliverEvent6(listener);
    runner.close();
    assertThat(runOfA.join(PATIENCE)).isTrue();

    aMayGoOn.countDown();
    assertThat(late.get(10, SECONDS)).hasMessageContaining("is stopping");

    assertThat(runner.state()).isEqualTo(ProjectionState.STOPPED);
    assertThat(runner.lastError()).isNull();
  }

  /**
   * The health entry carries the name of the projection, so the next run of it has the same one.
   */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void aLateBatch_leavesTheHealthEntryOfTheNextRunAlone(boolean fails) throws Exception {
    var health = new SubscriptionHealthContributor(events, offsets);
    var listener = new AtomicReference<EventListener>();
    runner =
        ContinuousProjectionRunner.builder()
            .eventStore(events)
            .offsetStore(offsets)
            .atomicProcessor(AtomicBatchProcessor.nonAtomicAtLeastOnce())
            .errorStrategy(ProjectionErrorStrategy.SKIP)
            .healthContributor(health)
            .fetchSize(1)
            .batchSize(1)
            .subscriptionFactory(keepingTheFirstListener(listener))
            .build();
    Thread first = run(A, holdingEvent6(fails));
    awaitLive(listener);
    append(6);
    CompletableFuture<Throwable> late = deliverEvent6(listener);
    runner.close();
    assertThat(first.join(PATIENCE)).isTrue();
    run(
        A,
        batch -> {
          bStarted.countDown();
          holdThroughInterrupts(bMayGoOn);
        });
    assertThat(bStarted.await(10, SECONDS)).isTrue();
    health.recordError(SubscriptionName.of(A.value())); // an error of the next run

    aMayGoOn.countDown();
    Throwable end = late.get(10, SECONDS);

    assertThat(end == null).isEqualTo(!fails);
    assertThat(health.health()).singleElement().extracting("errorCount").isEqualTo(1);
  }

  /** How a late batch would end the run, if it still could. */
  private enum Halting {
    FAILURE,
    SECOND_REJECTION
  }

  @ParameterizedTest
  @EnumSource(Halting.class)
  void aBatchOfARunThatHasEnded_doesNotSayThatTheProjectionHalted(Halting halting)
      throws Exception {
    var tries = new AtomicInteger();
    AtomicBatchProcessor processor =
        (name, batch, newOffset, epoch, updater, store) -> {
          if (newOffset.value() == 6) {
            if (halting == Halting.FAILURE || tries.incrementAndGet() == 2) {
              aHoldsEvent6.countDown();
              holdThroughInterrupts(aMayGoOn);
            }
            throw halting == Halting.FAILURE ? new IllegalArgumentException("poison") : rejected();
          }
          AtomicBatchProcessor.nonAtomicAtLeastOnce()
              .executeAtomically(name, batch, newOffset, epoch, updater, store);
        };
    var listener = new AtomicReference<EventListener>();
    runner = haltingAtTheFirstFailure(processor, listener);
    Thread runOfA = run(A, batch -> {});
    awaitLive(listener);
    append(6);
    if (halting == Halting.SECOND_REJECTION) {
      assertThat(catchThrowable(() -> listener.get().onEvents(event6()))).isNotNull();
    }
    CompletableFuture<Throwable> late = deliverEvent6(listener);
    runner.close();
    assertThat(runOfA.join(PATIENCE)).isTrue();

    try (var log = new CapturedLog("org.streamrune.runtime", Level.INFO)) {
      aMayGoOn.countDown();
      assertThat(late.get(10, SECONDS)).isNotNull();

      assertThat(linesOfA(log, Level.ERROR)).isEmpty();
      assertThat(linesOfA(log, Level.INFO)).anyMatch(line -> line.contains("is stopping"));
    }
  }

  /** What the batch in flight ends in, once its run has lost the lease and has it again. */
  private enum LateEnd {
    SKIP(ProjectionErrorStrategy.SKIP),
    DEAD_LETTER(ProjectionErrorStrategy.DLQ),
    FAILURE_AT_THE_BOUND(ProjectionErrorStrategy.HALT),
    SECOND_REJECTION(ProjectionErrorStrategy.HALT);

    final ProjectionErrorStrategy strategy;

    LateEnd(ProjectionErrorStrategy strategy) {
      this.strategy = strategy;
    }
  }

  /**
   * Within one run: the batch outlasts the lease it began under, and the same run leads again. It
   * is held in its own try of event 6 when the late one ends.
   */
  @ParameterizedTest
  @EnumSource(LateEnd.class)
  void aBatchHeldWhileTheLeaseIsLostAndTakenAgain_leavesTheRunAndTheCheckpointAlone(LateEnd end)
      throws Exception {
    int lateTry = end == LateEnd.SECOND_REJECTION ? 2 : 1;
    var tries = new AtomicInteger();
    AtomicBatchProcessor processor =
        (name, batch, newOffset, epoch, updater, store) -> {
          if (newOffset.value() == 6 && !batch.isEmpty()) {
            int number = tries.incrementAndGet();
            if (number < lateTry) {
              throw rejected();
            }
            if (number == lateTry) {
              aHoldsEvent6.countDown();
              holdThroughInterrupts(aMayGoOn);
              throw end == LateEnd.SECOND_REJECTION
                  ? rejected()
                  : new IllegalArgumentException("poison");
            }
            bStarted.countDown();
            holdThroughInterrupts(bMayGoOn);
          }
          TestFencingProcessor.fencingClaimOnly()
              .executeAtomically(name, batch, newOffset, epoch, updater, store);
        };
    var leadership = ScriptedSubscriptionLeadership.granting();
    runner =
        ContinuousProjectionRunner.builder()
            .eventStore(events)
            .offsetStore(offsets)
            .atomicProcessor(TestFencingProcessor.fencing(processor))
            .errorStrategy(end.strategy)
            .errorRetry(1, Duration.ofMillis(1))
            .deadLetterStore(deadLetters)
            .leadership(leadership)
            .subscriptionConfig(new SubscriptionConfig(false, Duration.ofMillis(20), Duration.ZERO))
            .fetchSize(1)
            .batchSize(1)
            .subscriptionFactory(this::closingWithoutAJoin)
            .build();
    try (var log = new CapturedLog("org.streamrune.runtime", Level.INFO)) {
      run(A, batch -> {});
      awaitLive();
      append(6);
      assertThat(aHoldsEvent6.await(10, SECONDS)).isTrue();
      leadership.revoke();
      await().atMost(PATIENCE).until(() -> runner.state() == ProjectionState.STANDBY);
      leadership.grant();
      assertThat(bStarted.await(10, SECONDS)).isTrue();

      aMayGoOn.countDown();
      assertThat(aEnded.await(10, SECONDS)).isTrue();

      assertThat(runner.state()).isEqualTo(ProjectionState.CATCHING_UP);
      assertThat(runner.lastError()).isNull();
      assertThat(offsets.getLastOffset(A)).isEqualTo(GlobalOffset.of(5));
      assertThat(deadLetters.all()).isEmpty();
      assertThat(linesOfA(log, Level.ERROR)).noneMatch(line -> line.contains("halt"));
      bMayGoOn.countDown();
      awaitPosition(A, 6);
      awaitLive();
    }
  }

  /**
   * The lease comes back with the epoch it had, and the stamp waits for the row the late batch
   * holds. That batch fails before the next term has read anything.
   */
  @Test
  void aBatchThatFailsWhileTheNextTermWaitsForItsRow_isNotGivenUp() throws Exception {
    var tries = new AtomicInteger();
    var rowHeld = new AtomicBoolean();
    AtomicBatchProcessor processor =
        new RowHeldForTheStamp(rowHeld) {
          @Override
          public void executeAtomically(
              ProjectionName name,
              List<EventEnvelope> batch,
              GlobalOffset newOffset,
              long epoch,
              ProjectionUpdater updater,
              OffsetStore store) {
            if (newOffset.value() == 6 && !batch.isEmpty() && tries.incrementAndGet() == 1) {
              rowHeld.set(true);
              aHoldsEvent6.countDown();
              holdThroughInterrupts(aMayGoOn);
              throw new IllegalArgumentException("poison");
            }
            super.executeAtomically(name, batch, newOffset, epoch, updater, store);
          }
        };
    var leases = new OneEpoch();
    runner =
        ContinuousProjectionRunner.builder()
            .eventStore(events)
            .offsetStore(offsets)
            .atomicProcessor(processor)
            .errorStrategy(ProjectionErrorStrategy.SKIP)
            .errorRetry(1, Duration.ofMillis(1))
            .readRetryBackoff(Duration.ofMillis(1), Duration.ofMillis(1))
            .leadership(leases)
            .subscriptionConfig(new SubscriptionConfig(false, Duration.ofMillis(20), Duration.ZERO))
            .fetchSize(1)
            .batchSize(1)
            .subscriptionFactory(this::closingWithoutAJoin)
            .build();
    try (var log = new CapturedLog("org.streamrune.runtime", Level.INFO)) {
      run(A, batch -> {});
      awaitLive();
      append(6);
      assertThat(aHoldsEvent6.await(10, SECONDS)).isTrue();
      leases.held = false;
      await().atMost(PATIENCE).until(() -> runner.state() == ProjectionState.STANDBY);
      leases.held = true;
      await()
          .atMost(PATIENCE)
          .until(
              () ->
                  linesOfA(log, Level.WARN).stream()
                      .anyMatch(line -> line.contains("before it processes anything")));

      aMayGoOn.countDown();
      assertThat(aEnded.await(10, SECONDS)).isTrue();

      assertThat(offsets.getLastOffset(A)).isEqualTo(GlobalOffset.of(5));
      assertThat(runner.state()).isEqualTo(ProjectionState.CATCHING_UP);
      rowHeld.set(false);
      awaitPosition(A, 6);
      assertThat(tries).as("the next term has applied it").hasValue(2);
    }
  }

  /** A lease that is lost and comes back under the same epoch. */
  private static final class OneEpoch implements SubscriptionLeadership {
    private volatile boolean held = true;

    @Override
    public Optional<Lease> tryAcquire(SubscriptionName name) {
      return current(name);
    }

    @Override
    public Optional<Lease> current(SubscriptionName name) {
      return held ? Optional.of(new Lease(1)) : Optional.empty();
    }

    @Override
    public void resign(SubscriptionName name) {
      // Nothing is held.
    }

    @Override
    public void close() {
      // Nothing is held.
    }
  }

  /** Refuses the stamp while the row is held. */
  private static class RowHeldForTheStamp implements AtomicBatchProcessor {
    private final AtomicBoolean rowHeld;

    RowHeldForTheStamp(AtomicBoolean rowHeld) {
      this.rowHeld = rowHeld;
    }

    @Override
    public void executeAtomically(
        ProjectionName name,
        List<EventEnvelope> batch,
        GlobalOffset newOffset,
        long epoch,
        ProjectionUpdater updater,
        OffsetStore store) {
      TestFencingProcessor.fencingClaimOnly()
          .executeAtomically(name, batch, newOffset, epoch, updater, store);
    }

    @Override
    public void stampFencingEpoch(ProjectionName name, long epoch) {
      if (rowHeld.get()) {
        throw new CheckpointRowHeldException("held by the late batch", null);
      }
    }

    @Override
    public boolean fencesCheckpoint() {
      return true;
    }
  }

  // ---- support ---------------------------------------------------------------------------------

  private static List<String> linesOfA(CapturedLog log, Level level) {
    return log.messages(level).stream()
        .filter(line -> line.contains("Projection '" + A.value() + "'"))
        .toList();
  }

  private ContinuousProjectionRunner runner(
      ProjectionErrorStrategy strategy,
      AtomicBatchProcessor processor,
      ContinuousProjectionRunner.SubscriptionFactory factory) {
    return ContinuousProjectionRunner.builder()
        .eventStore(events)
        .offsetStore(offsets)
        .atomicProcessor(processor)
        .errorStrategy(strategy)
        .deadLetterStore(deadLetters)
        .fetchSize(1)
        .batchSize(1)
        .subscriptionFactory(factory)
        .build();
  }

  private ContinuousProjectionRunner haltingAtTheFirstFailure(
      AtomicReference<EventListener> listener) {
    return haltingAtTheFirstFailure(AtomicBatchProcessor.nonAtomicAtLeastOnce(), listener);
  }

  private ContinuousProjectionRunner haltingAtTheFirstFailure(
      AtomicBatchProcessor processor, AtomicReference<EventListener> listener) {
    return ContinuousProjectionRunner.builder()
        .eventStore(events)
        .offsetStore(offsets)
        .atomicProcessor(processor)
        .errorStrategy(ProjectionErrorStrategy.HALT)
        .errorRetry(1, Duration.ofMillis(1))
        .fetchSize(1)
        .batchSize(1)
        .subscriptionFactory(keepingTheFirstListener(listener))
        .build();
  }

  /** Holds event 6 until {@code aMayGoOn}, and then fails or goes through. */
  private Projection holdingEvent6(boolean fails) {
    return batch -> {
      if (batch.getLast().globalOffset().value() == 6) {
        aHoldsEvent6.countDown();
        holdThroughInterrupts(aMayGoOn);
        if (fails) {
          throw new IllegalArgumentException("poison");
        }
      }
    };
  }

  /** Delivers event 6 on a thread of its own, which holds it on return. */
  private CompletableFuture<Throwable> deliverEvent6(AtomicReference<EventListener> listener)
      throws InterruptedException {
    var end = new CompletableFuture<Throwable>();
    Thread.ofVirtual()
        .start(() -> end.complete(catchThrowable(() -> listener.get().onEvents(event6()))));
    assertThat(aHoldsEvent6.await(10, SECONDS)).isTrue();
    return end;
  }

  private static void failOnEvent6(List<EventEnvelope> batch) {
    if (batch.getLast().globalOffset().value() == 6) {
      throw new IllegalArgumentException("poison");
    }
  }

  private static ProjectionCommitFencedException rejected() {
    return new ProjectionCommitFencedException(
        ProjectionCommitFencedException.Guard.MONOTONIC, "rejected");
  }

  /**
   * The polling subscription the runner builds itself, whose {@code close()} returns while its
   * thread still delivers: what the built-in one does once its join has timed out.
   */
  private EventSubscription closingWithoutAJoin(
      ProjectionName name, EventListener listener, int readPoisonBound, OffsetStore checkpoints) {
    var polling =
        PollingEventSubscription.builder()
            .subscriptionName(SubscriptionName.of(name.value()))
            .eventStore(events)
            .offsetStore(checkpoints)
            .listener(
                batch -> {
                  try {
                    listener.onEvents(batch);
                  } finally {
                    if (aMayGoOn.getCount() == 0) {
                      aEnded.countDown();
                    }
                  }
                })
            .config(new SubscriptionConfig(false, Duration.ofMillis(50), Duration.ofMillis(10)))
            .fetchSize(1)
            .build();
    return new EventSubscription() {
      @Override
      public void start() {
        polling.start();
      }

      @Override
      public boolean isRunning() {
        return polling.isRunning();
      }

      @Override
      public void close() {
        Thread.ofVirtual().start(polling::close);
      }
    };
  }

  /** Subscriptions that deliver nothing; the test delivers through the listener of the first. */
  private static ContinuousProjectionRunner.SubscriptionFactory keepingTheFirstListener(
      AtomicReference<EventListener> first) {
    return (name, listener, readPoisonBound, checkpoints) -> {
      first.compareAndSet(null, listener);
      return new EventSubscription() {
        @Override
        public void start() {}

        @Override
        public boolean isRunning() {
          return true;
        }

        @Override
        public void close() {}
      };
    };
  }

  private Thread run(ProjectionName name, Projection projection) {
    return Thread.ofVirtual().start(() -> runner.run(name, projection, AT_LEAST_ONCE_IDEMPOTENT));
  }

  private void awaitLive() {
    await().atMost(PATIENCE).until(() -> runner.state() == ProjectionState.LIVE);
  }

  /** Also until the run has built its subscription, which it does once it is live. */
  private void awaitLive(AtomicReference<EventListener> listener) {
    awaitLive();
    await().atMost(PATIENCE).until(() -> listener.get() != null);
  }

  private void closeAndStartB(Thread runOfA) throws InterruptedException {
    runner.close();
    assertThat(runOfA.join(PATIENCE)).isTrue();
    assertThat(offsets.getLastOffset(A)).isEqualTo(GlobalOffset.of(5));
    run(B, b);
    assertThat(bStarted.await(10, SECONDS)).isTrue();
  }

  /** Asked while {@code b} is held in its first event, once the late batch has ended. */
  private void bIsNotHalted() {
    assertThat(runner.state()).isEqualTo(ProjectionState.CATCHING_UP);
    assertThat(runner.lastError()).isNull();
  }

  private void bHandlesEveryEvent() {
    bMayGoOn.countDown();
    awaitPosition(B, 6);
    assertThat(handledByB).containsExactly(1L, 2L, 3L, 4L, 5L, 6L);
  }

  private void awaitPosition(ProjectionName name, long offset) {
    await()
        .atMost(PATIENCE)
        .untilAsserted(
            () -> assertThat(offsets.getLastOffset(name)).isEqualTo(GlobalOffset.of(offset)));
  }

  private List<EventEnvelope> event6() {
    return events.readGlobalStream(GlobalOffset.of(5), 1);
  }

  private void append(int version) {
    var metadata =
        new EventMetadata(
            IdGenerator.generateEventId(),
            IdGenerator.generateCommandId(),
            null,
            CorrelationId.of("c" + version),
            null,
            null,
            Instant.now());
    events.append(
        STREAM,
        List.of(
            new EventEnvelope(
                GlobalOffset.of(1),
                STREAM,
                new Version(version),
                new EventType("Happened"),
                new Happened("e" + version),
                metadata)),
        new Version(version - 1));
  }

  /** Waits for the latch and keeps an interrupt for the caller, as a batch busy in user code. */
  private static void holdThroughInterrupts(CountDownLatch latch) {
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

  /**
   * The first subscription has read event 6 under epoch 1 and delivers it once the run leads again
   * under epoch 2 and stamps it: the lease it finds then is not the one it read under.
   */
  @ParameterizedTest
  @EnumSource(ProjectionErrorStrategy.class)
  void aPageReadBeforeTheLeaseWasLost_isNotAppliedUnderTheNextOne(ProjectionErrorStrategy strategy)
      throws Exception {
    var listener = new AtomicReference<EventListener>();
    var leadership = ScriptedSubscriptionLeadership.granting();
    var commits = new CopyOnWriteArrayList<String>();
    runner =
        leased(strategy, leadership, recordingCommitsOfEvent6(commits))
            .eventStore(events)
            .subscriptionFactory(keepingTheFirstListener(listener))
            .build();
    Thread late = Thread.currentThread();
    run(
        A,
        batch -> {
          if (Thread.currentThread() == late) {
            failOnEvent6(batch);
          }
        });
    awaitLive(listener);
    await().atMost(PATIENCE).until(() -> listener.get() != null);
    append(6);
    var page = event6();
    loseTheLeaseAndTakeItAgain(leadership);

    Throwable told = catchThrowable(() -> listener.get().onEvents(page));

    assertThat(told).as("a listener that returns lets the subscription save").isNotNull();
    assertThat(offsets.getLastOffset(A)).isEqualTo(GlobalOffset.of(5));
    bMayGoOn.countDown();
    awaitPosition(A, 6);
    assertThat(commits).containsExactly("apply@2");
    assertThat(deadLetters.all()).isEmpty();
    assertThat(runner.state()).isNotEqualTo(ProjectionState.ERROR);
  }

  /** The same with the subscription the runner builds, whose read outlasts its close. */
  @Test
  void aReadThatOutlastsTheCloseOfItsSubscription_isNotAppliedUnderTheNextLease() throws Exception {
    var reader = new AtomicReference<Thread>();
    var slow =
        new org.streamrune.test.FaultInjectingEventStore(events) {
          @Override
          public List<EventEnvelope> readGlobalStream(GlobalOffset after, int limit) {
            var page = super.readGlobalStream(after, limit);
            if (!page.isEmpty()
                && page.getFirst().globalOffset().value() == 6
                && reader.compareAndSet(null, Thread.currentThread())) {
              aHoldsEvent6.countDown();
              holdThroughInterrupts(aMayGoOn);
            }
            return page;
          }
        };
    var leadership = ScriptedSubscriptionLeadership.granting();
    var commits = new CopyOnWriteArrayList<String>();
    runner =
        leased(ProjectionErrorStrategy.SKIP, leadership, recordingCommitsOfEvent6(commits))
            .eventStore(slow)
            .build();
    run(
        A,
        batch -> {
          if (Thread.currentThread() == reader.get()) {
            failOnEvent6(batch);
          }
        });
    awaitLive();
    append(6);
    assertThat(aHoldsEvent6.await(10, SECONDS)).isTrue();
    loseTheLeaseAndTakeItAgain(leadership);

    aMayGoOn.countDown();

    assertThat(reader.get().join(PATIENCE)).isTrue();
    assertThat(offsets.getLastOffset(A)).isEqualTo(GlobalOffset.of(5));
    bMayGoOn.countDown();
    awaitPosition(A, 6);
    assertThat(commits).containsExactly("apply@2");
  }

  private ContinuousProjectionRunner.Builder leased(
      ProjectionErrorStrategy strategy,
      SubscriptionLeadership leadership,
      AtomicBatchProcessor processor) {
    return ContinuousProjectionRunner.builder()
        .offsetStore(offsets)
        .atomicProcessor(processor)
        .errorStrategy(strategy)
        .deadLetterStore(deadLetters)
        .errorRetry(1, Duration.ofMillis(1))
        .leadership(leadership)
        .subscriptionConfig(new SubscriptionConfig(false, Duration.ofMillis(20), Duration.ZERO))
        .fetchSize(1)
        .batchSize(1);
  }

  /** Returns while the run stamps epoch 2; the close of a subscription may take 30 seconds. */
  private void loseTheLeaseAndTakeItAgain(ScriptedSubscriptionLeadership leadership)
      throws InterruptedException {
    leadership.revoke();
    await().atMost(Duration.ofSeconds(45)).until(() -> runner.state() == ProjectionState.STANDBY);
    leadership.grant();
    assertThat(bStarted.await(10, SECONDS)).isTrue();
  }

  /** Holds the stamp of epoch 2 until {@code bMayGoOn}. */
  private AtomicBatchProcessor recordingCommitsOfEvent6(List<String> commits) {
    AtomicBatchProcessor target = TestFencingProcessor.fencingClaimOnly();
    return new AtomicBatchProcessor() {
      @Override
      public boolean fencesCheckpoint() {
        return true;
      }

      @Override
      public void stampFencingEpoch(ProjectionName name, long epoch) {
        if (epoch == 2) {
          bStarted.countDown();
          holdThroughInterrupts(bMayGoOn);
        }
      }

      @Override
      public void executeAtomically(
          ProjectionName name,
          List<EventEnvelope> batch,
          GlobalOffset offset,
          long epoch,
          ProjectionUpdater updater,
          OffsetStore store) {
        if (offset.value() == 6) {
          commits.add((batch.isEmpty() ? "advance" : "apply") + "@" + epoch);
        }
        target.executeAtomically(name, batch, offset, epoch, updater, store);
      }
    };
  }
}
