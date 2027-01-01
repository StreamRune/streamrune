package org.streamrune.runtime;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.awaitility.Awaitility.await;
import static org.streamrune.core.projection.ProjectionDeliveryMode.AT_LEAST_ONCE_IDEMPOTENT;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.streamrune.core.DomainEvent;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.EventMetadata;
import org.streamrune.core.IdGenerator;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.projection.AtomicBatchProcessor;
import org.streamrune.core.projection.OffsetStore;
import org.streamrune.core.projection.Projection;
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
import org.streamrune.core.types.Version;
import org.streamrune.test.InMemoryEventStore;
import org.streamrune.test.InMemoryOffsetStore;
import org.streamrune.test.InMemoryProjectionDeadLetterStore;
import org.streamrune.test.ScriptedSubscriptionLeadership;

/**
 * A page that a live subscription has read before the lease was lost is not applied under the next
 * lease of the same run: its failure would give events up, or halt the projection, for a batch the
 * new leader has not tried.
 */
class ProjectionLateLiveBatchTest {

  private static final Duration PATIENCE = Duration.ofSeconds(10);
  private static final ProjectionName A = ProjectionName.of("a");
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

  private ContinuousProjectionRunner runner;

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
    awaitLive();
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

  private static void failOnEvent6(List<EventEnvelope> batch) {
    if (batch.getLast().globalOffset().value() == 6) {
      throw new IllegalArgumentException("poison");
    }
  }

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

  private void awaitLive() {
    await().atMost(PATIENCE).until(() -> runner.state() == ProjectionState.LIVE);
  }

  private void awaitPosition(ProjectionName name, long offset) {
    await()
        .atMost(PATIENCE)
        .untilAsserted(
            () -> assertThat(offsets.getLastOffset(name)).isEqualTo(GlobalOffset.of(offset)));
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

  private Thread run(ProjectionName name, Projection projection) {
    return Thread.ofVirtual().start(() -> runner.run(name, projection, AT_LEAST_ONCE_IDEMPOTENT));
  }

  private List<EventEnvelope> event6() {
    return events.readGlobalStream(GlobalOffset.of(5), 1);
  }
}
