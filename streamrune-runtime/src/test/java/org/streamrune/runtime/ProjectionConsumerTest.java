package org.streamrune.runtime;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import java.io.IOException;
import java.sql.SQLException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.AbstractList;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Supplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.slf4j.LoggerFactory;
import org.streamrune.core.DomainEvent;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.EventMetadata;
import org.streamrune.core.IdGenerator;
import org.streamrune.core.projection.AtomicBatchProcessor;
import org.streamrune.core.projection.OffsetStore;
import org.streamrune.core.projection.Projection;
import org.streamrune.core.projection.ProjectionBatching;
import org.streamrune.core.projection.ProjectionCheckpointSaveException;
import org.streamrune.core.projection.ProjectionCommitFencedException;
import org.streamrune.core.projection.ProjectionCommitFencedException.Guard;
import org.streamrune.core.projection.ProjectionDeadLetterEntry;
import org.streamrune.core.projection.ProjectionDeadLetterStore;
import org.streamrune.core.projection.ProjectionDeliveryMode;
import org.streamrune.core.projection.ProjectionErrorClass;
import org.streamrune.core.projection.ProjectionErrorStrategy;
import org.streamrune.core.projection.ProjectionRepository;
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

/**
 * What {@link ProjectionConsumer#applyChunk} returns for each way a chunk can end, under each
 * {@link FailureRule}, and what it has written, counted and logged by then.
 */
class ProjectionConsumerTest {

  private static final ProjectionName NAME = ProjectionName.of("orders");
  private static final SubscriptionName LEASE = SubscriptionName.of("orders");
  private static final int BOUND = 3;
  private static final Instant NOW = Instant.parse("2027-01-02T03:04:05Z");
  private static final String LATE =
      "Projection 'orders' abandons a batch that outlasted its lease; its events are read again"
          + " from the checkpoint";

  /** Transient for the classifier below. */
  private static final class Blip extends RuntimeException {
    Blip() {
      super("blip");
    }
  }

  /** Poison for the classifier below. */
  private static final class Poison extends RuntimeException {
    Poison() {
      super("poison");
    }
  }

  // The store calls in order; a write made while the stop is held back is marked "held".
  private final List<String> calls = new ArrayList<>();
  private final Deque<RuntimeException> handlerFailures = new ArrayDeque<>();
  private final Deque<RuntimeException> commitFailures = new ArrayDeque<>();
  private final Deque<RuntimeException> advanceFailures = new ArrayDeque<>();
  private final List<ProjectionDeadLetterEntry> entries = new ArrayList<>();
  private final List<Throwable> handedToTheApplication = new ArrayList<>();
  private final ProjectionRunnerMetrics metrics = mock(ProjectionRunnerMetrics.class);
  private final SubscriptionHealthContributor health = mock(SubscriptionHealthContributor.class);
  private final OffsetStore positions = mock(OffsetStore.class);
  private final ProjectionDeadLetterStore deadLetters = mock(ProjectionDeadLetterStore.class);

  private Clock clock = Clock.fixed(NOW, ZoneOffset.UTC);
  private boolean leads = true;
  private long epoch = 7;
  private RuntimeException leadershipFailure;
  private boolean running = true;
  private boolean ended;
  private final List<String> halts = new ArrayList<>();
  private boolean held;
  private Runnable whenHandled = () -> {};
  private Consumer<List<EventEnvelope>> whenProjected = batch -> {};
  private Consumer<List<EventEnvelope>> whenCommitted = batch -> {};
  private Runnable whenClassified = () -> {};
  private Runnable whenHalted = () -> {};
  private Consumer<Throwable> errorHandler = handedToTheApplication::add;
  private RuntimeException deadLetterFailure;
  private Object repositoryHandedOver;

  private final Logger log = (Logger) LoggerFactory.getLogger("ProjectionConsumerTest");
  private final ListAppender<ILoggingEvent> appender = new ListAppender<>();

  @BeforeEach
  void setUp() {
    appender.start();
    log.setLevel(Level.INFO);
    log.addAppender(appender);
    when(positions.getLastOffset(NAME)).thenReturn(GlobalOffset.of(10));
    doAnswer(
            call -> {
              calls.add(marked("dead letter"));
              if (deadLetterFailure != null) {
                throw deadLetterFailure;
              }
              return entries.add(call.getArgument(0));
            })
        .when(deadLetters)
        .save(any());
  }

  @AfterEach
  void tearDown() {
    log.detachAppender(appender);
  }

  // ---- the chunk goes through -------------------------------------------------------------------

  @Test
  void aChunkThatGoesThrough_isCommittedUnderTheLeasesEpoch_heldFromTheStop() {
    ChunkOutcome outcome = consumer(FailureRule.HALT).applyChunk(chunk());

    assertThat(outcome).isEqualTo(new ChunkOutcome.Committed());
    assertThat(calls).containsExactly("held commit 2 events to 12 epoch 7");
    verify(metrics).recordProcessed(NAME, 2);
    verify(metrics).recordDuration(eq(NAME), anyLong());
    verify(metrics, never()).recordFailed(any());
    verify(health).recordSuccess(LEASE);
    verify(health, never()).recordError(any());
    assertThat(appender.list).isEmpty();
  }

  /**
   * A clock of the application that throws at its {@code reading}-th reading, and at each later.
   */
  @ParameterizedTest
  @CsvSource({"1,true", "1,false", "2,true", "2,false"})
  void aClockThatThrows_costsTheDurationAndNoChunk(int reading, boolean checked) {
    var readings = new AtomicInteger();
    clock =
        reading(
            () -> {
              if (readings.incrementAndGet() < reading) {
                return;
              }
              if (checked) {
                ProjectionConsumerTest.<RuntimeException>raise(new IOException("no time"));
              }
              throw new IllegalStateException("no time");
            });
    var consumer = consumer(FailureRule.SKIP);

    assertThat(consumer.applyChunk(chunk())).isEqualTo(new ChunkOutcome.Committed());
    assertThat(consumer.applyChunk(chunk())).isEqualTo(new ChunkOutcome.Committed());

    assertThat(calls)
        .containsExactly(
            "held commit 2 events to 12 epoch 7", "held commit 2 events to 12 epoch 7");
    verify(metrics, times(2)).recordProcessed(NAME, 2);
    verify(metrics, never()).recordDuration(any(), anyLong());
    verify(metrics, never()).recordFailed(any());
    assertThat(messages(Level.WARN))
        .singleElement()
        .asString()
        .contains("could not read its clock");
  }

  /** Throws without declaring it, as code in Kotlin or Scala can. */
  @SuppressWarnings("unchecked")
  private static <T extends Throwable> void raise(Throwable problem) throws T {
    throw (T) problem;
  }

  @ParameterizedTest
  @EnumSource(ProjectionDeliveryMode.class)
  void onlyAProjectionThatWritesInTheCheckpointsTransaction_isHandedTheRepository(
      ProjectionDeliveryMode mode) {
    consumer(FailureRule.HALT, mode).applyChunk(chunk());

    assertThat(repositoryHandedOver != null).isEqualTo(mode.writesInCheckpointTransaction());
  }

  @Test
  void aSuccess_endsTheCountOfTheFailures() {
    var consumer = consumer(FailureRule.HALT);
    handlerFailures.add(new Blip());
    handlerFailures.add(new Blip());
    consumer.applyChunk(chunk());
    consumer.applyChunk(chunk());
    consumer.applyChunk(chunk());
    handlerFailures.add(new Blip());

    assertRetryAfter(20, consumer.applyChunk(chunk()));
  }

  @Test
  void theCountOfTheFailures_isTheChunks_whateverComesBetweenItsTries() {
    var consumer = consumer(FailureRule.HALT);
    handlerFailures.add(new Blip());
    consumer.applyChunk(chunk());
    commitFailures.add(fenced(Guard.OVERLAP));
    consumer.applyChunk(chunk());
    handlerFailures.add(new Blip());
    assertRetryAfter(40, consumer.applyChunk(chunk()));

    handlerFailures.add(new Blip());
    assertRetryAfter(20, consumer.applyChunk(List.of(event(13))));
  }

  @Test
  void aNewTerm_startsBothCountsAgain() {
    var consumer = consumer(FailureRule.HALT);
    handlerFailures.add(new Blip());
    commitFailures.add(rowHeld());
    consumer.applyChunk(chunk());
    consumer.applyChunk(chunk());

    consumer.beginTerm();

    handlerFailures.add(new Blip());
    assertRetryAfter(20, consumer.applyChunk(chunk()));
    commitFailures.add(rowHeld());
    assertRetryBackoff(((ChunkOutcome.RowHeld) consumer.applyChunk(chunk())).backoff(), 1000);
  }

  // ---- the lease, the guards, the row, the save -------------------------------------------------

  @Test
  void withoutTheLease_nothingIsProcessedOrCounted() {
    leads = false;

    assertThat(consumer(FailureRule.SKIP).applyChunk(chunk()))
        .isEqualTo(new ChunkOutcome.LeaseLost());

    assertThat(calls).isEmpty();
    verify(metrics, never()).recordDuration(any(), anyLong());
    verify(health, never()).recordError(any());
    assertThat(messages(Level.INFO))
        .containsExactly(
            "Projection 'orders' lost leadership before commit; abandoning batch and standing by");
  }

  @ParameterizedTest
  @EnumSource(
      value = FailureRule.class,
      names = {"THROW"},
      mode = EnumSource.Mode.EXCLUDE)
  void aCommitTheEpochFenceRejects_isALostLease_underEveryRule(FailureRule rule) {
    var consumer = consumer(rule);
    for (int i = 0; i < 3; i++) {
      commitFailures.add(fenced(Guard.EPOCH_FENCE));

      assertThat(consumer.applyChunk(chunk())).isEqualTo(new ChunkOutcome.LeaseLost());
    }

    assertThat(calls).hasSize(3);
    verify(metrics, never()).recordFailed(any());
    verify(metrics, times(3)).recordDuration(eq(NAME), anyLong());
    verify(health, never()).recordError(any());
    assertThat(handedToTheApplication).isEmpty();
    assertThat(messages(Level.INFO)).hasSize(3).allMatch(m -> m.contains("(EPOCH_FENCE guard)"));
  }

  @ParameterizedTest
  @EnumSource(
      value = Guard.class,
      names = {"EPOCH_FENCE"},
      mode = EnumSource.Mode.EXCLUDE)
  void anotherRejection_isToleratedOnce_andHaltsWhenItRepeatsAtTheCheckpoint(Guard guard) {
    var consumer = consumer(FailureRule.SKIP);
    commitFailures.add(fenced(guard));
    commitFailures.add(fenced(guard));

    assertThat(consumer.applyChunk(chunk())).isInstanceOf(ChunkOutcome.Rejected.class);
    var terminal = (ChunkOutcome.Terminal) consumer.applyChunk(chunk());

    assertThat(terminal.failure()).isInstanceOf(ProjectionCheckpointDivergedException.class);
    assertThat(terminal.reason()).isEqualTo(terminal.failure().getMessage());
    assertThat(halts).containsExactly(terminal.reason());
    assertThat(messages(Level.ERROR))
        .containsExactly(
            "Projection 'orders' halting on a configuration error: " + terminal.reason());
    verify(metrics, never()).recordFailed(any());
  }

  @Test
  void aRejectionAfterACommit_isAFirstOneAgain() {
    var consumer = consumer(FailureRule.SKIP);
    commitFailures.add(fenced(Guard.OVERLAP));
    consumer.applyChunk(chunk());
    consumer.applyChunk(chunk());
    commitFailures.add(fenced(Guard.OVERLAP));

    assertThat(consumer.applyChunk(chunk())).isInstanceOf(ChunkOutcome.Rejected.class);
  }

  @Test
  void aRejectionAfterTheEpochFence_isAFirstOneAgain() {
    var consumer = consumer(FailureRule.SKIP);
    commitFailures.add(fenced(Guard.OVERLAP));
    commitFailures.add(fenced(Guard.EPOCH_FENCE));
    commitFailures.add(fenced(Guard.OVERLAP));
    consumer.applyChunk(chunk());
    consumer.applyChunk(chunk());

    assertThat(consumer.applyChunk(chunk())).isInstanceOf(ChunkOutcome.Rejected.class);
  }

  @Test
  void aRepeatedRejection_whoseCheckpointCannotBeRead_isTolerated() {
    var consumer = consumer(FailureRule.SKIP);
    commitFailures.add(fenced(Guard.OVERLAP));
    commitFailures.add(fenced(Guard.OVERLAP));
    consumer.applyChunk(chunk());
    when(positions.getLastOffset(NAME)).thenThrow(new Blip());

    assertThat(consumer.applyChunk(chunk())).isInstanceOf(ChunkOutcome.Rejected.class);
  }

  @ParameterizedTest
  @EnumSource(FailureRule.class)
  void aHeldCheckpointRow_isWaitedFor_underEveryRule(FailureRule rule) {
    var consumer = consumer(rule);
    commitFailures.add(rowHeld());
    commitFailures.add(rowHeld());

    var first = (ChunkOutcome.RowHeld) consumer.applyChunk(chunk());
    var second = (ChunkOutcome.RowHeld) consumer.applyChunk(chunk());

    assertRetryBackoff(first.backoff(), 1000);
    assertRetryBackoff(second.backoff(), 2000);
    assertThat(consumer.rowWaits()).isEqualTo(2);
    verify(metrics, times(2)).recordFailed(NAME);
    verify(health, never()).recordError(any());
    assertThat(handedToTheApplication).isEmpty();
    assertThat(messages(Level.WARN))
        .hasSize(2)
        .first()
        .isEqualTo(
            "Projection 'orders' waits for its checkpoint row; reading again from the checkpoint"
                + " after "
                + first.backoff().toMillis()
                + "ms: row held");

    consumer.applyChunk(chunk());
    assertThat(consumer.rowWaits()).isZero();
  }

  @ParameterizedTest
  @EnumSource(FailureRule.class)
  void aFailedCheckpointSave_isRetried_underEveryRule(FailureRule rule) {
    var consumer = consumer(rule);
    for (int i = 0; i <= BOUND; i++) {
      commitFailures.add(
          new ProjectionCheckpointSaveException(NAME, GlobalOffset.of(12), new Blip()));
      var retry = (ChunkOutcome.Retry) consumer.applyChunk(chunk());
      assertRetryBackoff(retry.backoff(), 1000L << i);
      assertThat(retry.cause()).isInstanceOf(ProjectionCheckpointSaveException.class);
    }

    assertThat(calls).hasSize(BOUND + 1).allMatch(c -> c.startsWith("held commit 2 events"));
    verify(metrics, times(BOUND + 1)).recordFailed(NAME);
    verify(health, times(BOUND + 1)).recordError(LEASE);
    assertThat(handedToTheApplication).isEmpty();
    assertThat(messages(Level.WARN))
        .first()
        .asString()
        .contains("applied the batch up to 12 but the checkpoint save failed");
  }

  // ---- HALT -------------------------------------------------------------------------------------

  @Test
  void halt_retriesUnderTheBound_withADoublingBackoff_andHaltsAtIt() {
    var consumer = consumer(FailureRule.HALT);
    var last = new Poison();
    handlerFailures.addAll(List.of(new Poison(), new Blip(), last));

    assertRetryAfter(20, consumer.applyChunk(chunk()));
    assertRetryAfter(40, consumer.applyChunk(chunk()));
    var terminal = (ChunkOutcome.Terminal) consumer.applyChunk(chunk());

    assertThat(terminal.failure())
        .hasMessage("Projection 'orders' halted after 3 consecutive failures")
        .hasCause(last);
    assertThat(terminal.reason()).isEqualTo("poison");
    assertThat(halts).containsExactly("poison");
    assertThat(calls).hasSize(3).allMatch(c -> c.startsWith("held commit 2 events"));
    verify(metrics, times(3)).recordFailed(NAME);
    verify(health, times(3)).recordError(LEASE);
    assertThat(handedToTheApplication).hasSize(3);
    assertThat(messages(Level.WARN))
        .hasSize(3)
        .last()
        .asString()
        .contains("(attempt 3/3, backoff 80ms)");
    assertThat(messages(Level.ERROR))
        .containsExactly("Projection 'orders' halted after 3 consecutive failures");
  }

  @Test
  void theBackoffOfAFailedChunk_isCappedAtSixtyUnits() {
    var consumer = consumer(FailureRule.SKIP);
    ChunkOutcome outcome = null;
    for (int i = 0; i < 7; i++) {
      handlerFailures.add(outage()); // an outage counts towards no bound
      outcome = consumer.applyChunk(chunk());
    }

    assertRetryAfter(600, outcome);
  }

  // ---- SKIP -------------------------------------------------------------------------------------

  @ParameterizedTest
  @EnumSource(
      value = FailureRule.class,
      names = {"SKIP", "DLQ"})
  void aTransientFailure_isRetriedUnderTheBound_andGivenUpAtIt(FailureRule rule) {
    var consumer = consumer(rule);
    handlerFailures.addAll(List.of(new Blip(), new Blip(), new Blip()));

    assertRetryAfter(20, consumer.applyChunk(chunk()));
    assertRetryAfter(40, consumer.applyChunk(chunk()));
    assertThat(messages(Level.WARN))
        .last()
        .isEqualTo(
            rule
                + ": Projection 'orders' TRANSIENT error (attempt 2/3, backoff 40ms) — not"
                + " advancing, retrying from checkpoint: blip");
    assertThat(calls).hasSize(2);

    assertThat(consumer.applyChunk(chunk())).isEqualTo(new ChunkOutcome.GivenUp());
    assertThat(calls).last().isEqualTo("held commit 0 events to 12 epoch 7");
  }

  @Test
  void skip_movesPastAPoisonChunk_andCountsItOnceTheCheckpointMoved() {
    handlerFailures.add(new Poison());
    var consumer = consumer(FailureRule.SKIP);

    assertThat(consumer.applyChunk(chunk())).isEqualTo(new ChunkOutcome.GivenUp());

    assertThat(calls)
        .containsExactly(
            "held commit 2 events to 12 epoch 7", "held commit 0 events to 12 epoch 7");
    verify(metrics).recordSkipped(NAME);
    verify(metrics, never()).recordDeadLettered(any());
    verify(health).recordError(LEASE);
    verify(health, never()).recordSuccess(any());
    assertThat(messages(Level.WARN))
        .containsExactly(
            "SKIP: Projection 'orders' skipping batch [11-12] of 2 event(s) after 1 failure(s) in a"
                + " row due to error: poison");
  }

  @Test
  void aChunkGivenUp_endsTheCountOfTheFailures() {
    var consumer = consumer(FailureRule.SKIP);
    handlerFailures.addAll(List.of(new Blip(), new Poison(), new Blip()));
    consumer.applyChunk(chunk());
    consumer.applyChunk(chunk());

    assertRetryAfter(20, consumer.applyChunk(chunk()));
  }

  // ---- DLQ --------------------------------------------------------------------------------------

  @Test
  void deadLetter_writesTheEntry_thenMovesPastTheChunk() {
    handlerFailures.add(new Poison());

    assertThat(consumer(FailureRule.DLQ).applyChunk(chunk())).isEqualTo(new ChunkOutcome.GivenUp());

    assertThat(calls)
        .containsExactly(
            "held commit 2 events to 12 epoch 7",
            "held dead letter",
            "held commit 0 events to 12 epoch 7");
    assertThat(entries)
        .containsExactly(
            new ProjectionDeadLetterEntry(
                NAME,
                GlobalOffset.of(11),
                GlobalOffset.of(12),
                2,
                Poison.class.getName(),
                "poison",
                1,
                NOW));
    var inOrder = inOrder(metrics);
    inOrder.verify(metrics).recordDeadLettered(NAME);
    inOrder.verify(metrics).sampleDeadLetterBacklogAfterWrite();
    verify(metrics, times(1)).sampleDeadLetterBacklogAfterWrite();
    verify(metrics, never()).recordSkipped(any());
    assertThat(messages(Level.WARN))
        .containsExactly(
            "DLQ: Projection 'orders' POISON error — dead-lettering after first failure and"
                + " continuing: poison");
    assertThat(messages(Level.ERROR))
        .containsExactly(
            "DLQ: Projection 'orders' failed batch [11-12] written to dead letter store."
                + " Continuing past the range.");
  }

  @Test
  void deadLetter_namesAnExhaustedBound() {
    var consumer = consumer(FailureRule.DLQ);
    handlerFailures.addAll(List.of(new Blip(), new Blip(), new Blip()));
    consumer.applyChunk(chunk());
    consumer.applyChunk(chunk());
    consumer.applyChunk(chunk());

    assertThat(messages(Level.WARN))
        .last()
        .isEqualTo(
            "DLQ: Projection 'orders' TRANSIENT error exhausted the retry bound (3);"
                + " dead-lettering and continuing");
    assertThat(entries).singleElement().extracting("attempts").isEqualTo(3);
  }

  @Test
  void aDeadLetterThatCannotBeWritten_isRetried_andTheCheckpointStays() {
    handlerFailures.add(new Poison());
    deadLetterFailure = new Blip();

    assertRetryAfter(20, consumer(FailureRule.DLQ).applyChunk(chunk()));

    assertThat(calls).containsExactly("held commit 2 events to 12 epoch 7", "held dead letter");
    verify(metrics, never()).sampleDeadLetterBacklogAfterWrite();
    verify(metrics, never()).recordDeadLettered(any());
    assertThat(messages(Level.WARN))
        .last()
        .asString()
        .contains("dead-letter WRITE failed (attempt 1/3, backoff 20ms)");
  }

  // ---- giving a chunk up, under both rules ------------------------------------------------------

  @ParameterizedTest
  @EnumSource(
      value = FailureRule.class,
      names = {"SKIP", "DLQ"})
  void aLeaseLostWhileTheChunkFailed_givesNothingUp(FailureRule rule) {
    handlerFailures.add(new Poison());
    whenHandled = () -> leads = false;

    assertThat(consumer(rule).applyChunk(chunk())).isEqualTo(new ChunkOutcome.LeaseLost());

    assertThat(calls).containsExactly("held commit 2 events to 12 epoch 7");
    assertThat(messages(Level.INFO))
        .containsExactly(
            "Projection 'orders' lost leadership before a "
                + rule
                + " checkpoint advance; abandoning batch and standing by");
  }

  /** The failure may be the stop itself, so no rule is applied, not even the retry's. */
  @ParameterizedTest
  @EnumSource(
      value = FailureRule.class,
      names = {"THROW"},
      mode = EnumSource.Mode.EXCLUDE)
  void aChunkThatFailsWhileTheRunStops_isLeftForTheNextStart(FailureRule rule) {
    var consumer = consumer(rule);
    handlerFailures.addAll(List.of(new Blip(), new Blip(), new Poison()));
    consumer.applyChunk(chunk());
    whenHandled = () -> running = false;
    appender.list.clear();

    // The second failure would be tried again, the third is at the bound.
    assertThat(consumer.applyChunk(chunk())).isEqualTo(new ChunkOutcome.Stopping());
    assertThat(consumer.applyChunk(chunk())).isEqualTo(new ChunkOutcome.Stopping());

    assertThat(calls).hasSize(3).allMatch(c -> c.startsWith("held commit 2 events"));
    assertThat(halts).isEmpty();
    assertThat(messages(Level.INFO))
        .hasSize(2)
        .containsOnly(
            "Projection 'orders' is stopping; the failed batch is neither skipped nor"
                + " dead-lettered and is read again on the next start");
    assertThat(appender.list).hasSize(2);
  }

  @ParameterizedTest
  @EnumSource(
      value = FailureRule.class,
      names = {"SKIP", "DLQ"})
  void aStopThatArrivesWhileTheFailureIsClassified_givesNothingUp(FailureRule rule) {
    handlerFailures.add(new Poison());
    whenClassified = () -> running = false;

    assertThat(consumer(rule).applyChunk(chunk())).isEqualTo(new ChunkOutcome.Stopping());

    assertThat(calls).hasSize(1);
    assertThat(messages(Level.WARN)).isEmpty();
  }

  @ParameterizedTest
  @EnumSource(
      value = FailureRule.class,
      names = {"SKIP", "DLQ"})
  void anAdvanceThatFails_isRetried_andNothingIsCounted(FailureRule rule) {
    handlerFailures.add(new Poison());
    var storeAway = new Blip();
    advanceFailures.add(storeAway);

    assertThat(consumer(rule).applyChunk(chunk()))
        .isEqualTo(new ChunkOutcome.Retry(Duration.ofMillis(20), storeAway));

    verify(metrics, never()).sampleDeadLetterBacklogAfterWrite();
    verify(metrics, never()).recordSkipped(any());
    verify(metrics, never()).recordDeadLettered(any());
    assertThat(messages(Level.WARN))
        .last()
        .asString()
        .contains(
            "failed to advance the checkpoint past the SKIP/DLQ'd batch [11-12] (backoff 20ms)");
  }

  @ParameterizedTest
  @EnumSource(
      value = FailureRule.class,
      names = {"SKIP", "DLQ"})
  void anAdvanceThatMeetsAHeldRow_isWaitedFor(FailureRule rule) {
    handlerFailures.addAll(List.of(new Poison(), new Poison()));
    var row = rowHeld();
    advanceFailures.addAll(List.of(row, rowHeld()));
    var consumer = consumer(rule);

    var first = (ChunkOutcome.RowHeld) consumer.applyChunk(chunk());
    assertRetryBackoff(first.backoff(), 1000);
    assertThat(first.cause()).isSameAs(row);
    assertThat(consumer.rowWaits()).isEqualTo(1);
    assertThat(appender.list.getLast().getLevel()).isEqualTo(Level.WARN);
    assertThat(appender.list.getLast().getThrowableProxy()).isNull();
    assertThat(appender.list.getLast().getFormattedMessage())
        .isEqualTo(
            "Projection 'orders' waits for its checkpoint row to move past the SKIP/DLQ'd batch"
                + " [11-12]; the batch was not skipped, reading again from the checkpoint after "
                + first.backoff().toMillis()
                + "ms: row held");

    var second = (ChunkOutcome.RowHeld) consumer.applyChunk(chunk());
    assertRetryBackoff(second.backoff(), 2000);
    verify(metrics, never()).recordSkipped(any());
    verify(metrics, never()).recordDeadLettered(any());
  }

  @Test
  void aChunkGivenUp_endsTheCountOfTheWaitsForTheRow() {
    handlerFailures.addAll(List.of(new Poison(), new Poison()));
    advanceFailures.add(rowHeld());
    var consumer = consumer(FailureRule.SKIP);
    consumer.applyChunk(chunk());
    assertThat(consumer.applyChunk(chunk())).isEqualTo(new ChunkOutcome.GivenUp());
    commitFailures.add(rowHeld());

    assertRetryBackoff(((ChunkOutcome.RowHeld) consumer.applyChunk(chunk())).backoff(), 1000);
  }

  @ParameterizedTest
  @EnumSource(
      value = FailureRule.class,
      names = {"SKIP", "DLQ"})
  void anAdvanceTheGuardsReject_isARejection_thatHaltsWhenItRepeats(FailureRule rule) {
    var consumer = consumer(rule);
    handlerFailures.addAll(List.of(new Poison(), new Poison(), new Poison()));
    advanceFailures.addAll(
        List.of(fenced(Guard.EPOCH_FENCE), fenced(Guard.MONOTONIC), fenced(Guard.MONOTONIC)));

    assertThat(consumer.applyChunk(chunk())).isEqualTo(new ChunkOutcome.LeaseLost());
    assertThat(consumer.applyChunk(chunk())).isInstanceOf(ChunkOutcome.Rejected.class);
    assertThat(consumer.applyChunk(chunk())).isInstanceOf(ChunkOutcome.Terminal.class);

    assertThat(messages(Level.INFO))
        .hasSize(2)
        .allMatch(m -> m.contains("SKIP/DLQ checkpoint advance to 12 rejected"));
    verify(metrics, never()).sampleDeadLetterBacklogAfterWrite();
    verify(metrics, never()).recordSkipped(any());
    verify(metrics, never()).recordDeadLettered(any());
  }

  // ---- THROW ------------------------------------------------------------------------------------

  @Test
  void theRuleThrow_letsTheFailureOut_andTellsNobodyElse() {
    var consumer = consumer(FailureRule.THROW);
    var failure = new Blip();
    var rejection = fenced(Guard.OVERLAP);
    handlerFailures.add(failure);
    assertThatThrownBy(() -> consumer.applyChunk(chunk())).isSameAs(failure);
    verify(metrics, times(1)).recordFailed(NAME);

    commitFailures.add(rejection);
    assertThatThrownBy(() -> consumer.applyChunk(chunk())).isSameAs(rejection);
    verify(metrics, times(1)).recordFailed(NAME);

    assertThat(halts).isEmpty();
    assertThat(handedToTheApplication).isEmpty();
    verify(health, never()).recordError(any());
    assertThat(appender.list).isEmpty();
  }

  // ---- what leaves the chunk step ---------------------------------------------------------------

  @Test
  void anErrorHandlerThatThrows_isLogged_andTheRuleIsApplied() {
    errorHandler =
        failure -> {
          throw new IllegalStateException("handler");
        };
    handlerFailures.add(new Poison());

    assertThat(consumer(FailureRule.SKIP).applyChunk(chunk()))
        .isEqualTo(new ChunkOutcome.GivenUp());

    verify(health).recordError(LEASE);
    ILoggingEvent line = appender.list.getFirst();
    assertThat(line.getLevel()).isEqualTo(Level.WARN);
    assertThat(line.getFormattedMessage())
        .isEqualTo(
            "Projection 'orders' error handler failed; the error strategy is applied all the same");
    assertThat(line.getThrowableProxy().getMessage()).isEqualTo("handler");
  }

  @Test
  void anErrorOfTheProjection_leavesTheStep_andIsNoFailedBatch() {
    var error = new AssertionError("broken");
    whenHandled =
        () -> {
          throw error;
        };
    var consumer = consumer(FailureRule.SKIP);

    assertThatThrownBy(() -> consumer.applyChunk(chunk())).isSameAs(error);

    verify(metrics, never()).recordFailed(any());
    verify(metrics).recordDuration(eq(NAME), anyLong());
    assertThat(handedToTheApplication).isEmpty();
  }

  @Test
  void withoutAnErrorHandler_theRuleIsApplied() {
    errorHandler = null;
    handlerFailures.add(new Poison());

    assertThat(consumer(FailureRule.SKIP).applyChunk(chunk()))
        .isEqualTo(new ChunkOutcome.GivenUp());
  }

  // ---- after a halt -----------------------------------------------------------------------------

  @Test
  void aHaltedConsumer_commitsNothing_andReturnsTheSameOutcome() {
    var consumer = consumer(FailureRule.HALT);
    handlerFailures.addAll(List.of(new Poison(), new Poison(), new Poison()));
    consumer.applyChunk(chunk());
    consumer.applyChunk(chunk());
    ChunkOutcome terminal = consumer.applyChunk(chunk());
    assertThat(terminal).isInstanceOf(ChunkOutcome.Terminal.class);
    int lines = appender.list.size();

    assertThat(consumer.applyChunk(chunk())).isSameAs(terminal);
    consumer.beginTerm();
    assertThat(consumer.applyChunk(chunk())).isSameAs(terminal);

    assertThat(calls).hasSize(3);
    assertThat(halts).hasSize(1);
    assertThat(appender.list).hasSize(lines);
  }

  /** The run already reads ERROR; the halting call has not returned yet. */
  @Test
  void aChunkThatBeginsWhileTheRunHalts_commitsNothing() {
    var consumer = consumer(FailureRule.HALT);
    handlerFailures.addAll(List.of(new Poison(), new Poison(), new Poison()));
    consumer.applyChunk(chunk());
    consumer.applyChunk(chunk());
    var between = new AtomicReference<ChunkOutcome>();
    whenHalted = () -> between.set(consumer.applyChunk(chunk()));

    ChunkOutcome terminal = consumer.applyChunk(chunk());

    assertThat(between.get()).isInstanceOf(ChunkOutcome.Terminal.class).isSameAs(terminal);
    assertThat(calls).hasSize(3);
  }

  // ---- the cause of an outcome ------------------------------------------------------------------

  @Test
  void anOutcomeCarriesItsCause() {
    var blip = new Blip();
    handlerFailures.add(blip);
    assertThat(((ChunkOutcome.Retry) consumer(FailureRule.HALT).applyChunk(chunk())).cause())
        .isSameAs(blip);
    handlerFailures.add(blip);
    assertThat(((ChunkOutcome.Retry) consumer(FailureRule.SKIP).applyChunk(chunk())).cause())
        .isSameAs(blip);
    var poison = new Poison();
    handlerFailures.add(poison);
    deadLetterFailure = new Blip();
    assertThat(((ChunkOutcome.Retry) consumer(FailureRule.DLQ).applyChunk(chunk())).cause())
        .isSameAs(poison);
    var row = rowHeld();
    commitFailures.add(row);
    assertThat(((ChunkOutcome.RowHeld) consumer(FailureRule.DLQ).applyChunk(chunk())).cause())
        .isSameAs(row);
    var rejection = fenced(Guard.OVERLAP);
    commitFailures.add(rejection);
    assertThat(((ChunkOutcome.Rejected) consumer(FailureRule.DLQ).applyChunk(chunk())).cause())
        .isSameAs(rejection);
  }

  @Test
  void aCheckedExceptionOfTheProjection_isCarriedAsTheCauseOfAnUncheckedOne() {
    var checked = new IOException("disk");
    whenHandled = () -> ProjectionConsumerTest.<RuntimeException>sneakyThrow(checked);

    var retry = (ChunkOutcome.Retry) consumer(FailureRule.HALT).applyChunk(chunk());

    assertThat(retry.cause()).hasMessage("disk").hasCause(checked);
    verify(metrics).recordFailed(NAME);
  }

  @SuppressWarnings("unchecked")
  private static <T extends Exception> void sneakyThrow(Exception failure) throws T {
    throw (T) failure;
  }

  // ---- a late chunk of a run that has ended -----------------------------------------------------

  @ParameterizedTest
  @EnumSource(
      value = FailureRule.class,
      names = {"THROW"},
      mode = EnumSource.Mode.EXCLUDE)
  void aLateFailureOfAnEndedRun_haltsNothing_andSaysSo(FailureRule rule) {
    var consumer = consumer(rule);
    handlerFailures.addAll(List.of(new Poison(), new Poison(), new Poison()));
    whenHandled = this::endTheRun;

    for (int i = 0; i < BOUND; i++) {
      ended = false;
      running = true;
      assertThat(consumer.applyChunk(chunk())).isEqualTo(new ChunkOutcome.Stopping());
    }

    assertThat(messages(Level.INFO)).hasSize(BOUND).allMatch(m -> m.contains("is stopping"));
    assertThat(appender.list).hasSize(BOUND);
    verify(health, never()).recordError(any());
  }

  /** The run ends between the consumer's look at it and the halt. */
  @Test
  void aRunThatEndsJustBeforeTheHalt_leavesNoLineAboutOne() {
    var consumer = consumer(FailureRule.HALT);
    handlerFailures.addAll(List.of(new Poison(), new Poison(), new Poison()));
    consumer.applyChunk(chunk());
    consumer.applyChunk(chunk());
    whenHandled = () -> ended = true;

    assertThat(consumer.applyChunk(chunk())).isEqualTo(new ChunkOutcome.Stopping());

    assertThat(messages(Level.ERROR)).isEmpty();
    // Nothing halted, so the consumer is not either.
    ended = false;
    whenHandled = () -> {};
    assertThat(consumer.applyChunk(chunk())).isEqualTo(new ChunkOutcome.Committed());
  }

  @Test
  void lateRejectionsOfAnEndedRun_haltNothing_andSaySo() {
    var consumer = consumer(FailureRule.HALT);
    commitFailures.addAll(List.of(fenced(Guard.OVERLAP), fenced(Guard.OVERLAP)));
    whenHandled = this::endTheRun;

    assertThat(consumer.applyChunk(chunk())).isInstanceOf(ChunkOutcome.Rejected.class);
    ended = false;
    running = true;
    assertThat(consumer.applyChunk(chunk())).isEqualTo(new ChunkOutcome.Stopping());

    assertThat(messages(Level.ERROR)).isEmpty();
  }

  @Test
  void aLateSuccessOfAnEndedRun_commits_andLeavesTheHealthEntryAlone() {
    whenHandled = this::endTheRun;

    assertThat(consumer(FailureRule.HALT).applyChunk(chunk()))
        .isEqualTo(new ChunkOutcome.Committed());

    verify(health, never()).recordSuccess(any());
  }

  private void endTheRun() {
    ended = true;
    running = false;
  }

  /** The lease found then can be the one of the next run. */
  @ParameterizedTest
  @EnumSource(FailureRule.class)
  void aChunkThatBeginsAfterItsRun_isLeftAlone(FailureRule rule) {
    endTheRun();

    assertThat(consumer(rule).applyChunk(chunk())).isEqualTo(new ChunkOutcome.Stopping());

    assertThat(calls).isEmpty();
    assertThat(repositoryHandedOver).isNull();
    assertThat(messages(Level.INFO)).singleElement().asString().contains("is stopping");
  }

  /**
   * The run can also end, or the lease go, while the clock is read or the list asked for its end.
   */
  @ParameterizedTest
  @CsvSource({"clock,end", "clock,lease", "list,end", "list,lease"})
  void whatTheApplicationHoldsUpBeforeAChunk_isOverBeforeTheLook(String holds, String lost) {
    Runnable losing = lost.equals("end") ? this::endTheRun : () -> leads = false;
    if (holds.equals("clock")) {
      clock = reading(losing);
    }
    List<EventEnvelope> chunk = holds.equals("list") ? listRunning(1, losing) : chunk();

    assertThat(consumer(FailureRule.DLQ).applyChunk(chunk))
        .isEqualTo(lost.equals("end") ? new ChunkOutcome.Stopping() : new ChunkOutcome.LeaseLost());

    assertThat(calls).isEmpty();
  }

  /** At the first event or the last one. The projection has seen none of them. */
  @ParameterizedTest
  @CsvSource({"HALT,0", "HALT,1", "SKIP,0", "SKIP,1", "DLQ,0", "DLQ,1"})
  void aListThatFailsBeforeTheChunkBegins_isReadAgain_andGivesNothingUp(
      FailureRule rule, int index) {
    var failed = new AtomicBoolean();
    List<EventEnvelope> chunk =
        listRunning(
            index,
            () -> {
              if (failed.compareAndSet(false, true)) {
                throw new Poison();
              }
            });
    var consumer = consumer(rule);

    assertRetryBackoff(((ChunkOutcome.Retry) consumer.applyChunk(chunk)).backoff(), 1000);

    assertThat(calls).isEmpty();
    assertThat(handedToTheApplication).isEmpty();
    verify(metrics, never()).recordFailed(any());
    assertThat(messages(Level.WARN))
        .singleElement()
        .asString()
        .contains("could not read the events of a batch");
    assertThat(consumer.applyChunk(chunk)).isEqualTo(new ChunkOutcome.Committed());
  }

  /** The range of the dead letter is read after the projection and the processor had the list. */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void aBatchTheApplicationTriesToShorten_isDeadLetteredWhole(boolean byTheProcessor) {
    Consumer<List<EventEnvelope>> shortening =
        batch -> {
          try {
            batch.removeFirst();
          } catch (UnsupportedOperationException _) {
            // the list stays whole
          }
          throw new Poison();
        };
    if (byTheProcessor) {
      whenCommitted = shortening;
    } else {
      whenProjected = shortening;
    }

    consumer(FailureRule.DLQ).applyChunk(new ArrayList<>(chunk()));

    assertThat(entries)
        .singleElement()
        .satisfies(
            entry -> {
              assertThat(entry.fromOffset()).isEqualTo(GlobalOffset.of(11));
              assertThat(entry.toOffset()).isEqualTo(GlobalOffset.of(12));
              assertThat(entry.batchSize()).isEqualTo(2);
            });
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void underThrow_aListThatFailsLeavesAsItIs(boolean checked) {
    Exception failure = checked ? new IOException("list") : new Poison();
    List<EventEnvelope> chunk =
        listRunning(1, () -> ProjectionConsumerTest.<RuntimeException>raise(failure));

    assertThatThrownBy(() -> consumer(FailureRule.THROW).applyChunk(chunk)).isSameAs(failure);

    assertThat(calls).isEmpty();
  }

  /**
   * {@link #chunk()} as the list of an application, which runs {@code step} at the event {@code
   * at}.
   */
  private static List<EventEnvelope> listRunning(int at, Runnable step) {
    List<EventEnvelope> events = chunk();
    return new AbstractList<>() {
      @Override
      public EventEnvelope get(int index) {
        if (index == at) {
          step.run();
        }
        return events.get(index);
      }

      @Override
      public int size() {
        return events.size();
      }
    };
  }

  /** A clock that runs {@code step} at each reading. */
  private static Clock reading(Runnable step) {
    return new Clock() {
      @Override
      public Instant instant() {
        step.run();
        return NOW;
      }

      @Override
      public ZoneId getZone() {
        return ZoneOffset.UTC;
      }

      @Override
      public Clock withZone(ZoneId zone) {
        return this;
      }
    };
  }

  // ---- a chunk that outlasts its lease ----------------------------------------------------------

  @ParameterizedTest
  @EnumSource(
      value = FailureRule.class,
      names = {"SKIP", "DLQ"})
  void aChunkThatFailsUnderANewerLease_isNotGivenUp(FailureRule rule) {
    handlerFailures.add(new Poison());
    whenHandled = () -> epoch = 8;

    assertThat(consumer(rule).applyChunk(chunk())).isEqualTo(new ChunkOutcome.LeaseLost());

    assertThat(calls).containsExactly("held commit 2 events to 12 epoch 7");
    assertThat(messages(Level.WARN)).isEmpty();
    assertThat(messages(Level.INFO)).containsExactly(LATE);
  }

  private enum Lost {
    NO_LEASE,
    NEWER_LEASE,
    NEWER_TERM
  }

  private void lose(Lost lost, ProjectionConsumer consumer) {
    switch (lost) {
      case NO_LEASE -> leads = false;
      case NEWER_LEASE -> epoch = 8;
      case NEWER_TERM -> consumer.beginTerm();
    }
  }

  @ParameterizedTest
  @EnumSource(Lost.class)
  void aChunkThatFailsAtTheBoundAfterItsLease_doesNotHaltTheRun(Lost lost) {
    var consumer = consumer(FailureRule.HALT);
    handlerFailures.addAll(List.of(new Poison(), new Poison(), new Poison()));
    consumer.applyChunk(chunk());
    consumer.applyChunk(chunk());
    whenHandled = () -> lose(lost, consumer);

    assertThat(consumer.applyChunk(chunk())).isEqualTo(new ChunkOutcome.LeaseLost());

    assertThat(halts).isEmpty();
    assertThat(messages(Level.ERROR)).isEmpty();
    assertThat(messages(Level.INFO))
        .containsExactly(
            lost == Lost.NO_LEASE
                ? "Projection 'orders' lost leadership while the batch failed; not halting,"
                    + " abandoning batch and standing by"
                : LATE);
  }

  @ParameterizedTest
  @EnumSource(Lost.class)
  void aRejectionThatRepeatsAfterItsLease_doesNotHaltTheRun(Lost lost) {
    var consumer = consumer(FailureRule.HALT);
    commitFailures.addAll(List.of(fenced(Guard.OVERLAP), fenced(Guard.OVERLAP)));
    consumer.applyChunk(chunk());
    whenHandled = () -> lose(lost, consumer);

    assertThat(consumer.applyChunk(chunk())).isEqualTo(new ChunkOutcome.LeaseLost());

    assertThat(halts).isEmpty();
    assertThat(messages(Level.ERROR)).isEmpty();
  }

  @ParameterizedTest
  @EnumSource(
      value = Lost.class,
      names = {"NEWER_LEASE", "NEWER_TERM"})
  void aLateRejection_isNotCountedForTheNewerLease(Lost lost) {
    var consumer = consumer(FailureRule.HALT);
    commitFailures.addAll(List.of(fenced(Guard.OVERLAP), fenced(Guard.OVERLAP)));
    whenHandled = () -> lose(lost, consumer);
    assertThat(consumer.applyChunk(chunk())).isEqualTo(new ChunkOutcome.LeaseLost());
    whenHandled = () -> {};

    assertThat(consumer.applyChunk(chunk())).isInstanceOf(ChunkOutcome.Rejected.class);
  }

  /** A leadership that cannot be asked hides no halt. */
  @Test
  void aHalt_whenTheLeaseCannotBeLookedUp() {
    var failing = consumer(FailureRule.HALT);
    handlerFailures.addAll(List.of(new Poison(), new Poison(), new Poison()));
    failing.applyChunk(chunk());
    failing.applyChunk(chunk());
    whenHandled = () -> leadershipFailure = new Blip();
    assertThat(failing.applyChunk(chunk())).isInstanceOf(ChunkOutcome.Terminal.class);

    appender.list.clear();
    leadershipFailure = null;
    whenHandled = () -> {};
    var rejected = consumer(FailureRule.HALT);
    commitFailures.addAll(List.of(fenced(Guard.OVERLAP), fenced(Guard.OVERLAP)));
    rejected.applyChunk(chunk());
    whenHandled = () -> leadershipFailure = new Blip();
    assertThat(rejected.applyChunk(chunk())).isInstanceOf(ChunkOutcome.Terminal.class);
  }

  /** The late chunk runs beside the newer term, on a thread of its own. */
  @Test
  void aLateChunk_countsForTheTermItBeganIn() throws Exception {
    var consumer = consumer(FailureRule.HALT);
    var inFlight = new CountDownLatch(1);
    var release = new CountDownLatch(1);
    handlerFailures.addAll(List.of(new Blip(), new Blip()));
    whenHandled =
        () -> {
          whenHandled = () -> {};
          inFlight.countDown();
          awaitQuietly(release);
        };
    var lateOutcome = new AtomicReference<ChunkOutcome>();
    Thread late = Thread.ofVirtual().start(() -> lateOutcome.set(consumer.applyChunk(chunk())));
    assertThat(inFlight.await(10, TimeUnit.SECONDS)).isTrue();

    consumer.beginTerm();
    assertRetryAfter(20, consumer.applyChunk(chunk()));
    release.countDown();
    assertThat(late.join(Duration.ofSeconds(10))).isTrue();

    assertRetryAfter(20, lateOutcome.get());
    verify(health, times(1)).recordError(LEASE); // the newer term's own
    handlerFailures.add(new Blip());
    assertRetryAfter(40, consumer.applyChunk(chunk()));
  }

  private enum LateEnd {
    COMMITTED,
    ROW_HELD,
    NOT_SAVED
  }

  @ParameterizedTest
  @EnumSource(LateEnd.class)
  void aLateChunk_leavesTheHealthEntryAndTheCountsOfTheNewerTermAlone(LateEnd end) {
    var consumer = consumer(FailureRule.HALT);
    whenHandled = consumer::beginTerm;
    switch (end) {
      case COMMITTED -> {}
      case ROW_HELD -> commitFailures.add(rowHeld());
      case NOT_SAVED ->
          commitFailures.add(
              new ProjectionCheckpointSaveException(NAME, GlobalOffset.of(12), new Blip()));
    }
    consumer.applyChunk(chunk());
    whenHandled = () -> {};

    verify(health, never()).recordSuccess(any());
    verify(health, never()).recordError(any());
    assertThat(consumer.rowWaits()).isZero();
    commitFailures.add(rowHeld());
    assertRetryBackoff(((ChunkOutcome.RowHeld) consumer.applyChunk(chunk())).backoff(), 1000);
  }

  /** Another chunk of the term settles while the application's exception is asked for its cause. */
  @Test
  void noLockIsHeld_whileAnExceptionOfTheApplicationIsAskedForItsCause() {
    var consumer = consumer(FailureRule.HALT);
    var settled = new AtomicReference<Boolean>();
    whenHandled =
        () -> {
          whenHandled = () -> {};
          throw new IllegalStateException("asks") {
            @Override
            public synchronized Throwable getCause() {
              if (settled.get() == null) {
                settled.set(false);
                Thread other = Thread.ofVirtual().start(() -> consumer.applyChunk(chunk()));
                try {
                  settled.set(other.join(Duration.ofSeconds(5)));
                } catch (InterruptedException e) {
                  throw new AssertionError(e);
                }
              }
              return null;
            }
          };
        };

    consumer.applyChunk(chunk());

    assertThat(settled.get()).isTrue();
  }

  private static void awaitQuietly(CountDownLatch latch) {
    try {
      latch.await();
    } catch (InterruptedException e) {
      throw new IllegalStateException(e);
    }
  }

  // ---- the rule, the text of a failure ----------------------------------------------------------

  @ParameterizedTest
  @EnumSource(ProjectionErrorStrategy.class)
  void theRuleOfAStrategy_hasItsName(ProjectionErrorStrategy strategy) {
    assertThat(FailureRule.of(strategy).name()).isEqualTo(strategy.name());
  }

  @Test
  void aFailureWithoutAMessage_isDescribedByItsClass() {
    assertThat(ProjectionConsumer.describe(new IllegalStateException("why"))).isEqualTo("why");
    assertThat(ProjectionConsumer.describe(new IllegalStateException()))
        .isEqualTo("java.lang.IllegalStateException");
  }

  // ---- fixtures ---------------------------------------------------------------------------------

  private ProjectionConsumer consumer(FailureRule rule) {
    return consumer(rule, ProjectionDeliveryMode.AT_LEAST_ONCE_IDEMPOTENT);
  }

  private ProjectionConsumer consumer(FailureRule rule, ProjectionDeliveryMode mode) {
    var built = new AtomicReference<ProjectionConsumer>();
    var run =
        new ProjectionConsumer.Run() {
          @Override
          public boolean isRunning() {
            return running;
          }

          @Override
          public boolean halt(Runnable haltConsumer) {
            assertThat(appender.list).noneMatch(line -> line.getMessage().contains("halt"));
            if (ended) {
              return false;
            }
            haltConsumer.run();
            halts.add(built.get().terminalError());
            whenHalted.run();
            return true;
          }

          @Override
          public boolean hasEnded() {
            return ended;
          }

          @Override
          public void unlessEnded(Runnable record) {
            if (!ended) {
              record.run();
            }
          }

          @Override
          public <T> T heldFromClose(Supplier<T> write) {
            held = true;
            try {
              return write.get();
            } finally {
              held = false;
            }
          }
        };
    var leadership =
        new SubscriptionLeadership() {
          @Override
          public Optional<Lease> tryAcquire(SubscriptionName name) {
            throw new AssertionError("the consumer does not acquire");
          }

          @Override
          public Optional<Lease> current(SubscriptionName name) {
            assertThat(name).isEqualTo(LEASE);
            if (leadershipFailure != null) {
              throw leadershipFailure;
            }
            return leads ? Optional.of(new Lease(epoch)) : Optional.empty();
          }

          @Override
          public void resign(SubscriptionName name) {
            throw new AssertionError("the consumer does not resign");
          }

          @Override
          public void close() {
            // Holds nothing.
          }
        };
    Projection projection =
        new Projection() {
          @Override
          public void process(List<EventEnvelope> events) {
            throw new AssertionError("the consumer hands over a repository or null");
          }

          @Override
          public void process(List<EventEnvelope> events, ProjectionRepository repository) {
            repositoryHandedOver = repository;
            whenProjected.accept(events);
            whenHandled.run();
            throwNext(handlerFailures);
          }
        };
    built.set(
        new ProjectionConsumer(
            NAME,
            LEASE,
            projection,
            mode,
            ConsumerCheckpoint.of(NAME, positions, new ScriptedProcessor(), null),
            leadership,
            run,
            new ConsumerSettings(
                ProjectionBatching.DEFAULT,
                rule,
                BOUND,
                Duration.ofMillis(10),
                Duration.ofSeconds(1),
                Duration.ofMinutes(1),
                5),
            failure -> {
              whenClassified.run();
              return failure instanceof Poison
                  ? ProjectionErrorClass.POISON
                  : ProjectionErrorClass.TRANSIENT;
            },
            deadLetters,
            metrics,
            health,
            errorHandler,
            TimeSource.of(clock),
            log));
    return built.get();
  }

  /** Runs the updater, then throws the next scripted failure of a commit or an advance. */
  private final class ScriptedProcessor implements AtomicBatchProcessor {
    @Override
    public void executeAtomically(
        ProjectionName name,
        List<EventEnvelope> batch,
        GlobalOffset newOffset,
        long fencingEpoch,
        ProjectionUpdater updater,
        OffsetStore offsets) {
      calls.add(
          marked(
              "commit %d events to %d epoch %d"
                  .formatted(batch.size(), newOffset.value(), fencingEpoch)));
      if (batch.isEmpty()) {
        throwNext(advanceFailures);
        return;
      }
      whenCommitted.accept(batch);
      updater.update(mock(ProjectionRepository.class));
      throwNext(commitFailures);
    }
  }

  private String marked(String call) {
    return held ? "held " + call : call;
  }

  private static void throwNext(Deque<RuntimeException> failures) {
    if (!failures.isEmpty()) {
      throw failures.poll();
    }
  }

  private static void assertRetryAfter(long millis, ChunkOutcome outcome) {
    assertThat(outcome)
        .isInstanceOfSatisfying(
            ChunkOutcome.Retry.class,
            retry -> assertThat(retry.backoff()).isEqualTo(Duration.ofMillis(millis)));
  }

  /** The backoff of reads, saves and row waits: jittered between half of the step and all of it. */
  private static void assertRetryBackoff(Duration backoff, long stepMillis) {
    assertThat(backoff).isBetween(Duration.ofMillis(stepMillis / 2), Duration.ofMillis(stepMillis));
  }

  private static ProjectionCommitFencedException fenced(Guard guard) {
    return new ProjectionCommitFencedException(guard, "rejected");
  }

  private static CheckpointRowHeldException rowHeld() {
    return new CheckpointRowHeldException("row held", null);
  }

  private static RuntimeException outage() {
    return new RuntimeException(new SQLException("connection refused", "08001"));
  }

  private List<String> messages(Level level) {
    return appender.list.stream()
        .filter(event -> event.getLevel() == level)
        .map(ILoggingEvent::getFormattedMessage)
        .toList();
  }

  /** The events at the offsets 11 and 12. */
  private static List<EventEnvelope> chunk() {
    return List.of(event(11), event(12));
  }

  private static EventEnvelope event(long offset) {
    return new EventEnvelope(
        GlobalOffset.of(offset),
        StreamId.of(AggregateType.of("stream"), AggregateId.of("one")),
        new Version(offset),
        new EventType("Something"),
        new Something(),
        new EventMetadata(
            IdGenerator.generateEventId(),
            IdGenerator.generateCommandId(),
            null,
            CorrelationId.of("test"),
            null,
            null,
            NOW));
  }

  private record Something() implements DomainEvent {}
}
