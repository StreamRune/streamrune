package org.streamrune.runtime;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.EventStore;
import org.streamrune.core.StreamRuneMetrics;
import org.streamrune.core.projection.AtomicBatchProcessor;
import org.streamrune.core.projection.CheckpointTarget;
import org.streamrune.core.projection.OffsetStore;
import org.streamrune.core.projection.Projection;
import org.streamrune.core.projection.ProjectionBatching;
import org.streamrune.core.projection.ProjectionCheckpointSaveException;
import org.streamrune.core.projection.ProjectionDeliveryMode;
import org.streamrune.core.projection.ProjectionOptions;
import org.streamrune.core.projection.ProjectionRunner;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.LogSanitizer;
import org.streamrune.core.types.ProjectionName;
import org.streamrune.runtime.jdbc.CheckpointRowHeldException;

/**
 * A {@link ProjectionRunner} that catches up by polling the global event stream. Each fetched page
 * is handed to the projection in chunks of {@code batchSize} events, every chunk committed through
 * the {@link AtomicBatchProcessor}.
 *
 * <p>{@link #run(ProjectionName, Projection, ProjectionDeliveryMode)} drains until the projection
 * is caught up: it keeps fetching pages of up to {@code fetchSize} events and returns only when the
 * store has no more events past the projection's checkpoint — a projection that is many pages
 * behind catches up in a single call.
 *
 * <p>The processor is required: {@code JdbcProjectionRepository} for {@code TRANSACTIONAL_LOCAL} /
 * {@code EXTERNAL_EFFECT} projections, {@link AtomicBatchProcessor#nonAtomicAtLeastOnce()} for a
 * runner of {@code AT_LEAST_ONCE_IDEMPOTENT} ones. The offset store must read the checkpoint that
 * processor advances: for a {@code JdbcProjectionRepository}, {@code PostgresReadModelCheckpoints}
 * on the same {@code DataSource} (a {@code PostgresReadModelStore} hands out the pair), never a
 * {@code PostgresOffsetStore}. The commit is unfenced (epoch 0) — this runner has no leadership.
 *
 * <p><b>Routing.</b> {@link #run(ProjectionName, Projection, ProjectionDeliveryMode,
 * CheckpointTarget)} runs a projection on a {@link CheckpointTarget} instead of the runner's own
 * pair: its position is read from the target's checkpoints and every batch commits through the
 * target's processor, which is also the processor its mode is checked against. The runner's own
 * offset store is not read for it. {@link #reset(ProjectionName, CheckpointTarget)} rewinds a
 * projection's checkpoint in a target, whether or not it has run here.
 *
 * <p>Under a non-transactional processor ({@code nonAtomicAtLeastOnce()} or {@code
 * PostgresSubscriptionCheckpointProcessor}) a checkpoint save that fails after the batch was
 * applied ({@link ProjectionCheckpointSaveException}) is retried inside {@code run()}: the runner
 * backs off (100 ms doubling to 60 s) and re-reads from the un-advanced checkpoint, so the
 * idempotent projection applies the batch again. It is never skipped and never dead-lettered.
 *
 * @deprecated use {@link MultiProjectionRunner} for a projection that keeps running; it takes one
 *     registration or many. Nothing replaces a {@code run} that returns once the projection has
 *     read the whole stream and throws its failure, as a one-time job or a test uses it. Keep this
 *     class for that; it works in all of 1.x.
 */
@Deprecated(since = "1.1.0")
public final class PollingProjectionRunner implements ProjectionRunner {

  private static final Logger logger = LoggerFactory.getLogger(PollingProjectionRunner.class);

  /**
   * Backoff bounds for a failed checkpoint save. 100 ms, not the continuous runner's 1 s: this is
   * the unit-test and batch-job runner.
   */
  private static final Duration SAVE_RETRY_INITIAL_BACKOFF = Duration.ofMillis(100);

  private static final Duration SAVE_RETRY_MAX_BACKOFF = Duration.ofSeconds(60);

  private static final String RUNNER_NAME = "PollingProjectionRunner";

  private final EventStore eventStore;

  /** What counts as history for a projection that states no start is older than this. */
  private final Instant built = Instant.now();

  // The runner's own pair: the offset store and processor it was built with.
  private final OffsetStore offsetStore;
  private final AtomicBatchProcessor atomicProcessor;
  private final int fetchSize;
  private final int batchSize;
  private final StreamRuneMetrics metrics;
  // The checkpoint each projection last ran on, so reset() rewinds it where its run reads it.
  private final Map<ProjectionName, ConsumerCheckpoint> lastRunCheckpoints =
      new ConcurrentHashMap<>();
  // The projections this runner has run: the first cycle of each reports a start not applied.
  private final Set<ProjectionName> seen = ConcurrentHashMap.newKeySet();

  /**
   * Creates a new runner with no metrics collector.
   *
   * @param eventStore the event store to read from
   * @param offsetStore the offset store for checkpoint tracking
   * @param fetchSize how many events to fetch from the store per poll cycle
   * @param batchSize how many events to group into a single batch for the projection; one above
   *     {@code fetchSize} logs one WARN, because a batch holds at most the events of one fetch
   * @param atomicProcessor the atomic batch processor: a {@code JdbcProjectionRepository}, which
   *     runs a transactional projection's update and the offset save in one transaction, or {@link
   *     AtomicBatchProcessor#nonAtomicAtLeastOnce()} for a runner of {@code
   *     AT_LEAST_ONCE_IDEMPOTENT} projections
   */
  public PollingProjectionRunner(
      EventStore eventStore,
      OffsetStore offsetStore,
      int fetchSize,
      int batchSize,
      AtomicBatchProcessor atomicProcessor) {
    this(eventStore, offsetStore, fetchSize, batchSize, atomicProcessor, StreamRuneMetrics.NOOP);
  }

  /**
   * Creates a new runner with an explicit atomic batch processor and a metrics collector. The
   * runner records processed/failed counts and processing duration per batch, tagged with the
   * projection name.
   *
   * @param eventStore the event store to read from
   * @param offsetStore the offset store for checkpoint tracking
   * @param fetchSize how many events to fetch from the store per poll cycle
   * @param batchSize how many events to group into a single batch for the projection; one above
   *     {@code fetchSize} logs one WARN, because a batch holds at most the events of one fetch
   * @param atomicProcessor the atomic batch processor: a {@code JdbcProjectionRepository} or {@link
   *     AtomicBatchProcessor#nonAtomicAtLeastOnce()}
   * @param metrics the metrics collector; {@link StreamRuneMetrics#NOOP} records nothing, not
   *     {@code null}
   */
  public PollingProjectionRunner(
      EventStore eventStore,
      OffsetStore offsetStore,
      int fetchSize,
      int batchSize,
      AtomicBatchProcessor atomicProcessor,
      StreamRuneMetrics metrics) {
    if (eventStore == null) {
      throw new IllegalArgumentException("eventStore is required");
    }
    if (offsetStore == null) {
      throw new IllegalArgumentException("offsetStore is required");
    }
    if (fetchSize <= 0) {
      throw new IllegalArgumentException("fetchSize must be positive");
    }
    if (batchSize <= 0) {
      throw new IllegalArgumentException("batchSize must be positive");
    }
    if (atomicProcessor == null) {
      throw new IllegalArgumentException("atomicProcessor is required");
    }
    this.eventStore = eventStore;
    this.offsetStore = offsetStore;
    this.atomicProcessor = atomicProcessor;
    this.fetchSize = fetchSize;
    this.batchSize = batchSize;
    this.metrics =
        GuardedMetrics.of(Objects.requireNonNull(metrics, "metrics is required"), RUNNER_NAME);
    ProjectionBatchingWarning.log(
        logger, RUNNER_NAME, new ProjectionBatching(batchSize, fetchSize));
  }

  @Override
  public void run(
      ProjectionName projectionName, Projection projection, ProjectionDeliveryMode mode) {
    run(projectionName, projection, mode, ownCheckpoint(projectionName), ProjectionOptions.DEFAULT);
  }

  /**
   * Catches the projection up like {@link #run(ProjectionName, Projection,
   * ProjectionDeliveryMode)}, reading its position from {@code target}'s checkpoints and committing
   * every batch through {@code target}'s processor; the runner's own pair is not used.
   *
   * @throws IllegalArgumentException if {@code target} is {@code null}, or its processor refuses
   *     the projection's name or mode
   */
  @Override
  public void run(
      ProjectionName projectionName,
      Projection projection,
      ProjectionDeliveryMode mode,
      CheckpointTarget target) {
    run(
        projectionName,
        projection,
        mode,
        ConsumerCheckpoint.ofTarget(
            projectionName, target, RUNNER_NAME, "run(name, projection, mode)"),
        ProjectionOptions.DEFAULT);
  }

  /**
   * Runs the projection like the other {@code run} methods, with the start position and the sizes
   * {@code options} states. The first cycle records the start before it reads; a later one goes on
   * from the checkpoint.
   *
   * @param target the checkpoints of this projection, or {@code null} for the runner's own pair
   * @param options the settings of this projection; {@code null} states nothing
   * @throws SubscriptionStartRefusedException when the projection has never begun and may not begin
   *     as it is registered: it has external effects, states no start and the store holds history,
   *     or it states {@code HEAD} and the head cannot be read or recorded. Nothing was processed
   */
  @Override
  public void run(
      ProjectionName projectionName,
      Projection projection,
      ProjectionDeliveryMode mode,
      CheckpointTarget target,
      ProjectionOptions options) {
    run(
        projectionName,
        projection,
        mode,
        target == null
            ? ownCheckpoint(projectionName)
            : ConsumerCheckpoint.ofTarget(
                projectionName, target, RUNNER_NAME, "run(name, projection, mode)"),
        options == null ? ProjectionOptions.DEFAULT : options);
  }

  private void run(
      ProjectionName projectionName,
      Projection projection,
      ProjectionDeliveryMode mode,
      ConsumerCheckpoint checkpoint,
      ProjectionOptions options) {
    // A name the processor cannot store read models under fails before any event is read.
    checkpoint.requireNameFits();
    var verdict =
        ProjectionDeliveryPolicy.require(
            projection,
            mode,
            checkpoint.processor(),
            RUNNER_NAME,
            projectionName.value(),
            checkpoint.targetName());
    lastRunCheckpoints.put(projectionName, checkpoint);
    logger.info(
        "Projection '{}' delivery mode {} on {} — {}",
        LogSanitizer.sanitizeForLog(projectionName.value()),
        mode,
        checkpoint.label(),
        verdict.describe());
    recordDeliveryMode(projectionName, mode);
    ProjectionBatching sizes =
        options.batching().orElseGet(() -> new ProjectionBatching(batchSize, fetchSize));
    var start =
        SubscriptionStart.ofProjection(
            projectionName,
            options.startAt().orElse(null),
            mode,
            eventStore,
            checkpoint.checkpoints(),
            built);
    if (seen.add(projectionName)) {
      options.batching().ifPresent(own -> ProjectionBatchingWarning.log(logger, RUNNER_NAME, own));
    } else {
      start.quietly();
    }
    start.decideBeforeLease();
    int consecutiveSaveFailures = 0;
    while (true) {
      GlobalOffset lastOffset = start.decideUnderLeaseAt(checkpoint.position());
      var events = eventStore.readGlobalStream(lastOffset, sizes.fetchSize());
      if (events.isEmpty()) {
        return;
      }

      boolean reReadFromCheckpoint = false;
      int batchSize = sizes.batchSize();
      for (int i = 0; i < events.size() && !reReadFromCheckpoint; i += batchSize) {
        var batch = events.subList(i, Math.min(i + batchSize, events.size()));
        try {
          processBatch(checkpoint, projectionName, projection, mode, batch);
          consecutiveSaveFailures = 0;
        } catch (CheckpointRowHeldException held) {
          // Another transaction holds the checkpoint row and nothing ran: read again until it ends.
          consecutiveSaveFailures++;
          long backoffMillis = saveRetryBackoffMillis(consecutiveSaveFailures);
          logger.warn(
              "Projection '{}' waits for its checkpoint row; reading again from the checkpoint"
                  + " after {}ms: {}",
              LogSanitizer.sanitizeForLog(projectionName.value()),
              backoffMillis,
              held.getMessage());
          if (!sleptThrough(backoffMillis)) {
            return;
          }
          reReadFromCheckpoint = true;
        } catch (ProjectionCheckpointSaveException saveFailed) {
          // Applied, not checkpointed, store unavailable — back off and re-read from the
          // un-advanced checkpoint; the idempotent projection applies the batch again.
          consecutiveSaveFailures++;
          long backoffMillis = saveRetryBackoffMillis(consecutiveSaveFailures);
          logger.warn(
              "Projection '{}' applied the batch up to {} but the checkpoint save failed; re-reading"
                  + " from the checkpoint after {}ms: {}",
              LogSanitizer.sanitizeForLog(projectionName.value()),
              saveFailed.offset().value(),
              backoffMillis,
              String.valueOf(saveFailed.getCause()));
          if (!sleptThrough(backoffMillis)) {
            return;
          }
          reReadFromCheckpoint = true;
        }
      }

      // A short page is not the end of the stream: a store may return fewer events than asked
      // for while more are committed, and readGlobalStream withholds everything from the append
      // still in flight at the tail onwards. The offset advanced past this page, so the loop reads
      // again from there and returns only when a read yields nothing (the isEmpty() check above),
      // which keeps this method's catch-up-in-a-single-call contract.
    }
  }

  private static long saveRetryBackoffMillis(int consecutiveFailures) {
    return ResilientPollLoop.backoffDelay(
            SAVE_RETRY_INITIAL_BACKOFF, SAVE_RETRY_MAX_BACKOFF, consecutiveFailures)
        .toMillis();
  }

  /** Sleeps; {@code false}, with the interrupt flag set again, when it was interrupted. */
  private static boolean sleptThrough(long millis) {
    try {
      Thread.sleep(millis);
      return true;
    } catch (InterruptedException _) {
      Thread.currentThread().interrupt();
      return false;
    }
  }

  private void processBatch(
      ConsumerCheckpoint checkpoint,
      ProjectionName projectionName,
      Projection projection,
      ProjectionDeliveryMode mode,
      List<EventEnvelope> batch) {
    GlobalOffset newOffset = batch.getLast().globalOffset();
    long start = System.nanoTime();
    try {
      // Only a registration that writes through the handed repository has a read model in the
      // processor's store to prepare.
      boolean writesReadModel = mode.writesInCheckpointTransaction();
      checkpoint.commit(
          batch,
          newOffset,
          // Single-runner mode: no leadership on this runner, so the commit is unfenced by
          // design.
          0L,
          // Only a TRANSACTIONAL_LOCAL / EXTERNAL_EFFECT registration may write inside the
          // processor's transaction; an AT_LEAST_ONCE_IDEMPOTENT one is handed null.
          txRepository -> projection.process(batch, writesReadModel ? txRepository : null),
          writesReadModel);
      recordProcessed(projectionName, batch.size());
    } catch (RuntimeException e) {
      recordFailed(projectionName);
      throw e;
    } finally {
      recordDuration(projectionName, System.nanoTime() - start);
    }
  }

  /**
   * Records {@code count} processed events; metric failures never disrupt projection processing.
   */
  private void recordProcessed(ProjectionName projectionName, int count) {
    for (int i = 0; i < count; i++) {
      metrics.recordProjectionProcessed(projectionName);
    }
  }

  private void recordFailed(ProjectionName projectionName) {
    metrics.recordProjectionFailed(projectionName);
  }

  /** Records the delivery-mode gauge; metric failures never disrupt projection processing. */
  private void recordDeliveryMode(ProjectionName projectionName, ProjectionDeliveryMode mode) {
    metrics.recordProjectionDeliveryMode(projectionName, mode);
  }

  private void recordDuration(ProjectionName projectionName, long durationNanos) {
    metrics.recordProjectionDuration(projectionName, durationNanos);
  }

  /**
   * Rewinds the projection's checkpoint where its last run on this instance read it: the target's
   * checkpoints after a {@link #run(ProjectionName, Projection, ProjectionDeliveryMode,
   * CheckpointTarget) routed run}, otherwise the runner's own offset store. It knows only the
   * projections that have run on this instance: a routed projection that has not run here yet (a
   * fresh process rebuilding before its first run) would be rewound in the runner's own offset
   * store, where it has no checkpoint — reset it with {@link #reset(ProjectionName,
   * CheckpointTarget)}. The rewind uses the unguarded {@link OffsetStore#reset} ({@code
   * saveOffset(initial())} would be no-op'd by the monotonic guard) and is read back, so a reset
   * that returns without rewinding fails loudly.
   *
   * @throws IllegalStateException if the checkpoint is not at {@link GlobalOffset#initial()} after
   *     the reset
   */
  @Override
  public void reset(ProjectionName projectionName) {
    lastRunCheckpoints.getOrDefault(projectionName, ownCheckpoint(projectionName)).reset();
  }

  /**
   * Rewinds the projection's checkpoint in {@code target}'s checkpoints, whether or not it has run
   * on this instance; the runner's own offset store is not touched. Unguarded and read back like
   * {@link #reset(ProjectionName)}.
   *
   * @throws IllegalArgumentException if {@code target} is {@code null}
   * @throws IllegalStateException if the checkpoint is not at {@link GlobalOffset#initial()} after
   *     the reset
   */
  @Override
  public void reset(ProjectionName projectionName, CheckpointTarget target) {
    ConsumerCheckpoint.ofTarget(projectionName, target, RUNNER_NAME, "reset(name)").reset();
  }

  /** The projection's checkpoint in the runner's own pair. */
  private ConsumerCheckpoint ownCheckpoint(ProjectionName projectionName) {
    return ConsumerCheckpoint.of(projectionName, offsetStore, atomicProcessor, null);
  }
}
