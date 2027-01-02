package org.streamrune.runtime;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Supplier;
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
import org.streamrune.core.projection.ProjectionErrorClassifier;
import org.streamrune.core.projection.ProjectionOptions;
import org.streamrune.core.projection.ProjectionRunner;
import org.streamrune.core.subscription.SubscriptionLeadership;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.LogSanitizer;
import org.streamrune.core.types.ProjectionName;
import org.streamrune.core.types.SubscriptionName;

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
   * Backoff bounds for a failed checkpoint save and a held checkpoint row. 100 ms, not the
   * continuous runner's 1 s: this is the unit-test and batch-job runner.
   */
  private static final Duration RETRY_INITIAL_BACKOFF = Duration.ofMillis(100);

  private static final Duration RETRY_MAX_BACKOFF = Duration.ofSeconds(60);

  private static final String RUNNER_NAME = "PollingProjectionRunner";

  private final EventStore eventStore;

  /** What counts as history for a projection that states no start is older than this. */
  private final Instant built = Instant.now();

  // The runner's own pair: the offset store and processor it was built with.
  private final OffsetStore offsetStore;
  private final AtomicBatchProcessor atomicProcessor;
  private final int fetchSize;
  private final int batchSize;
  private final ProjectionRunnerMetrics runnerMetrics;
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
    this.runnerMetrics = new ProjectionRunnerMetrics(metrics, new DeadLetterBacklog(null), logger);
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
    runnerMetrics.recordDeliveryMode(projectionName, mode);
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
    var consumer =
        new ProjectionConsumer(
            projectionName,
            SubscriptionName.of(projectionName.value()),
            projection,
            mode,
            checkpoint,
            SubscriptionLeadership.NOOP,
            new CallersRun(),
            new ConsumerSettings(
                sizes,
                FailureRule.THROW,
                1, // a failed batch is not tried again
                Duration.ZERO,
                RETRY_INITIAL_BACKOFF,
                RETRY_MAX_BACKOFF,
                1), // without effect: the reads are those of this method
            ProjectionErrorClassifier.DEFAULT,
            null,
            runnerMetrics,
            null,
            null,
            TimeSource.of(null),
            logger);
    start.decideBeforeLease();
    while (true) {
      GlobalOffset after = start.decideUnderLeaseAt(checkpoint.position());
      List<EventEnvelope> page =
          EventPages.copyOf(eventStore.readGlobalStream(after, sizes.fetchSize()));
      // Only an empty page is the end of the stream. A short one is not: a store may return fewer
      // events than asked for while more are committed, and readGlobalStream withholds everything
      // from the append still in flight at the tail onwards.
      if (page.isEmpty() || !applied(consumer, page, sizes.batchSize())) {
        return;
      }
    }
  }

  /**
   * Applies {@code page} chunk by chunk. After a held row or a failed save it waits, and leaves the
   * rest to be read again.
   *
   * @return {@code false} when the caller was interrupted in a wait
   */
  private static boolean applied(ProjectionConsumer consumer, List<EventEnvelope> page, int size) {
    for (int i = 0; i < page.size(); i += size) {
      switch (consumer.applyChunk(page.subList(i, Math.min(i + size, page.size())))) {
        case ChunkOutcome.Committed _ -> {}
        case ChunkOutcome.RowHeld held -> {
          return sleptThrough(held.backoff());
        }
        case ChunkOutcome.Retry retry -> {
          return sleptThrough(retry.backoff());
        }
        // This runner has no lease and nothing stops it, and the consumer throws every other
        // failure.
        case ChunkOutcome.GivenUp _,
            ChunkOutcome.Rejected _,
            ChunkOutcome.LeaseLost _,
            ChunkOutcome.Stopping _,
            ChunkOutcome.Terminal _ ->
            throw new IllegalStateException("A chunk of a polled projection cannot end this way");
      }
    }
    return true;
  }

  /** Sleeps; {@code false}, with the interrupt flag set again, when it was interrupted. */
  private static boolean sleptThrough(Duration wait) {
    try {
      Thread.sleep(wait);
      return true;
    } catch (InterruptedException _) {
      Thread.currentThread().interrupt();
      return false;
    }
  }

  /**
   * One call of {@code run}. The thread is its caller's: nothing stops the call but the caller's
   * own interrupt, from which nothing is held back, and no health entry shows it.
   */
  private static final class CallersRun implements ProjectionConsumer.Run {
    @Override
    public boolean isRunning() {
      return true;
    }

    @Override
    public boolean halt(Runnable haltConsumer) {
      haltConsumer.run();
      return true;
    }

    @Override
    public boolean hasEnded() {
      return false; // who asks is the thread of the run
    }

    @Override
    public void unlessEnded(Runnable record) {
      // The projection has no health entry here.
    }

    @Override
    public <T> T heldFromClose(Supplier<T> write) {
      return write.get();
    }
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
