package org.streamrune.runtime;

import static org.streamrune.runtime.RunnerLeaseRole.consumerName;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Supplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.streamrune.core.EventStore;
import org.streamrune.core.StreamRuneMetrics;
import org.streamrune.core.projection.AtomicBatchProcessor;
import org.streamrune.core.projection.CheckpointTarget;
import org.streamrune.core.projection.OffsetStore;
import org.streamrune.core.projection.Projection;
import org.streamrune.core.projection.ProjectionBatching;
import org.streamrune.core.projection.ProjectionDeadLetterStore;
import org.streamrune.core.projection.ProjectionDeliveryMode;
import org.streamrune.core.projection.ProjectionErrorClassifier;
import org.streamrune.core.projection.ProjectionErrorStrategy;
import org.streamrune.core.projection.ProjectionOptions;
import org.streamrune.core.projection.ProjectionRunner;
import org.streamrune.core.subscription.AppendSignal;
import org.streamrune.core.subscription.EventListener;
import org.streamrune.core.subscription.EventSubscription;
import org.streamrune.core.subscription.SubscriptionConfig;
import org.streamrune.core.subscription.SubscriptionLeadership;
import org.streamrune.core.subscription.SubscriptionLifecycle;
import org.streamrune.core.tracing.StreamRuneTracing;
import org.streamrune.core.tracing.TracingArea;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.LogSanitizer;
import org.streamrune.core.types.ProjectionName;

/**
 * A projection runner that first catches up from the last stored offset, then seamlessly
 * transitions to live mode via an EventSubscription.
 *
 * <p>Phase 1: Catch-up - polls from last known offset until no more events
 *
 * <p>Phase 2: Live - subscribes to new events and processes them in real-time
 *
 * <p><b>Checkpoints.</b> A run reads its position from, and commits every batch through, one pair:
 * the {@link CheckpointTarget} handed to {@link #run(ProjectionName, Projection,
 * ProjectionDeliveryMode, CheckpointTarget)} — a {@code ReadModelStore}'s, or the event store's
 * subscription checkpoint — or else the {@code offsetStore} and {@code atomicProcessor} the runner
 * was built with. A runner built without that pair runs only on a target.
 *
 * <p><b>Important:</b> Each instance supports only one concurrent projection. Calling {@link
 * #run(ProjectionName, Projection, ProjectionDeliveryMode)} while another projection is running
 * throws {@link IllegalStateException}. Create one runner per projection when running multiple
 * projections.
 */
public final class ContinuousProjectionRunner implements ProjectionRunner, AutoCloseable {

  private static final Logger logger = LoggerFactory.getLogger(ContinuousProjectionRunner.class);

  private static final String RUNNER_NAME = "ContinuousProjectionRunner";

  private final EventStore eventStore;
  private final int fetchSize;
  private final int batchSize;
  private final SubscriptionConfig subscriptionConfig;
  private final SubscriptionFactory subscriptionFactory;
  private final Consumer<Throwable> errorHandler;
  // The pair the runner was built with and the name of the checkpoint target it came from. The pair
  // is null when the runner was built without one: every run() then brings its own
  // CheckpointTarget.
  private final OffsetStore offsetStore;
  private final AtomicBatchProcessor atomicProcessor;
  private final String checkpointTargetName;
  // The checkpoint of the current or, between runs, the last run, for reset(name) alone: it rewinds
  // in the same store. Null before the first run. A run hands its checkpoint down as a parameter
  // instead of reading this field: a live batch may outlast close(), and the next run repoints the
  // field to another projection while that batch still has to commit.
  private volatile ConsumerCheckpoint runCheckpoint;
  private final ProjectionErrorStrategy errorStrategy;
  private final ProjectionDeadLetterStore deadLetterStore;
  private final ProjectionRunnerMetrics runnerMetrics;
  private final SubscriptionLeadership leadership;
  // Wakes the live subscription this runner builds itself; NOOP: it polls on its interval alone.
  private final AppendSignal appendSignal;
  private final ProjectionErrorClassifier classifier;
  private final SubscriptionHealthContributor healthContributor;
  private final StreamRuneTracing tracing;
  // Read-path retry tunables — production defaults below; package-private builder overrides keep
  // the read-poison test fast without slowing production backoff.
  private final Duration readRetryInitialBackoff;
  private final Duration readRetryMaxBackoff;
  private final int maxReadPoisonRetries;
  // Failures in a row of one batch before HALT stops the runner and SKIP or DLQ gives a transient
  // failure up, and the unit of the waits between them.
  private final int maxConsecutiveErrors;
  private final Duration errorBackoffUnit;
  // The clock the builder was given (null: none), handed on to the live subscription, and the time
  // it gives: a dead-letter entry's timestamp, a batch's duration.
  private final Clock clock;

  /** What counts as history for a projection that states no start is older than this. */
  private final Instant built;

  private final TimeSource time;
  // The whole run()/stop lifecycle in ONE atomic slot — see RunSlot. A plain `running` flag would
  // lose a stop that lands before run() wins its start CAS: the CAS would overwrite it, and the
  // projection would run on through resources its owner is closing.
  private final AtomicReference<RunSlot> slot = new AtomicReference<>(RunSlot.FREE);
  // The consumer of the current run or, between runs, of the last one: state() and lastError() are
  // its own, so nothing of one run is left for the next. Null before the first run. A run that
  // returns on a held stop does not take the place of one that failed.
  private volatile ProjectionConsumer reported;

  // Where the projection of the current — or, between runs, the last — run starts, for awaitBegun;
  // set like the checkpoint. Null before the first run.
  private volatile RunStart runStart;

  /** The start of the projection a run drives. */
  private record RunStart(ProjectionName name, SubscriptionStart start) {}

  /** Where the runner stands in its run()/stop lifecycle. */
  private enum Phase {
    /** No run() holds the runner and no stop is waiting. */
    FREE,
    /**
     * No run() holds the runner, but a stop arrived: the next run() takes it and returns without
     * reading anything. This is what makes "hand run() to a fresh thread, then stop" safe — the
     * stop may reach the runner before that thread does.
     */
    STOP_HELD,
    /** A run() holds the runner and has not been told to stop. */
    RUNNING,
    /**
     * A run() holds the runner and has been told to stop (or is already on its way out); its loops
     * wind down and its finally releases the runner back to {@link #FREE}, consuming the stop.
     */
    STOPPING
  }

  /**
   * One atomic snapshot of the lifecycle: the phase plus, while a run() holds the runner, the
   * thread running it and the latch it counts down on exit. Claiming the runner swaps in the whole
   * slot in one CAS, so the run's thread and latch are published together with its claim (a close()
   * never sees a claimed run it cannot interrupt and join), and a stop applies to exactly the phase
   * it observed: it either targets the run holding the runner or is held for the next one, never
   * lost in between.
   */
  private record RunSlot(
      Phase phase, Thread thread, CountDownLatch done, InterruptDeferral interrupts) {
    static final RunSlot FREE = new RunSlot(Phase.FREE, null, null, null);
    static final RunSlot STOP_HELD = new RunSlot(Phase.STOP_HELD, null, null, null);

    /** The slot after an owner's stop: a running run is told to stop, an idle runner holds it. */
    RunSlot afterStopRequest() {
      return switch (phase) {
        case FREE -> STOP_HELD;
        case RUNNING -> new RunSlot(Phase.STOPPING, thread, done, interrupts);
        case STOP_HELD, STOPPING -> this;
      };
    }

    /**
     * The slot after the run stops itself (a halt, or its own exit): only a running run changes — a
     * self-stop is never held, so a late one cannot cancel the next run.
     */
    RunSlot afterRunStops() {
      return phase == Phase.RUNNING ? new RunSlot(Phase.STOPPING, thread, done, interrupts) : this;
    }
  }

  ContinuousProjectionRunner(
      EventStore eventStore,
      OffsetStore offsetStore,
      int fetchSize,
      int batchSize,
      SubscriptionConfig subscriptionConfig,
      SubscriptionFactory subscriptionFactory,
      Consumer<Throwable> errorHandler,
      AtomicBatchProcessor atomicProcessor,
      ProjectionErrorStrategy errorStrategy,
      ProjectionDeadLetterStore deadLetterStore,
      StreamRuneMetrics metrics,
      SubscriptionLeadership leadership,
      ProjectionErrorClassifier classifier,
      SubscriptionHealthContributor healthContributor,
      Duration readRetryInitialBackoff,
      Duration readRetryMaxBackoff,
      int maxReadPoisonRetries,
      int maxConsecutiveErrors,
      Duration errorBackoffUnit,
      Clock clock,
      StreamRuneTracing tracing,
      String checkpointTargetName,
      AppendSignal appendSignal,
      DeadLetterBacklog deadLetterBacklog) {
    if (eventStore == null) {
      throw new IllegalArgumentException("eventStore is required");
    }
    if (fetchSize <= 0) {
      throw new IllegalArgumentException("fetchSize must be positive");
    }
    if (batchSize <= 0) {
      throw new IllegalArgumentException("batchSize must be positive");
    }
    if ((offsetStore == null) != (atomicProcessor == null)) {
      throw new IllegalArgumentException(
          "offsetStore and atomicProcessor are a pair: set both, or neither");
    }
    this.eventStore = eventStore;
    this.fetchSize = fetchSize;
    this.batchSize = batchSize;
    this.subscriptionConfig = subscriptionConfig;
    this.subscriptionFactory = subscriptionFactory;
    this.errorHandler = errorHandler;
    this.offsetStore = offsetStore;
    this.atomicProcessor = atomicProcessor;
    this.checkpointTargetName = checkpointTargetName;
    this.errorStrategy = errorStrategy != null ? errorStrategy : ProjectionErrorStrategy.HALT;
    this.deadLetterStore = deadLetterStore;
    this.runnerMetrics =
        new ProjectionRunnerMetrics(
            metrics,
            deadLetterBacklog != null ? deadLetterBacklog : new DeadLetterBacklog(deadLetterStore),
            logger);
    this.leadership = Objects.requireNonNull(leadership, "leadership is required");
    this.classifier = classifier != null ? classifier : ProjectionErrorClassifier.DEFAULT;
    this.healthContributor =
        Objects.requireNonNull(healthContributor, "healthContributor is required");
    this.tracing = Objects.requireNonNull(tracing, "tracing is required");
    this.readRetryInitialBackoff =
        readRetryInitialBackoff != null ? readRetryInitialBackoff : READ_RETRY_INITIAL_BACKOFF;
    this.readRetryMaxBackoff =
        readRetryMaxBackoff != null ? readRetryMaxBackoff : READ_RETRY_MAX_BACKOFF;
    this.maxReadPoisonRetries =
        maxReadPoisonRetries > 0 ? maxReadPoisonRetries : DEFAULT_MAX_READ_POISON_RETRIES;
    this.maxConsecutiveErrors = maxConsecutiveErrors;
    this.errorBackoffUnit = errorBackoffUnit;
    this.clock = clock;
    this.time = TimeSource.of(clock);
    this.built = time.instant();
    this.appendSignal = Objects.requireNonNull(appendSignal, "appendSignal is required");
  }

  @Override
  public void run(
      ProjectionName projectionName, Projection projection, ProjectionDeliveryMode mode) {
    run(
        projectionName,
        projection,
        mode,
        ownCheckpointOrRefuse(projectionName),
        ProjectionOptions.DEFAULT);
  }

  /**
   * Runs the projection like {@link #run(ProjectionName, Projection, ProjectionDeliveryMode)},
   * reading its position from {@code target}'s checkpoints and committing every batch — catch-up
   * and live — through {@code target}'s processor; the runner's own pair, if it has one, is not
   * used. The target's processor is the one the name, the mode and (under real leadership) the
   * fencing are checked against, before the runner is claimed. {@link #reset(ProjectionName)}
   * afterwards rewinds the target's checkpoints.
   *
   * @throws IllegalArgumentException if {@code target} is {@code null}, its processor refuses the
   *     projection's name or mode, or it cannot fence the checkpoint under this runner's real
   *     leadership
   * @throws IllegalStateException if the runner is already running
   */
  @Override
  public void run(
      ProjectionName projectionName,
      Projection projection,
      ProjectionDeliveryMode mode,
      CheckpointTarget target) {
    runOnTarget(projectionName, projection, mode, target, ProjectionOptions.DEFAULT);
  }

  /**
   * Runs the projection like {@link #run(ProjectionName, Projection, ProjectionDeliveryMode,
   * CheckpointTarget)}, with the start position and the sizes {@code options} states. The start is
   * recorded in the checkpoints this run commits to, before the first read; a store that does not
   * answer is asked again with the backoff of a failed read, and nothing is processed meanwhile.
   *
   * @param target the checkpoints of this run, or {@code null} for the runner's own pair
   * @param options the settings of this run; {@code null} states nothing
   * @throws SubscriptionStartRefusedException when the projection has never begun and may not begin
   *     as it is registered: it has external effects, states no start and the store holds history,
   *     or it states {@code HEAD} and the head cannot be read or recorded. Nothing was processed;
   *     the runner is in {@link ProjectionState#ERROR} and the projection's health is {@code DOWN}
   */
  @Override
  public void run(
      ProjectionName projectionName,
      Projection projection,
      ProjectionDeliveryMode mode,
      CheckpointTarget target,
      ProjectionOptions options) {
    ProjectionOptions settings = options == null ? ProjectionOptions.DEFAULT : options;
    if (target == null) {
      run(projectionName, projection, mode, ownCheckpointOrRefuse(projectionName), settings);
    } else {
      runOnTarget(projectionName, projection, mode, target, settings);
    }
  }

  private void runOnTarget(
      ProjectionName projectionName,
      Projection projection,
      ProjectionDeliveryMode mode,
      CheckpointTarget target,
      ProjectionOptions options) {
    var routed =
        ConsumerCheckpoint.ofTarget(
            projectionName, target, RUNNER_NAME, "run(name, projection, mode)");
    // The build-time fencing check covered only the runner's own processor.
    ProjectionFencingPolicy.requireFencingCapable(
        leadership, routed.processor(), RUNNER_NAME, projectionName.value(), routed.targetName());
    run(projectionName, projection, mode, routed, options);
  }

  /**
   * The projection's checkpoint in the runner's own pair, or the refusal naming both ways to give
   * this run one.
   */
  private ConsumerCheckpoint ownCheckpointOrRefuse(ProjectionName projectionName) {
    if (offsetStore != null) {
      return ConsumerCheckpoint.of(
          projectionName, offsetStore, atomicProcessor, checkpointTargetName);
    }
    throw new IllegalArgumentException(
        RUNNER_NAME
            + " projection '"
            + LogSanitizer.sanitizeForLog(projectionName.value())
            + "' has no checkpoint source: the runner was built without offsetStore and"
            + " atomicProcessor, so run it with a CheckpointTarget (a ReadModelStore's"
            + " checkpointTarget(), or the event store's subscription checkpoint), or build the"
            + " runner with both");
  }

  private void run(
      ProjectionName projectionName,
      Projection projection,
      ProjectionDeliveryMode mode,
      ConsumerCheckpoint checkpoint,
      ProjectionOptions options) {
    // Every batch of this run, catch-up and live, is processed inside the projection's span when
    // the tracing traces projections.
    projection = TracingProjectionDecorator.traced(projectionName, projection, tracing);
    // A name the processor cannot store read models under (the JDBC repository's table-name
    // rule) fails here, before a single event is read — not on the first batch.
    checkpoint.requireNameFits();
    // Refuse before claiming the runner — a rejected projection never half-starts, and a caller
    // that fixes the wiring can call run() again. The verdict is logged once the runner is claimed.
    ProjectionDeliveryPolicy.Verdict verdict =
        ProjectionDeliveryPolicy.require(
            projection,
            mode,
            checkpoint.processor(),
            RUNNER_NAME,
            projectionName.value(),
            checkpoint.targetName());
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
    CountDownLatch done = new CountDownLatch(1);
    var thisRun = new CurrentRun();
    ProjectionConsumer consumer =
        consumerOf(thisRun, projectionName, projection, mode, checkpoint, sizes);
    // A stop held from before this call (STOP_HELD) is consumed here — the run claims the
    // runner already STOPPING, so it takes exactly the path of a stop that lands just after the
    // claim: the consumer's loop is never entered and the run ends STOPPED.
    // Where the scheduler happens to put a racing stop therefore cannot change the outcome.
    // Nothing may run between the claim and the try below, so the claimed phase is only
    // kept here and acted on inside the try.
    Phase claimed = claimRunner(projectionName, done).phase();

    try {
      // Only now, with the runner claimed: a run refused as already running must not repoint
      // reset(name) away from the running one's store.
      runCheckpoint = checkpoint;
      runStart = new RunStart(projectionName, start);
      if (claimed != Phase.STOPPING || state() != ProjectionState.ERROR) {
        // The held stop's run processes nothing, so it keeps the previous run's failure: state()
        // still reports that run's ERROR, and lastError() must still say why.
        reported = consumer;
      }
      options.batching().ifPresent(own -> ProjectionBatchingWarning.log(logger, RUNNER_NAME, own));
      logDeliveryMode(projectionName, checkpoint, mode, verdict);
      if (claimed == Phase.STOPPING) {
        logger.info(
            "Projection '{}' was told to stop before run() started; returning without processing",
            projectionName.value());
      }
      // Register a read-only view of THIS RUN with the health contributor before the leadership
      // loop starts, so the projection is visible in /health from the first tick — even on a
      // replica that never wins the lease. Registered only by the live phase, a permanent standby
      // would register nothing at all: when NO replica can lead (a terminal standDownTerminally
      // after a heartbeat Error, or a runtime REVOKE on subscription_leases) every replica's
      // /health would report UP with no entry for the projection while the read model stays frozen
      // indefinitely. The live phase REPLACES this view while LIVE (for the richer lifecycle +
      // delivery-error signal) and restores it on the way back out. Mirrors
      // ScheduledProjectionRunner, which registers at start() and keeps the entry through
      // SLEEPING/standby ticks.
      //
      // This call MUST sit INSIDE the try. Run between claiming the runner and the try, anything it
      // threw would escape run() without touching the catch(Throwable)/finally: the runner would
      // stay claimed (every later run() failing with "Runner already running"), done would never
      // count down (a later close() blocking its full CLOSE_JOIN_TIMEOUT), and
      // state/markTerminalError would never run — /health would report UP while the projection
      // processes nothing, on a single-replica deployment forever.
      // SubscriptionHealthContributor.register logs and continues when
      // metrics.registerSubscriptionLagGauge throws a RuntimeException; this placement also covers
      // an Error from it or any future registration side effect.
      registerHealthView(projectionName, consumer);
      consumer.run(eventStore, start, onAppend(sizes));
    } catch (Throwable e) {
      // For what fails before the consumer runs. It has recorded its own failures and its own end
      // already, and neither is replaced.
      consumer.fail(ProjectionConsumer.describe(e));
      throw e;
    } finally {
      stopCurrentRun();
      // From here on a live batch that outlasts this run halts nothing: neither the outcome
      // decided below nor the next run, which cannot claim the runner before the slot is free.
      thisRun.end();
      if (state() != ProjectionState.ERROR) {
        // A deliberate CLEAN stop drops out of the health view — a stopped projection is not a
        // frozen one. This is the single unregistration point for every clean exit, also of a stop
        // while the run stands by or catches up.
        healthContributor.unregister(consumerName(projectionName));
      } else {
        // Permanent ERROR exit (HALT exhaustion, a live subscription that died, or any thrown
        // error): keep the subscription registered and force its health terminally DOWN so
        // overallStatus() — and thus the /health endpoint — stays DOWN while the read model is
        // frozen.
        healthContributor.markTerminalError(consumerName(projectionName));
      }
      // Release the runner BEFORE counting down, so a close() returning from its join finds
      // it FREE and an immediate restart claims it rather than being refused as a still-stopping
      // run. Releasing consumes the stop that ended this run: it never lingers to cancel the
      // next one.
      slot.set(RunSlot.FREE);
      done.countDown();
    }
  }

  private static final int DEFAULT_MAX_CONSECUTIVE_ERRORS = 50;
  private static final Duration DEFAULT_ERROR_BACKOFF_UNIT = Duration.ofSeconds(1);
  private static final Duration READ_RETRY_INITIAL_BACKOFF = Duration.ofSeconds(1);
  private static final Duration READ_RETRY_MAX_BACKOFF = Duration.ofSeconds(60);
  // Consecutive deterministic read-poison failures at the same checkpoint before the projection
  // HALTs terminally instead of retrying an unreadable event forever. A small bound
  // still tolerates a brief startup race (e.g. the event type not yet registered) before giving up.
  private static final int DEFAULT_MAX_READ_POISON_RETRIES = 5;
  private static final long CLOSE_JOIN_TIMEOUT_SECONDS = 30;

  /** The consumer of one run, handed to whatever works for that run. */
  private ProjectionConsumer consumerOf(
      ProjectionConsumer.Run run,
      ProjectionName projectionName,
      Projection projection,
      ProjectionDeliveryMode mode,
      ConsumerCheckpoint checkpoint,
      ProjectionBatching sizes) {
    return new ProjectionConsumer(
        projectionName,
        consumerName(projectionName),
        projection,
        mode,
        checkpoint,
        leadership,
        run,
        new ConsumerSettings(
            sizes,
            FailureRule.of(errorStrategy),
            maxConsecutiveErrors,
            errorBackoffUnit,
            readRetryInitialBackoff,
            readRetryMaxBackoff,
            maxReadPoisonRetries),
        classifier,
        deadLetterStore,
        runnerMetrics,
        healthContributor,
        errorHandler,
        time,
        logger);
  }

  /** A run goes live once it has caught up, on the subscription of its live phase. */
  private Pacing onAppend(ProjectionBatching sizes) {
    return new Pacing.OnAppend(
        appendSignal,
        subscriptionConfig,
        new HostedLivePhase(
            logger,
            eventStore,
            sizes,
            subscriptionFactory,
            clock,
            maxReadPoisonRetries,
            leadership,
            runnerMetrics,
            healthContributor));
  }

  /**
   * Waits until the start of {@code projectionName} is recorded, by this instance or another one. A
   * {@code run} on another thread returns no sign of it, and an event appended before the start is
   * recorded may lie at or before the head the projection begins at, which is then not processed.
   * Every event appended after an answer that {@link AwaitedStart#orElseThrow()} passes is.
   *
   * <p>May be called before the thread of {@code run} has reached the runner. A projection that
   * states no start records it once it leads.
   *
   * @param projectionName the projection {@code run} is called with
   * @param timeout how long to wait at most; zero looks once
   * @return {@link AwaitedStart.Status#BEGUN} with the global offset it began after, or why there
   *     is none
   */
  public AwaitedStart awaitBegun(ProjectionName projectionName, Duration timeout) {
    Objects.requireNonNull(projectionName, "projectionName is required");
    Objects.requireNonNull(timeout, "timeout is required");
    long begin = System.nanoTime();
    // Saturates, for a caller that waits as long as it takes.
    long timeoutNanos = Math.max(0, TimeUnit.NANOSECONDS.convert(timeout));
    while (true) {
      RunStart current = runStart;
      Duration left = Duration.ofNanos(timeoutNanos - (System.nanoTime() - begin));
      if (current != null && current.name().equals(projectionName)) {
        return current.start().awaitBegun(left, () -> runStart != current || !isRunning());
      }
      if (!left.isPositive() || !sleepQuietly(Math.min(left.toMillis() + 1, 50))) {
        return AwaitedStart.notYet();
      }
    }
  }

  /**
   * One run, from its claim to its end, for whatever works for it. The stop belongs to the runner,
   * and so to the run that holds it; the health entry belongs to the projection's name. {@link
   * #halt} and {@link #unlessEnded} exclude {@link #end}, and a run ends before it frees the
   * runner: what a late batch does therefore reaches its own run or nothing.
   */
  private final class CurrentRun implements ProjectionConsumer.Run {

    // Written under the monitor of this object.
    private volatile boolean ended;

    @Override
    public boolean isRunning() {
      // The runner is asked first: when the answer is about the next run, this one had ended.
      return ContinuousProjectionRunner.this.isRunning() && !ended;
    }

    @Override
    public boolean hasEnded() {
      return ended;
    }

    @Override
    public synchronized boolean halt(Runnable haltConsumer) {
      // The slot decides between this halt and an owner's stop: the first to move it wins.
      if (ended || slot.getAndUpdate(RunSlot::afterRunStops).phase() != Phase.RUNNING) {
        return false;
      }
      haltConsumer.run();
      return true;
    }

    @Override
    public synchronized void unlessEnded(Runnable record) {
      if (!ended) {
        record.run();
      }
    }

    @Override
    public <T> T heldFromClose(Supplier<T> write) {
      return runHeldFromClose(write);
    }

    /** The run is over. A halt in progress completes first, and a later one does nothing. */
    synchronized void end() {
      ended = true;
    }
  }

  /**
   * Runs {@code write} with {@link #close()}'s interrupt held back when called on the thread of the
   * run holding the runner: the flag is cleared for the call and a stop requested meanwhile (or
   * already flagged) is delivered afterwards. On any other thread — a live batch runs on its
   * subscription's poll thread, whose own close() holds its interrupt the same way — it just runs.
   * Sleeps and waits stay outside, so close() still cuts them short.
   */
  private <T> T runHeldFromClose(Supplier<T> write) {
    RunSlot current = slot.get();
    if (current.thread() != Thread.currentThread() || current.interrupts() == null) {
      return write.get();
    }
    current.interrupts().defer();
    try {
      return write.get();
    } finally {
      current.interrupts().resume();
    }
  }

  /** Returns {@code false} if interrupted (the interrupt flag is restored). */
  private static boolean sleepQuietly(long millis) {
    try {
      Thread.sleep(millis);
      return true;
    } catch (InterruptedException _) {
      Thread.currentThread().interrupt();
      return false;
    }
  }

  /**
   * The one INFO line per registration — the declared mode, the processor it runs on and the
   * policy's verdict — plus the delivery-mode gauge; a metrics failure never disrupts the run.
   */
  private void logDeliveryMode(
      ProjectionName projectionName,
      ConsumerCheckpoint checkpoint,
      ProjectionDeliveryMode mode,
      ProjectionDeliveryPolicy.Verdict verdict) {
    logger.info(
        "Projection '{}' delivery mode {} on {} — {}",
        LogSanitizer.sanitizeForLog(projectionName.value()),
        mode,
        checkpoint.label(),
        verdict.describe());
    runnerMetrics.recordDeliveryMode(projectionName, mode);
  }

  /**
   * Registers a fresh view of the run for {@code projectionName}: the entry that keeps a replica
   * visible to {@code /health} while it stands by or catches up. It starts without errors, which is
   * right only here, where a run begins with nothing to preserve.
   *
   * <p>The entry measures lag against this run's own offset store — the checkpoints of the pair it
   * reads and commits through — and names that pair's checkpoint target, so a projection routed to
   * a read-model store is not measured against the event store's subscription checkpoint, where it
   * has no row. The live phase swaps the view and keeps that source.
   */
  private void registerHealthView(ProjectionName projectionName, ProjectionConsumer consumer) {
    healthContributor.register(
        consumerName(projectionName),
        consumer.healthView(),
        consumer.checkpoint().checkpoints(),
        consumer.checkpoint().targetName());
  }

  /**
   * Rewinds the projection's checkpoint where the runner reads it: the checkpoints of the last
   * run's pair on this instance — its {@link CheckpointTarget} when it ran on one — or, before any
   * run, the runner's own offset store. It knows only what has run on this instance: a routed
   * projection that has not run here yet (a fresh process rebuilding before its first run) would be
   * rewound in the runner's own offset store, where it has no checkpoint — reset it with {@link
   * #reset(ProjectionName, CheckpointTarget)}. The rewind uses the unguarded {@link
   * OffsetStore#reset} ({@code saveOffset(initial())} would be no-op'd by the monotonic guard) and
   * is read back, so a reset that returns without rewinding fails loudly instead of letting a
   * rebuild quietly resume from the old offset.
   *
   * @throws IllegalStateException if the runner has no pair yet (built without one and never run),
   *     or the checkpoint is not at {@link GlobalOffset#initial()} after the reset
   */
  @Override
  public void reset(ProjectionName projectionName) {
    ConsumerCheckpoint last = runCheckpoint;
    if (last == null && offsetStore == null) {
      throw new IllegalStateException(
          RUNNER_NAME
              + " cannot reset projection '"
              + LogSanitizer.sanitizeForLog(projectionName.value())
              + "': it was built without offsetStore and atomicProcessor and has not run on a"
              + " CheckpointTarget yet, so it does not know where the checkpoint lives. Call"
              + " reset(name, target).");
    }
    // The caller may name another projection than the last run's: it is rewound in the same store.
    ConsumerCheckpoint rewound =
        last == null
            ? ownCheckpointOrRefuse(projectionName)
            : ConsumerCheckpoint.of(
                projectionName, last.checkpoints(), last.processor(), last.targetName());
    rewound.reset();
  }

  /**
   * Rewinds the projection's checkpoint in {@code target}'s checkpoints, whether or not it has run
   * on this instance; the runner's own offset store and the pair of its last run are not touched.
   * Unguarded and read back like {@link #reset(ProjectionName)}, and like it meant for a projection
   * that is not running.
   *
   * @throws IllegalArgumentException if {@code target} is {@code null}
   * @throws IllegalStateException if the checkpoint is not at {@link GlobalOffset#initial()} after
   *     the reset
   */
  @Override
  public void reset(ProjectionName projectionName, CheckpointTarget target) {
    ConsumerCheckpoint.ofTarget(projectionName, target, RUNNER_NAME, "reset(name)").reset();
  }

  /**
   * Claims the runner for the calling run(), publishing its thread and completion latch in the same
   * atomic swap. A held stop is consumed by claiming the runner already {@link Phase#STOPPING}.
   * Returns the claimed slot.
   */
  private RunSlot claimRunner(ProjectionName projectionName, CountDownLatch done) {
    Thread self = Thread.currentThread();
    var interrupts = new InterruptDeferral();
    return slot.updateAndGet(
        current ->
            switch (current.phase()) {
              case FREE -> new RunSlot(Phase.RUNNING, self, done, interrupts);
              case STOP_HELD -> new RunSlot(Phase.STOPPING, self, done, interrupts);
              case RUNNING ->
                  throw new IllegalStateException(
                      "Runner already running for: "
                          + LogSanitizer.sanitizeForLog(projectionName.value()));
              // The previous run was told to stop but has not released the runner yet —
              // e.g. a close() timed out with its thread stuck in an uninterruptible JDBC call.
              // Reviving now would put a second processing loop on the same projection beside the
              // stuck one, double-applying under nonAtomicAtLeastOnce(). Refuse; once
              // that thread drains, its finally releases the runner and a restart claims it.
              // Mirrors the ScheduledProjectionRunner.stop() contract.
              case STOPPING ->
                  throw new IllegalStateException(
                      "ContinuousProjectionRunner is not restartable for '"
                          + LogSanitizer.sanitizeForLog(projectionName.value())
                          + "': the previous run() was told to stop but its thread has not exited"
                          + " yet (e.g. a close() timed out with it still processing). It becomes"
                          + " restartable once that thread drains.");
            });
  }

  /**
   * Drops a stop held from before this call, so the next {@link #run(ProjectionName, Projection,
   * ProjectionDeliveryMode)} processes. For an owner that is about to hand run() to a fresh thread
   * and knows that any stop it issued earlier was meant for an earlier run: {@code
   * StreamRune.startProjections()} after a {@code stopProjections()} that found the runner idle
   * (its run had ended on its own, or had never started). A stop issued after this call is still
   * held for the coming run(), so the race that slot closes stays closed. Has no effect unless a
   * stop is held.
   */
  void discardHeldStop() {
    slot.compareAndSet(RunSlot.STOP_HELD, RunSlot.FREE);
  }

  /** True while the run holding the runner has not been told to stop; every loop checks it. */
  private boolean isRunning() {
    return slot.get().phase() == Phase.RUNNING;
  }

  /**
   * Stops the run holding the runner from inside that run (a halt, or its own exit). Unlike an
   * owner's stop it is never held, so a late one cannot cancel the next run.
   */
  private void stopCurrentRun() {
    slot.updateAndGet(RunSlot::afterRunStops);
  }

  /**
   * Signals the runner to stop without waiting. The {@link #run(ProjectionName, Projection,
   * ProjectionDeliveryMode)} thread observes the signal at its next loop check or sleep wake-up and
   * exits on its own — callers that manage the run thread themselves (e.g. {@link
   * MultiProjectionRunner}) use this to signal all runners before interrupting and joining their
   * threads. Use {@link #close()} to also interrupt the run thread and wait for it to finish.
   *
   * <p>A stop that arrives while no run() holds the runner — typically because the owner handed
   * run() to a fresh thread that has not reached it yet — is held: the next run() returns at once
   * without reading or processing anything and leaves the runner {@link ProjectionState#STOPPED}. A
   * stop is consumed by the run it ends (or, when held, by the next run()), so it never outlives
   * that run to cancel a later restart. The converse also holds: stopping a runner whose run() has
   * already returned holds that stop for whichever run() comes next.
   */
  public void requestStop() {
    slot.updateAndGet(RunSlot::afterStopRequest);
  }

  /**
   * Interrupts the thread of the run holding the runner the way {@link #close()} does — at once, or
   * when the store write it is in ends — without waiting. For {@link MultiProjectionRunner}, which
   * signals every runner with {@link #requestStop()} before joining their threads.
   *
   * @return {@code false} when no run holds the runner (nothing was interrupted)
   */
  boolean interruptRun() {
    RunSlot current = slot.get();
    if (current.thread() == null || current.interrupts() == null) {
      return false;
    }
    current.interrupts().interrupt(current.thread());
    return true;
  }

  /**
   * Stops the runner and waits for an in-flight {@link #run(ProjectionName, Projection,
   * ProjectionDeliveryMode)} to return. The run thread is interrupted so catch-up backoff and
   * live-mode waits (up to 60 s) end promptly; without the join, tearing down shared resources
   * (e.g. a DataSource) right after close() races the still-processing batch.
   *
   * <p>The interrupt never lands in a store write. On a virtual thread an interrupt fails every
   * blocking socket call made while the flag is set, so a catch-up batch and its checkpoint commit,
   * the error strategy's dead-letter write and checkpoint advance, the takeover epoch stamp, the
   * live subscription's close and the leadership resign run with it held back; it is delivered when
   * they finish, and close() waits for them. A batch in flight therefore commits instead of failing
   * and being skipped or dead-lettered, and the lease is released instead of left to expire. Reads
   * stay interruptible: one cut short ends the run without an ERROR.
   *
   * <p>Waits up to {@value #CLOSE_JOIN_TIMEOUT_SECONDS} seconds; if run() has not returned by then
   * (e.g. the projection is stuck), a warning is logged and close() returns anyway. Calling close()
   * from within the projection or error handler (i.e. on the run thread itself) only signals and
   * returns — joining the current thread would deadlock.
   *
   * <p>Like {@link #requestStop()}, a close() that reaches the runner before run() does is held:
   * that run() returns at once without reading or processing anything.
   */
  @Override
  public void close() {
    // The slot this stop was applied to names the run it targets: the thread and latch travel with
    // the claim, so there is no window in which a claimed run is invisible to close().
    RunSlot stopped = slot.getAndUpdate(RunSlot::afterStopRequest);
    Thread t = stopped.thread();
    if (t == null || t == Thread.currentThread()) {
      return;
    }
    stopped.interrupts().interrupt(t);
    CountDownLatch done = stopped.done();
    try {
      if (!done.await(CLOSE_JOIN_TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
        logger.warn(
            "Projection runner did not stop within {} s after close() — the run() thread is still"
                + " processing and may touch shared resources after this call returns",
            CLOSE_JOIN_TIMEOUT_SECONDS);
      }
    } catch (InterruptedException _) {
      // The closing thread is being shut down itself — leave the run thread to exit on its own.
      Thread.currentThread().interrupt();
    }
  }

  /**
   * Returns the current lifecycle state of this runner. {@link ProjectionState#ERROR} is reported
   * before the lease is given back: another instance can take over once {@code run} has ended.
   *
   * @return the lifecycle state of this runner
   */
  public ProjectionState state() {
    ProjectionConsumer consumer = reported;
    if (consumer == null) {
      return ProjectionState.PENDING;
    }
    return switch (consumer.phase()) {
      case PENDING -> ProjectionState.PENDING;
      case STANDBY -> ProjectionState.STANDBY;
      case DRAINING -> ProjectionState.CATCHING_UP;
      case IDLE -> ProjectionState.LIVE;
      case STOPPED -> ProjectionState.STOPPED;
      case ERROR -> ProjectionState.ERROR;
    };
  }

  /**
   * Returns the message of the failure that put this runner into {@link ProjectionState#ERROR}, or
   * {@code null} when the runner has not failed. Cleared at the start of each {@link
   * #run(ProjectionName, Projection, ProjectionDeliveryMode)} invocation that processes, and kept
   * by one that returns at once on a held stop.
   *
   * @return the message of the failure, or {@code null} when the runner has not failed
   */
  public String lastError() {
    ProjectionConsumer consumer = reported;
    return consumer == null ? null : consumer.terminalError();
  }

  /**
   * Factory interface for creating the live subscription (e.g. a {@code HybridEventSubscription}).
   *
   * <p>The factory receives the runner's FULLY-WRAPPED {@link EventListener} — NOT the raw {@link
   * Projection}. Wire it straight onto the subscription builder (e.g. {@code
   * HybridEventSubscription.builder().listener(listener)}) so that {@code processLiveBatch} — the
   * configured error strategy (SKIP/DLQ/HALT), the atomic offset checkpoint, the leadership
   * pre-commit gate, and health/error tracking — applies to factory-built subscriptions exactly as
   * it does to the default polling subscription. Passing the raw projection would silently
   * downgrade the subscription in LIVE mode: a poison batch would spin forever, a crash would
   * double-apply, and a split-brain leader would have no pre-commit re-check.
   *
   * <p>{@code readPoisonBound} is the owning runner's configured max consecutive deterministic
   * read-poison retries. A factory building a poison-bounded subscription — {@code
   * HybridEventSubscription} or {@link PollingEventSubscription} — MUST thread it (e.g. {@code
   * HybridEventSubscription.builder().readPoisonBound(readPoisonBound)}) so a live read-poison on
   * the factory path HALTs the projection instead of retrying an unreadable event forever, exactly
   * like the default-polling path. {@code 0} disables the bound (unbounded retry). A subscription
   * that cannot read-poison may ignore the argument.
   *
   * <p>{@code checkpoints} is the offset store of the pair this run reads and commits through: the
   * {@link CheckpointTarget}'s checkpoints when the run was given one ({@link #run(ProjectionName,
   * Projection, ProjectionDeliveryMode, CheckpointTarget)}), otherwise the runner's own {@code
   * offsetStore}. The subscription MUST read its start position from it and save through it (e.g.
   * {@code HybridEventSubscription.builder().offsetStore(checkpoints)}), never through an offset
   * store the factory captured: catch-up has just committed the projection's position to {@code
   * checkpoints}, and every live batch commits there too. A subscription reading another store
   * starts where that store says — with no row there, at {@code 0}, re-delivering what catch-up
   * committed, which the first-offset overlap guard refuses and the run halts as diverged; with a
   * row ahead, past events the projection never processed, which nothing reports.
   *
   * <p>The projection's health entry shows what the subscription exposes: its lifecycle state when
   * it is a {@link SubscriptionLifecycle} (and then its push path when it is {@link
   * PushHealthAware}), and its failed reads of the event stream when it is {@link
   * ReadFailureAware}. A subscription that is neither, such as {@code
   * PostgresNotificationSubscription}, leaves the entry on the runner's own state, and its failed
   * live reads count nowhere: the entry reads {@code UP} while they fail. Give the subscription no
   * health contributor of its own: the runner registers the projection's entry and records its
   * batches, and a subscription that registers itself as well replaces that entry and records the
   * runner's batches a second time.
   *
   * @deprecated pass the signal of the event store's appends to {@link Builder#appendSignal}: it
   *     wakes the subscription the runner builds itself. A subscription of another kind has no
   *     replacement.
   */
  @FunctionalInterface
  @Deprecated(since = "1.1.0")
  public interface SubscriptionFactory {
    /**
     * Builds the live subscription for one run.
     *
     * @param projectionName the projection the run processes
     * @param listener the runner's fully-wrapped listener; wire it as the subscription's listener
     * @param readPoisonBound the runner's read-poison bound; thread it into the subscription
     * @param checkpoints the run's checkpoints; the subscription reads and saves through it
     * @return the live subscription, not yet started
     */
    EventSubscription create(
        ProjectionName projectionName,
        EventListener listener,
        int readPoisonBound,
        OffsetStore checkpoints);
  }

  // Builder
  /**
   * Returns a new builder for the runner.
   *
   * @return a new builder
   */
  public static Builder builder() {
    return new Builder();
  }

  /** Collects the settings of the runner. */
  public static final class Builder {
    private EventStore eventStore;
    private OffsetStore offsetStore;
    private int fetchSize = ProjectionBatching.DEFAULT.fetchSize();
    private int batchSize = ProjectionBatching.DEFAULT.batchSize();
    private boolean warnsOfBatching = true;
    private SubscriptionConfig subscriptionConfig = SubscriptionConfig.DEFAULT;
    private SubscriptionFactory subscriptionFactory;
    private Consumer<Throwable> errorHandler;
    private AtomicBatchProcessor atomicProcessor;
    private ProjectionErrorStrategy errorStrategy = ProjectionErrorStrategy.HALT;
    private ProjectionDeadLetterStore deadLetterStore;
    private DeadLetterBacklog deadLetterBacklog;
    private StreamRuneMetrics metrics = StreamRuneMetrics.NOOP;
    private SubscriptionLeadership leadership = SubscriptionLeadership.NOOP;
    private ProjectionErrorClassifier classifier = ProjectionErrorClassifier.DEFAULT;
    private SubscriptionHealthContributor healthContributor = SubscriptionHealthContributor.NOOP;
    private Duration readRetryInitialBackoff = READ_RETRY_INITIAL_BACKOFF;
    private Duration readRetryMaxBackoff = READ_RETRY_MAX_BACKOFF;
    private int maxReadPoisonRetries = DEFAULT_MAX_READ_POISON_RETRIES;
    private int maxConsecutiveErrors = DEFAULT_MAX_CONSECUTIVE_ERRORS;
    private Duration errorBackoffUnit = DEFAULT_ERROR_BACKOFF_UNIT;
    private Clock clock;
    private StreamRuneTracing tracing = StreamRuneTracing.NOOP;
    private String checkpointTargetName;
    private AppendSignal appendSignal = AppendSignal.NOOP;

    /**
     * Names the {@link org.streamrune.core.projection.CheckpointTarget} this runner's {@link
     * #offsetStore} and {@link #atomicProcessor} were taken from, so the delivery-mode line and a
     * delivery-mode refusal name it next to the processor. Package-private: {@link
     * MultiProjectionRunner} sets it for a registration routed to a target, and hands the target's
     * own pair as the offset store and processor. Unset: the pair is named by the processor alone.
     */
    Builder checkpointTargetName(String name) {
      this.checkpointTargetName = name;
      return this;
    }

    /**
     * Test-only: overrides the catch-up read-retry backoff bounds. Production uses {@link
     * #READ_RETRY_INITIAL_BACKOFF}/{@link #READ_RETRY_MAX_BACKOFF}. Package-private so the
     * read-poison test can exhaust the poison bound without seconds of real backoff.
     */
    Builder readRetryBackoff(Duration initial, Duration max) {
      this.readRetryInitialBackoff = initial;
      this.readRetryMaxBackoff = max;
      return this;
    }

    /**
     * Test-only: overrides the max consecutive deterministic read-poison failures before the
     * projection HALTs terminally. Production uses {@link #DEFAULT_MAX_READ_POISON_RETRIES}.
     * Package-private.
     */
    Builder maxReadPoisonRetries(int n) {
      this.maxReadPoisonRetries = n;
      return this;
    }

    /**
     * Test-only: overrides how many failures in a row of one batch the error strategy bounds, and
     * the unit of the catch-up backoff between them (the first wait is two units, the longest
     * {@link #MAX_ERROR_BACKOFF_UNITS}). Production uses {@link #DEFAULT_MAX_CONSECUTIVE_ERRORS}
     * and {@link #DEFAULT_ERROR_BACKOFF_UNIT}. Package-private so a test can exhaust the bound
     * without three quarters of an hour of real backoff.
     */
    Builder errorRetry(int maxConsecutiveErrors, Duration backoffUnit) {
      this.maxConsecutiveErrors = maxConsecutiveErrors;
      this.errorBackoffUnit = backoffUnit;
      return this;
    }

    /** Creates an empty builder. */
    public Builder() {}

    /**
     * Sets the event store to read from.
     *
     * @param store the event store
     * @return this builder
     */
    public Builder eventStore(EventStore store) {
      this.eventStore = store;
      return this;
    }

    /**
     * Sets the offset store the runner reads its position from when {@link #run(ProjectionName,
     * Projection, ProjectionDeliveryMode)} is given no {@link CheckpointTarget}; a pair with {@link
     * #atomicProcessor}: set both, or neither.
     *
     * @param store the offset store that holds the position
     * @return this builder
     */
    public Builder offsetStore(OffsetStore store) {
      this.offsetStore = store;
      return this;
    }

    /**
     * The most events read from the event store at a time while the projection catches up (100 by
     * default). It limits the batch: see {@link #batchSize(int)}.
     *
     * @param size the fetch size, at least 1
     * @return this builder
     */
    public Builder fetchSize(int size) {
      this.fetchSize = size;
      return this;
    }

    /**
     * The most events handed to the projection at a time (50 by default). While the projection
     * catches up, a batch holds at most {@link #fetchSize(int)} events: with a larger batch size
     * {@link #build()} logs one WARN. Once it is live, only the batch size counts.
     *
     * @param size the batch size, at least 1
     * @return this builder
     */
    public Builder batchSize(int size) {
      this.batchSize = size;
      return this;
    }

    /** For a runner that has compared the two sizes itself. */
    Builder withoutBatchingWarning() {
      this.warnsOfBatching = false;
      return this;
    }

    /**
     * Sets the subscription configuration.
     *
     * @param config the subscription configuration
     * @return this builder
     */
    public Builder subscriptionConfig(SubscriptionConfig config) {
      this.subscriptionConfig = config;
      return this;
    }

    /**
     * Sets the factory of the live subscription, instead of the {@link PollingEventSubscription}
     * the runner builds.
     *
     * @param factory the factory
     * @return this builder
     * @deprecated pass the signal of the event store's appends to {@link #appendSignal}: it wakes
     *     the subscription the runner builds itself. A subscription of another kind has no
     *     replacement.
     */
    @Deprecated(since = "1.1.0")
    public Builder subscriptionFactory(SubscriptionFactory factory) {
      this.subscriptionFactory = factory;
      return this;
    }

    /**
     * Sets the signal of the event store's appends, which wakes the live subscription this runner
     * builds ({@link PollingEventSubscription.Builder#appendSignal}): a projection then reads an
     * appended event at once instead of at its next polling interval. Pass the signal of the store
     * given to {@link #eventStore}: {@code BackendStores.appendSignal()} of the backend that built
     * it. Optional; {@link AppendSignal#NOOP}, the default, leaves the interval. Not used with a
     * {@link #subscriptionFactory}, whose subscription brings its own push.
     *
     * @param appendSignal the signal; not {@code null}
     * @return this builder
     */
    public Builder appendSignal(AppendSignal appendSignal) {
      this.appendSignal = Objects.requireNonNull(appendSignal, "appendSignal is required");
      return this;
    }

    /**
     * Sets a handler that is told of every failed batch, before the error strategy is applied. It
     * runs on the thread that processed the batch and is not called for a failed read, a failed
     * save of the checkpoint or a held checkpoint row. It decides nothing: what it throws is logged
     * at WARN and the strategy is applied all the same.
     *
     * @param handler the handler; {@code null}, the default, for none
     * @return this builder
     */
    public Builder errorHandler(Consumer<Throwable> handler) {
      this.errorHandler = handler;
      return this;
    }

    /**
     * Sets the batch processor this runner commits through when {@link #run(ProjectionName,
     * Projection, ProjectionDeliveryMode)} is given no {@link CheckpointTarget}. Set it together
     * with {@link #offsetStore}, or leave both unset and run every projection on a target. Pass the
     * {@code JdbcProjectionRepository} a {@code TRANSACTIONAL_LOCAL} / {@code EXTERNAL_EFFECT}
     * projection writes to, or {@link AtomicBatchProcessor#nonAtomicAtLeastOnce()} for an {@code
     * AT_LEAST_ONCE_IDEMPOTENT} projection. The {@link #offsetStore} must read the checkpoint it
     * advances: for a {@code JdbcProjectionRepository}, {@code PostgresReadModelCheckpoints} on the
     * same {@code DataSource} ({@code PostgresReadModelStore#checkpointTarget()}), never a {@code
     * PostgresOffsetStore}. {@link #run} checks the projection's declared mode against it before
     * any event is read.
     *
     * @param processor the batch processor of the default pair
     * @return this builder
     */
    public Builder atomicProcessor(AtomicBatchProcessor processor) {
      this.atomicProcessor = processor;
      return this;
    }

    /**
     * Sets the error strategy for a failing projection.
     *
     * @param strategy the error strategy
     * @return this builder
     */
    public Builder errorStrategy(ProjectionErrorStrategy strategy) {
      this.errorStrategy = strategy;
      return this;
    }

    /**
     * Sets the dead-letter store.
     *
     * @param store the dead-letter store
     * @return this builder
     */
    public Builder deadLetterStore(ProjectionDeadLetterStore store) {
      this.deadLetterStore = store;
      return this;
    }

    /** The backlog this runner samples together with others over the same dead-letter store. */
    Builder deadLetterBacklog(DeadLetterBacklog backlog) {
      this.deadLetterBacklog = backlog;
      return this;
    }

    /**
     * Sets the metrics collector. Optional; the default {@link StreamRuneMetrics#NOOP} records
     * nothing. The runner records processed/failed counts and processing duration per batch, tagged
     * with the projection name.
     *
     * @param metrics the metrics; not {@code null}
     * @return this builder
     */
    public Builder metrics(StreamRuneMetrics metrics) {
      this.metrics = Objects.requireNonNull(metrics, "metrics is required");
      return this;
    }

    /**
     * Sets the single-active-consumer leadership coordinator. Optional; defaults to {@link
     * SubscriptionLeadership#NOOP} (always leader), which makes multi-instance and single-instance
     * behavior identical. When a real leadership is injected, only the leader for this projection's
     * name reads/processes/advances; non-leaders run as {@link ProjectionState#STANDBY}.
     *
     * @param leadership the leadership; not {@code null}
     * @return this builder
     */
    public Builder leadership(SubscriptionLeadership leadership) {
      this.leadership = Objects.requireNonNull(leadership, "leadership is required");
      return this;
    }

    /**
     * Sets the projection error classifier consulted by the {@link ProjectionErrorStrategy#SKIP}
     * and {@link ProjectionErrorStrategy#DLQ} strategies to distinguish a TRANSIENT infra blip
     * (retry with backoff, skip or dead-letter only if the bound is exhausted) from a POISON batch
     * (skip or dead-letter after the first failure). Optional; defaults to {@link
     * ProjectionErrorClassifier#DEFAULT} (infrastructure/SQL/IO failures are transient, a row the
     * database refuses and everything else poison). Not consulted by HALT.
     *
     * @param classifier the error classifier
     * @return this builder
     */
    public Builder classifier(ProjectionErrorClassifier classifier) {
      this.classifier = classifier != null ? classifier : ProjectionErrorClassifier.DEFAULT;
      return this;
    }

    /**
     * Sets the subscription health contributor. Optional; when present, the runner is registered
     * with it from the first tick (so {@code health()} lists this projection and {@code
     * overallStatus()} reflects its lifecycle state) and every processed batch — catch-up chunk or
     * live batch — feeds the contributor's success/error counters: a clean batch records a success,
     * and any failed batch records an error BEFORE the error strategy runs, so a dead-lettered or
     * skipped batch reads DEGRADED instead of being masked as a success, mirroring {@link
     * ScheduledProjectionRunner}. The default {@link SubscriptionHealthContributor#NOOP} tracks
     * nothing.
     *
     * @param healthContributor the contributor; not {@code null}
     * @return this builder
     */
    public Builder healthContributor(SubscriptionHealthContributor healthContributor) {
      this.healthContributor =
          Objects.requireNonNull(healthContributor, "healthContributor is required");
      return this;
    }

    /**
     * The clock the runner reads time from: it stamps a dead-letter entry's {@code failedAt} and
     * times each batch for {@code streamrune.projections.duration}, and the runner hands it to the
     * live subscription it builds, which times its deliveries on it. Optional; without one the
     * runner stamps with {@link Clock#systemUTC()} and times with {@link System#nanoTime()}; a
     * system clock ({@link Clock#systemUTC()}, or another {@link Clock#system} clock) stamps and
     * leaves the timing on {@code System.nanoTime()}. A test passes a {@code MutableClock} to
     * decide the timestamps and the durations the runner records.
     *
     * @param clock the clock; not {@code null}
     * @return this builder
     */
    public Builder clock(Clock clock) {
      this.clock = Objects.requireNonNull(clock, "clock is required");
      return this;
    }

    /**
     * The tracing each batch is traced through, as the span {@code projection/{name}/process}
     * (default {@link StreamRuneTracing#NOOP}, which traces nothing). When its {@link
     * TracingArea#PROJECTION} area is on, {@link ContinuousProjectionRunner#run} decorates the
     * projection with a {@link TracingProjectionDecorator}; a projection that already is one is not
     * decorated again. The live subscription the runner builds is not traced as a subscription.
     *
     * @param tracing the tracing; not {@code null}
     * @return this builder
     */
    public Builder tracing(StreamRuneTracing tracing) {
      this.tracing = Objects.requireNonNull(tracing, "tracing is required");
      return this;
    }

    /**
     * Builds the runner.
     *
     * @return the runner
     */
    public ContinuousProjectionRunner build() {
      if (errorStrategy == ProjectionErrorStrategy.DLQ && deadLetterStore == null) {
        throw new IllegalArgumentException("deadLetterStore is required when errorStrategy is DLQ");
      }
      if (offsetStore != null && atomicProcessor == null) {
        throw new IllegalArgumentException(
            "atomicProcessor is required: pass the JdbcProjectionRepository your"
                + " TRANSACTIONAL_LOCAL projections write to, or"
                + " AtomicBatchProcessor.nonAtomicAtLeastOnce() for a runner of"
                + " AT_LEAST_ONCE_IDEMPOTENT projections. The offsetStore and atomicProcessor are a"
                + " pair: set both, or neither and run every projection with a CheckpointTarget.");
      }
      if (offsetStore == null && atomicProcessor != null) {
        throw new IllegalArgumentException(
            "offsetStore is required: the atomicProcessor commits the checkpoint the runner reads"
                + " from the offsetStore. Set both, or neither and run every projection with a"
                + " CheckpointTarget.");
      }
      // An unfenceable multi-replica projection is a configuration error, not a
      // degraded mode — refuse to boot rather than run the leadership protocol against a processor
      // that ignores its epoch. A run on a CheckpointTarget checks the target's processor at run().
      if (atomicProcessor != null) {
        ProjectionFencingPolicy.requireFencingCapable(leadership, atomicProcessor, RUNNER_NAME);
      }
      if (warnsOfBatching && batchSize > fetchSize && fetchSize > 0) {
        ProjectionBatchingWarning.log(
            logger, RUNNER_NAME, new ProjectionBatching(batchSize, fetchSize));
      }
      return new ContinuousProjectionRunner(
          eventStore,
          offsetStore,
          fetchSize,
          batchSize,
          subscriptionConfig,
          subscriptionFactory,
          errorHandler,
          atomicProcessor,
          errorStrategy,
          deadLetterStore,
          metrics,
          leadership,
          classifier,
          healthContributor,
          readRetryInitialBackoff,
          readRetryMaxBackoff,
          maxReadPoisonRetries,
          maxConsecutiveErrors,
          errorBackoffUnit,
          clock,
          GuardedTracing.of(tracing, metrics),
          checkpointTargetName,
          appendSignal,
          deadLetterBacklog);
    }
  }
}
