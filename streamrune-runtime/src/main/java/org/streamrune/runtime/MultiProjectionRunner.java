package org.streamrune.runtime;

import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.streamrune.core.EventStore;
import org.streamrune.core.Internal;
import org.streamrune.core.StreamRuneMetrics;
import org.streamrune.core.projection.AtomicBatchProcessor;
import org.streamrune.core.projection.CheckpointTarget;
import org.streamrune.core.projection.OffsetStore;
import org.streamrune.core.projection.Projection;
import org.streamrune.core.projection.ProjectionBatching;
import org.streamrune.core.projection.ProjectionDeadLetterStore;
import org.streamrune.core.projection.ProjectionDeliveryMode;
import org.streamrune.core.projection.ProjectionErrorStrategy;
import org.streamrune.core.projection.ProjectionOptions;
import org.streamrune.core.subscription.AppendSignal;
import org.streamrune.core.subscription.SubscriptionConfig;
import org.streamrune.core.subscription.SubscriptionLeadership;
import org.streamrune.core.tracing.StreamRuneTracing;
import org.streamrune.core.types.LogSanitizer;
import org.streamrune.core.types.ProjectionName;

/**
 * Manages multiple projections, each running on its own virtual thread via an internal {@link
 * ContinuousProjectionRunner}. Provides coordinated lifecycle ({@link #start()}, {@link #stop()})
 * and status reporting ({@link #status()}).
 *
 * <p>Each registration reads its checkpoint from and commits through one pair: its own {@link
 * CheckpointTarget} when it was registered with one, otherwise the runner-wide {@link
 * Builder#offsetStore} and {@link Builder#atomicProcessor} (the default pair). The two halves never
 * mix. Dead-letter store, leadership, metrics, classifier, health and tracing stay runner-wide.
 */
public final class MultiProjectionRunner implements AutoCloseable {

  private static final Logger logger = LoggerFactory.getLogger(MultiProjectionRunner.class);
  static final Duration DEFAULT_STOP_TIMEOUT = Duration.ofSeconds(30);
  private static final String RUNNER_NAME = "MultiProjectionRunner";

  private final List<ProjectionRegistration> registrations;
  // Each registration's checkpoint, resolved once at build(): in its target, or the default pair.
  private final Map<ProjectionName, ConsumerCheckpoint> checkpoints;
  private final EventStore eventStore;
  // The sizes of every registration that brings none of its own.
  private final ProjectionBatching batching;
  private final SubscriptionConfig subscriptionConfig;
  private final ProjectionDeadLetterStore deadLetterStore;
  private final long stopTimeoutMs;
  private final StreamRuneMetrics metrics;
  private final SubscriptionLeadership leadership;
  private final org.streamrune.core.projection.ProjectionErrorClassifier classifier;
  private final SubscriptionHealthContributor healthContributor;
  // The clock the builder was given, handed to every per-registration runner; null: none.
  private final Clock clock;
  // The tracing handed to every per-registration runner.
  private final StreamRuneTracing tracing;
  // The signal handed to every per-registration runner's live subscription.
  private final AppendSignal appendSignal;

  private final ConcurrentHashMap<ProjectionName, ContinuousProjectionRunner> runners =
      new ConcurrentHashMap<>();
  private final ConcurrentHashMap<ProjectionName, Thread> threads = new ConcurrentHashMap<>();
  private final AtomicBoolean started = new AtomicBoolean(false);
  // Makes reset() and start()'s claim mutually exclusive: reset() holds it for its whole rewind
  // (checking that the runner is not started inside it), start() claims `started` inside it. The
  // `started` flag alone cannot serve as reset's claim, because stop() clears it unconditionally
  // once every thread has exited: a stop() landing during a reset would release the claim, let a
  // start() through, and the reset's own release would then clear a running runner's flag.
  private final Object resetLock = new Object();
  // Held while start() creates its threads, and by stop() while it takes them and while it releases
  // the runner: a stop finds every thread of a start or none. Never held over a join. start() takes
  // it inside resetLock, so a stop does not wait for a reset.
  private final Object threadsLock = new Object();
  // Guarded by threadsLock. A stop releases only the start whose threads it took: another stop can
  // have ended them too, and the runner can run again by then.
  private long starts;

  MultiProjectionRunner(
      List<ProjectionRegistration> registrations,
      Map<ProjectionName, ConsumerCheckpoint> checkpoints,
      EventStore eventStore,
      ProjectionBatching batching,
      SubscriptionConfig subscriptionConfig,
      ProjectionDeadLetterStore deadLetterStore,
      Duration stopTimeout,
      StreamRuneMetrics metrics,
      SubscriptionLeadership leadership,
      org.streamrune.core.projection.ProjectionErrorClassifier classifier,
      SubscriptionHealthContributor healthContributor,
      Clock clock,
      StreamRuneTracing tracing,
      AppendSignal appendSignal) {
    this.registrations = List.copyOf(registrations);
    this.checkpoints = Map.copyOf(checkpoints);
    this.eventStore = eventStore;
    this.batching = batching;
    this.subscriptionConfig = subscriptionConfig;
    this.deadLetterStore = deadLetterStore;
    this.stopTimeoutMs = TimeUnit.MILLISECONDS.convert(stopTimeout);
    this.metrics =
        GuardedMetrics.of(Objects.requireNonNull(metrics, "metrics is required"), RUNNER_NAME);
    this.leadership = Objects.requireNonNull(leadership, "leadership is required");
    this.classifier =
        classifier != null
            ? classifier
            : org.streamrune.core.projection.ProjectionErrorClassifier.DEFAULT;
    this.healthContributor =
        Objects.requireNonNull(healthContributor, "healthContributor is required");
    this.clock = clock;
    this.tracing = Objects.requireNonNull(tracing, "tracing is required");
    this.appendSignal = Objects.requireNonNull(appendSignal, "appendSignal is required");
  }

  /**
   * Refuses the start of an application whose external-effect projections would begin on history
   * without a stated start. The integrations call it before they start this runner; a runner that
   * the application builds refuses each such projection when it runs. Stores that do not answer
   * within five seconds hold up no start.
   *
   * @throws SubscriptionStartRefusedException naming every such projection
   * @hidden
   */
  @Internal
  public void requireStatedStarts() {
    SubscriptionStart.requireStated(
        registrations.stream()
            .map(
                reg ->
                    SubscriptionStart.ofProjection(
                        reg.name(),
                        reg.options().startAt().orElse(null),
                        reg.deliveryMode(),
                        eventStore,
                        checkpoints.get(reg.name()).checkpoints(),
                        TimeSource.of(clock).instant()))
            .toList());
  }

  /**
   * Starts all registered projections, each on its own virtual thread. Logs nothing about delivery
   * modes itself: each per-registration {@code ContinuousProjectionRunner.run} logs its verdict
   * once.
   *
   * @throws IllegalStateException if already started
   */
  public void start() {
    // A reset in progress finishes before the claim: start() waits for it rather than racing it.
    synchronized (resetLock) {
      synchronized (threadsLock) {
        if (!started.compareAndSet(false, true)) {
          throw new IllegalStateException("MultiProjectionRunner already started");
        }
        starts++;
        startThreads();
      }
    }
  }

  private void startThreads() {
    // One backlog for all of them: the gauge covers the whole store.
    var deadLetterBacklog = new DeadLetterBacklog(deadLetterStore);
    for (var reg : registrations) {
      // The registration's own checkpoint: the offset store it reads and the processor that commits
      // it always come from the same target (or both from the runner's default).
      ConsumerCheckpoint checkpoint = checkpoints.get(reg.name());
      ProjectionBatching sizes = reg.options().batching().orElse(batching);
      var builder =
          ContinuousProjectionRunner.builder()
              .eventStore(eventStore)
              .offsetStore(checkpoint.checkpoints())
              .fetchSize(sizes.fetchSize())
              .batchSize(sizes.batchSize())
              // build() has compared the sizes of every registration.
              .withoutBatchingWarning()
              .subscriptionConfig(subscriptionConfig)
              .appendSignal(appendSignal)
              .atomicProcessor(checkpoint.processor())
              .checkpointTargetName(checkpoint.targetName())
              .errorStrategy(reg.errorStrategy())
              .deadLetterStore(deadLetterStore)
              .deadLetterBacklog(deadLetterBacklog)
              .metrics(metrics)
              // Same leadership instance threaded into every per-registration runner: the
              // projection name is the leadership consumerName, so each name is led independently
              // (one dedicated connection can hold many advisory locks).
              .leadership(leadership)
              // Same poison-vs-transient classifier threaded into every per-registration runner
              // (mirrors how leadership is threaded); defaults to
              // ProjectionErrorClassifier.DEFAULT.
              .classifier(classifier)
              // Same health contributor threaded into every per-registration runner so each
              // projection's live subscription registers itself and reports delivery health;
              // SubscriptionHealthContributor.NOOP tracks nothing.
              .healthContributor(healthContributor)
              .tracing(tracing);
      if (clock != null) {
        builder.clock(clock);
      }
      var runner = builder.build();

      runners.put(reg.name(), runner);

      Thread thread =
          Thread.ofVirtual()
              .name("projection-" + reg.name().value())
              .start(
                  () -> {
                    try {
                      runner.run(
                          reg.name(), reg.projection(), reg.deliveryMode(), null, startOf(reg));
                    } catch (SubscriptionStartRefusedException _) {
                      // The runner has logged it.
                    } catch (Throwable e) {
                      // Catch Throwable, not just Exception. An Error propagating out
                      // of run() (e.g. an AssertionError during catch-up) would otherwise unwind
                      // the virtual thread via the default handler and go unlogged here. The run()
                      // finally has already set state=ERROR and marked the projection terminally
                      // DOWN and resigned leadership for this name, so a standby
                      // replica takes over immediately — nothing to resign here; we only log.
                      logger.error(
                          "Projection '{}' failed",
                          reg.name().value(),
                          ProjectionConsumer.loggable(e));
                    }
                  });

      threads.put(reg.name(), thread);
    }
  }

  /** The start the registration states; its runner is built with the sizes. */
  private static ProjectionOptions startOf(ProjectionRegistration reg) {
    return reg.options()
        .startAt()
        .map(ProjectionOptions.DEFAULT::startAt)
        .orElse(ProjectionOptions.DEFAULT);
  }

  /**
   * Waits until the start of {@code name} is recorded, by this instance or another one. {@link
   * #start()} returns before that: an event appended in between may lie at or before the head the
   * projection begins at, and is then not processed. Every event appended after an answer that
   * {@link AwaitedStart#orElseThrow()} passes is.
   *
   * <p>Call it after {@link #start()}: before, it does not wait, it looks once and returns what is
   * recorded.
   *
   * <p>A projection that states no start records it once it leads.
   *
   * @param name the registered projection
   * @param timeout how long to wait at most; zero looks once
   * @return {@link AwaitedStart.Status#BEGUN} with the global offset it began after, or why there
   *     is none
   * @throws IllegalArgumentException if no projection of that name is registered
   */
  public AwaitedStart awaitBegun(ProjectionName name, Duration timeout) {
    ConsumerCheckpoint checkpoint = checkpoints.get(name);
    if (checkpoint == null) {
      throw new IllegalArgumentException(
          "No projection registered as '" + LogSanitizer.sanitizeForLog(name.value()) + "'");
    }
    ContinuousProjectionRunner runner = started.get() ? runners.get(name) : null;
    return runner != null
        ? runner.awaitBegun(name, timeout)
        : AwaitedStart.recorded(checkpoint.start());
  }

  /**
   * Stops all projections and waits up to the configured stop timeout for each thread to exit.
   * Threads are interrupted so backoff sleeps and live-mode waits end promptly; an in-flight batch
   * is not cut short: the interrupt is held until its commit finishes, as in {@link
   * ContinuousProjectionRunner#close()}.
   *
   * <p>If a thread does not exit within the timeout (e.g. stuck inside a projection), this runner
   * stays in the started state and {@link #start()} keeps throwing {@link IllegalStateException} —
   * restarting would run a duplicate runner against the same projection names, clobbering their
   * offset rows while the old thread is still alive.
   */
  public void stop() {
    Map<ProjectionName, ContinuousProjectionRunner> running;
    Map<ProjectionName, Thread> begun;
    long stopped;
    synchronized (threadsLock) {
      if (!started.get()) {
        return;
      }
      running = Map.copyOf(runners);
      begun = Map.copyOf(threads);
      stopped = starts;
    }
    // requestStop() only flips each runner's flag (non-blocking), so all runners are signalled
    // before any join; runner.close() would interrupt and join serially per runner instead.
    for (var runner : running.values()) {
      runner.requestStop();
    }
    boolean allStopped = true;
    for (var entry : begun.entrySet()) {
      Thread thread = entry.getValue();
      // The interrupt wakes backoff/live-mode sleeps (up to 60s — longer than the stop timeout)
      // so the flag is observed before the join times out. It goes through the runner, which
      // holds it back while the run is in a store write (a batch commit, a resign) and delivers it
      // afterwards; a thread whose run() has not claimed the runner yet is interrupted directly
      // (the stop requested above is held for that run()).
      ContinuousProjectionRunner runner = running.get(entry.getKey());
      if (runner == null || !runner.interruptRun()) {
        thread.interrupt();
      }
      try {
        thread.join(stopTimeoutMs);
      } catch (InterruptedException _) {
        Thread.currentThread().interrupt();
        logger.warn(
            "Interrupted while waiting for projection '{}' to stop", entry.getKey().value());
      }
      if (thread.isAlive()) {
        allStopped = false;
        logger.error(
            "Projection '{}' did not stop within {} ms — restart stays blocked so a duplicate"
                + " runner cannot clobber its offsets",
            entry.getKey().value(),
            stopTimeoutMs);
      }
    }
    synchronized (threadsLock) {
      if (allStopped && starts == stopped) {
        started.set(false);
      }
    }
  }

  /**
   * Returns current status for all projections.
   *
   * @return map of projection name to status
   */
  public Map<ProjectionName, ProjectionStatus> status() {
    var result = new LinkedHashMap<ProjectionName, ProjectionStatus>();
    for (var reg : registrations) {
      var runner = runners.get(reg.name());
      ProjectionState state = runner != null ? runner.state() : ProjectionState.PENDING;
      String lastError = runner != null ? runner.lastError() : null;
      var lastOffset = checkpoints.get(reg.name()).position();
      result.put(reg.name(), new ProjectionStatus(reg.name(), state, lastOffset, lastError));
    }
    return result;
  }

  /**
   * Rewinds one registration's checkpoint to the start so it replays from the beginning on the next
   * {@link #start()}. The checkpoint rewound is the one the registration reads: in its {@link
   * CheckpointTarget}'s store when it was registered with one, otherwise in the runner-wide offset
   * store. As with {@link org.streamrune.core.projection.ProjectionRunner#reset}, the checkpoint is
   * all this resets: read models and dead-letter entries are left untouched.
   *
   * <p>A {@link #start()} called while the reset runs waits for it to finish.
   *
   * @param name the registered projection to rewind
   * @throws IllegalArgumentException if no projection of that name is registered
   * @throws IllegalStateException if the runner is started (a running batch could save a higher
   *     offset after the reset, undoing it), or if the offset store's reset returned without
   *     rewinding the checkpoint
   */
  public void reset(ProjectionName name) {
    ConsumerCheckpoint checkpoint = checkpoints.get(name);
    if (checkpoint == null) {
      throw new IllegalArgumentException(
          "No projection registered as '" + LogSanitizer.sanitizeForLog(name.value()) + "'");
    }
    // Held for the whole rewind, so a concurrent start() waits until it is done.
    synchronized (resetLock) {
      if (started.get()) {
        throw new IllegalStateException(
            "MultiProjectionRunner is started: stop it before resetting '"
                + LogSanitizer.sanitizeForLog(name.value())
                + "'");
      }
      checkpoint.reset();
    }
  }

  @Override
  public void close() {
    stop();
  }

  /**
   * Creates a new builder.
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
    private SubscriptionConfig subscriptionConfig = SubscriptionConfig.DEFAULT;
    private AtomicBatchProcessor atomicProcessor;
    private ProjectionDeadLetterStore deadLetterStore;
    private Duration stopTimeout = DEFAULT_STOP_TIMEOUT;
    private StreamRuneMetrics metrics = StreamRuneMetrics.NOOP;
    private SubscriptionLeadership leadership = SubscriptionLeadership.NOOP;
    private org.streamrune.core.projection.ProjectionErrorClassifier classifier =
        org.streamrune.core.projection.ProjectionErrorClassifier.DEFAULT;
    private SubscriptionHealthContributor healthContributor = SubscriptionHealthContributor.NOOP;
    private Clock clock;
    private StreamRuneTracing tracing = StreamRuneTracing.NOOP;
    private AppendSignal appendSignal = AppendSignal.NOOP;
    private final List<ProjectionRegistration> registrations = new ArrayList<>();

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
     * Sets the offset store of the runner's default pair: the checkpoints of every registration
     * registered without a {@link CheckpointTarget} are read from it, and committed by {@link
     * #atomicProcessor}. Set both or neither; neither requires a target on every registration.
     *
     * @param store the offset store of the default pair
     * @return this builder
     */
    public Builder offsetStore(OffsetStore store) {
      this.offsetStore = store;
      return this;
    }

    /**
     * The most events read from the event store at a time while a projection catches up (100 by
     * default), for every registration without {@linkplain
     * ProjectionOptions#batching(ProjectionBatching) sizes} of its own. It limits the batch: see
     * {@link #batchSize(int)}.
     *
     * @param size the fetch size, at least 1
     * @return this builder
     */
    public Builder fetchSize(int size) {
      this.fetchSize = size;
      return this;
    }

    /**
     * The most events handed to a projection at a time (50 by default), for every registration
     * without {@linkplain ProjectionOptions#batching(ProjectionBatching) sizes} of its own. While a
     * projection catches up, a batch holds at most {@link #fetchSize(int)} events: with a larger
     * batch size {@link #build()} logs one WARN.
     *
     * @param size the batch size, at least 1
     * @return this builder
     */
    public Builder batchSize(int size) {
      this.batchSize = size;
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
     * Sets the processor of the runner's default pair: every registration registered without a
     * {@link CheckpointTarget} commits through it, advancing its checkpoint in {@link
     * #offsetStore}. Pass the {@code JdbcProjectionRepository} your {@code TRANSACTIONAL_LOCAL} /
     * {@code EXTERNAL_EFFECT} projections write to, or {@link
     * AtomicBatchProcessor#nonAtomicAtLeastOnce()} for {@code AT_LEAST_ONCE_IDEMPOTENT}
     * projections. A {@code JdbcProjectionRepository} checkpoints in {@code readmodel_checkpoint},
     * so its {@link #offsetStore} is {@code PostgresReadModelCheckpoints} on the same {@code
     * DataSource}, never a {@code PostgresOffsetStore}; or register its projections with {@code
     * PostgresReadModelStore#checkpointTarget()}. Set both or neither; neither requires a target on
     * every registration. {@link #build()} checks each registration's declared mode against the
     * processor it commits through.
     *
     * @param processor the batch processor of the default pair
     * @return this builder
     */
    public Builder atomicProcessor(AtomicBatchProcessor processor) {
      this.atomicProcessor = processor;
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

    /**
     * How long {@link #stop()} waits for each projection thread to exit before declaring it stuck
     * and blocking restarts. Defaults to 30 seconds.
     *
     * @param timeout how long {@link #stop()} waits for each projection thread
     * @return this builder
     */
    public Builder stopTimeout(Duration timeout) {
      this.stopTimeout = timeout;
      return this;
    }

    /**
     * Sets the metrics collector propagated to every per-projection {@link
     * ContinuousProjectionRunner}. Optional; the default {@link StreamRuneMetrics#NOOP} records
     * nothing.
     *
     * @param metrics the metrics; not {@code null}
     * @return this builder
     */
    public Builder metrics(StreamRuneMetrics metrics) {
      this.metrics = Objects.requireNonNull(metrics, "metrics is required");
      return this;
    }

    /**
     * Sets the single-active-consumer leadership coordinator threaded into every per-projection
     * {@link ContinuousProjectionRunner}. Optional; defaults to {@link SubscriptionLeadership#NOOP}
     * (always leader), so single-instance behavior is unchanged. Each projection name is led
     * independently.
     *
     * @param leadership the leadership; not {@code null}
     * @return this builder
     */
    public Builder leadership(SubscriptionLeadership leadership) {
      this.leadership = Objects.requireNonNull(leadership, "leadership is required");
      return this;
    }

    /**
     * Sets the poison-vs-transient error classifier threaded into every per-projection {@link
     * ContinuousProjectionRunner} (mirrors how {@link #leadership(SubscriptionLeadership)} is
     * threaded). Optional; defaults to {@link
     * org.streamrune.core.projection.ProjectionErrorClassifier#DEFAULT} (infrastructure/SQL/IO
     * errors are TRANSIENT and retried; everything else is POISON and skipped or dead-lettered, by
     * the registration's error strategy). Not consulted by HALT.
     *
     * @param classifier the error classifier
     * @return this builder
     */
    public Builder classifier(org.streamrune.core.projection.ProjectionErrorClassifier classifier) {
      this.classifier =
          classifier != null
              ? classifier
              : org.streamrune.core.projection.ProjectionErrorClassifier.DEFAULT;
      return this;
    }

    /**
     * Sets the subscription health contributor threaded into every per-projection {@link
     * ContinuousProjectionRunner}. Optional; when present, each projection's live subscription
     * registers itself so the health endpoint lists it and reflects its state, and delivery
     * outcomes feed the contributor. The default {@link SubscriptionHealthContributor#NOOP} tracks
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
     * The clock handed to every per-projection {@link ContinuousProjectionRunner} ({@link
     * ContinuousProjectionRunner.Builder#clock}): it stamps their dead-letter entries and times
     * their batches and deliveries. Optional; without one they read the system's time, and a system
     * clock leaves their timing on {@link System#nanoTime()}.
     *
     * @param clock the clock; not {@code null}
     * @return this builder
     */
    public Builder clock(Clock clock) {
      this.clock = Objects.requireNonNull(clock, "clock is required");
      return this;
    }

    /**
     * The tracing every registered projection's batches are traced through, as the span {@code
     * projection/{name}/process} (default {@link StreamRuneTracing#NOOP}, which traces nothing). It
     * is handed to the {@link ContinuousProjectionRunner} of each registration; see {@link
     * ContinuousProjectionRunner.Builder#tracing}.
     *
     * @param tracing the tracing; not {@code null}
     * @return this builder
     */
    public Builder tracing(StreamRuneTracing tracing) {
      this.tracing = Objects.requireNonNull(tracing, "tracing is required");
      return this;
    }

    /**
     * The signal of the event store's appends, handed to every per-projection {@link
     * ContinuousProjectionRunner} ({@link ContinuousProjectionRunner.Builder#appendSignal}): it
     * wakes each projection's live subscription. Optional; {@link AppendSignal#NOOP}, the default,
     * leaves the polling interval.
     *
     * @param appendSignal the signal; not {@code null}
     * @return this builder
     */
    public Builder appendSignal(AppendSignal appendSignal) {
      this.appendSignal = Objects.requireNonNull(appendSignal, "appendSignal is required");
      return this;
    }

    /**
     * Registers a projection with the default HALT error strategy and its delivery mode.
     *
     * @param name the name of the projection
     * @param projection the projection to run
     * @param mode how the projection is delivered
     * @return this builder
     */
    public Builder register(
        ProjectionName name, Projection projection, ProjectionDeliveryMode mode) {
      registrations.add(new ProjectionRegistration(name, projection, mode));
      return this;
    }

    /**
     * Registers a projection with an explicit error strategy and its delivery mode.
     *
     * @param name the name of the projection
     * @param projection the projection to run
     * @param strategy what the runner does when the projection fails
     * @param mode how the projection is delivered
     * @return this builder
     */
    public Builder register(
        ProjectionName name,
        Projection projection,
        ProjectionErrorStrategy strategy,
        ProjectionDeliveryMode mode) {
      registrations.add(new ProjectionRegistration(name, projection, strategy, mode));
      return this;
    }

    /**
     * Registers a projection that reads its checkpoint from and commits through {@code target}
     * instead of the runner's default pair. {@link #build()} checks its delivery mode, its name and
     * (under real leadership) its fencing against {@code target}'s processor.
     *
     * @param name unique projection name
     * @param projection the projection
     * @param strategy how failures are handled
     * @param mode the delivery guarantee this projection declares
     * @param target the pair this registration reads and commits through; {@code null} uses the
     *     runner's default pair
     * @return this builder
     */
    public Builder register(
        ProjectionName name,
        Projection projection,
        ProjectionErrorStrategy strategy,
        ProjectionDeliveryMode mode,
        CheckpointTarget target) {
      return register(name, projection, strategy, mode, target, null);
    }

    /**
     * Registers a projection as {@link #register(ProjectionName, Projection,
     * ProjectionErrorStrategy, ProjectionDeliveryMode, CheckpointTarget)} does, with the settings
     * of {@code options}.
     *
     * @param name unique projection name
     * @param projection the projection
     * @param strategy how failures are handled
     * @param mode the delivery guarantee this projection declares
     * @param target the pair this registration reads and commits through; {@code null} uses the
     *     runner's default pair
     * @param options the settings of this registration: its start position, and sizes instead of
     *     the runner's {@link #batchSize(int)} and {@link #fetchSize(int)}; {@code null} states
     *     nothing
     * @return this builder
     */
    public Builder register(
        ProjectionName name,
        Projection projection,
        ProjectionErrorStrategy strategy,
        ProjectionDeliveryMode mode,
        CheckpointTarget target,
        ProjectionOptions options) {
      registrations.add(
          new ProjectionRegistration(name, projection, strategy, mode, target, options));
      return this;
    }

    /**
     * Builds the runner.
     *
     * @return the runner
     */
    public MultiProjectionRunner build() {
      if (eventStore == null) {
        throw new IllegalArgumentException("eventStore is required");
      }
      ConsumerCheckpoint.requireWholeDefaultPair(offsetStore, atomicProcessor);
      if (stopTimeout == null || stopTimeout.compareTo(StopTimeouts.LEAST) < 0) {
        // The stop joins with a count of milliseconds, and Thread.join(0) has no bound.
        throw new IllegalArgumentException(
            "stopTimeout must be non-null and at least 1ms (a sub-millisecond value would truncate"
                + " to Thread.join(0), which waits forever), got: "
                + stopTimeout);
      }
      if (registrations.isEmpty()) {
        throw new IllegalArgumentException("at least one projection must be registered");
      }

      var names = new HashSet<ProjectionName>();
      var resolved = new LinkedHashMap<ProjectionName, ConsumerCheckpoint>();
      for (var reg : registrations) {
        // Each registration's checkpoint, in its target or the default pair, resolved once; a
        // registration with neither fails here, by name.
        ConsumerCheckpoint checkpoint =
            ConsumerCheckpoint.resolve(
                reg.name(), reg.target(), offsetStore, atomicProcessor, RUNNER_NAME);
        // A name the processor cannot store read models under fails here, at startup. With
        // the JDBC repository every valid name has a table of its own, so the exact-name duplicate
        // check below is also the check that no two registrations share a read-model table.
        checkpoint.requireNameFits();
        if (!names.add(reg.name())) {
          throw new IllegalArgumentException("Duplicate projection name: " + reg.name().value());
        }
        resolved.put(reg.name(), checkpoint);
      }

      boolean hasDlq =
          registrations.stream().anyMatch(r -> r.errorStrategy() == ProjectionErrorStrategy.DLQ);
      if (hasDlq && deadLetterStore == null) {
        throw new IllegalArgumentException(
            "deadLetterStore is required when any registration uses DLQ strategy");
      }

      // Each registration is checked against the processor IT commits through and its OWN
      // declared mode, so a runner that mixes targets refuses only the offending registration,
      // by name. A refusal here is the same refusal the per-registration
      // ContinuousProjectionRunner would raise at build()/run(), surfaced at build() instead of
      // on a virtual thread.
      for (var reg : registrations) {
        ConsumerCheckpoint checkpoint = resolved.get(reg.name());
        ProjectionFencingPolicy.requireFencingCapable(
            leadership,
            checkpoint.processor(),
            RUNNER_NAME,
            reg.name().value(),
            checkpoint.targetName());
        ProjectionDeliveryPolicy.require(
            reg.projection(),
            reg.deliveryMode(),
            checkpoint.processor(),
            RUNNER_NAME,
            reg.name().value(),
            checkpoint.targetName());
      }

      var sizes = new ProjectionBatching(batchSize, fetchSize);
      var sizesByName = new LinkedHashMap<String, ProjectionBatching>();
      for (var reg : registrations) {
        sizesByName.put(reg.name().value(), reg.options().batching().orElse(sizes));
      }
      ProjectionBatchingWarning.logEach(logger, RUNNER_NAME, sizesByName);

      return new MultiProjectionRunner(
          registrations,
          resolved,
          eventStore,
          sizes,
          subscriptionConfig,
          deadLetterStore,
          stopTimeout,
          metrics,
          leadership,
          classifier,
          healthContributor,
          clock,
          GuardedTracing.of(tracing, metrics),
          appendSignal);
    }
  }
}
