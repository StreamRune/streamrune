package org.streamrune.runtime;

import static org.streamrune.runtime.RunnerLeaseRole.consumerName;

import java.time.Clock;
import java.time.Duration;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;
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
import org.streamrune.core.projection.ProjectionErrorClassifier;
import org.streamrune.core.projection.ProjectionErrorStrategy;
import org.streamrune.core.projection.ProjectionOptions;
import org.streamrune.core.subscription.SubscriptionLeadership;
import org.streamrune.core.subscription.SubscriptionLifecycleState;
import org.streamrune.core.tracing.StreamRuneTracing;
import org.streamrune.core.tracing.TracingArea;
import org.streamrune.core.types.LogSanitizer;
import org.streamrune.core.types.ProjectionName;

/**
 * Cron-triggered projection runner. At each cron fire, drains the projection (loops batch
 * fetch+process until caught up to tail), updates the checkpoint, then sleeps until the next fire.
 * Mirrors {@link MultiProjectionRunner} shape.
 *
 * <p>Each registered projection runs on its own virtual thread.
 *
 * <p>Each registration reads its checkpoint from and commits through one pair: its own {@link
 * CheckpointTarget} when it was registered with one, otherwise the runner-wide {@link
 * Builder#offsetStore} and {@link Builder#atomicProcessor} (the default pair). The two halves never
 * mix. Dead-letter store, leadership, metrics, classifier, health and tracing stay runner-wide.
 */
public final class ScheduledProjectionRunner implements AutoCloseable {

  private static final Logger logger = LoggerFactory.getLogger(ScheduledProjectionRunner.class);
  private static final long STOP_TIMEOUT_MS = 30_000;
  private static final String RUNNER_NAME = "ScheduledProjectionRunner";
  static final Duration DEFAULT_DRAIN_RETRY_INITIAL_BACKOFF = Duration.ofSeconds(1);
  static final Duration DEFAULT_DRAIN_RETRY_MAX_BACKOFF = Duration.ofSeconds(60);
  // Max consecutive TRANSIENT retries under the SKIP and DLQ strategies before a batch is given up
  // and advanced past — bounds a genuinely stuck read-model so it does not retry the tick forever.
  static final int DEFAULT_MAX_TRANSIENT_RETRIES = 50;
  // Max consecutive deterministic read-poison failures at the same checkpoint before the projection
  // HALTs terminally instead of retrying an unreadable event every tick forever. A
  // small bound still tolerates a brief startup race (e.g. the event type not yet registered).
  static final int DEFAULT_MAX_READ_POISON_RETRIES = 5;

  private final List<ScheduledProjectionRegistration> registrations;
  // Each registration's checkpoint, resolved once at build(): in its target, or the default pair.
  private final Map<ProjectionName, ConsumerCheckpoint> checkpoints;
  private final EventStore eventStore;
  private final ProjectionDeadLetterStore deadLetterStore;
  private final ProjectionRunnerMetrics runnerMetrics;
  private final SubscriptionLeadership leadership;
  private final ProjectionErrorClassifier classifier;
  private final SubscriptionHealthContributor healthContributor;
  // Tunable retry knobs — production defaults above; a package-private builder override keeps tests
  // that must exhaust the transient bound fast without slowing production behavior.
  private final Duration drainRetryInitialBackoff;
  private final Duration drainRetryMaxBackoff;
  private final int maxTransientRetries;
  private final int maxReadPoisonRetries;
  private final long stopTimeoutMs;
  // The time the runner reads: the next fire it computes and sleeps until, the fire it records, a
  // dead-letter entry's timestamp, a batch's duration. The builder's clock, or the system's.
  private final TimeSource time;

  // Per projection: the run that start() began, or the last one, or before the first start one that
  // never begins. New with every start(), so nothing of a run reaches the next one but what its
  // status reports at first.
  private final ConcurrentHashMap<ProjectionName, ScheduledRun> runs = new ConcurrentHashMap<>();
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
  private final AtomicBoolean stopping = new AtomicBoolean(false);

  private ScheduledProjectionRunner(Builder b) {
    // Each projection is decorated once, here, so every drain processes it inside its span when the
    // tracing traces projections. One guard for the runner's projections, counting in its metrics.
    StreamRuneTracing projectionTracing = GuardedTracing.of(b.tracing, b.metrics);
    this.registrations =
        b.registrations.stream()
            .map(
                reg ->
                    new ScheduledProjectionRegistration(
                        reg.name(),
                        TracingProjectionDecorator.traced(
                            reg.name(), reg.projection(), projectionTracing),
                        reg.cron(),
                        reg.errorStrategy(),
                        reg.deliveryMode(),
                        reg.target(),
                        reg.options().batching(b.sizesOf(reg))))
            .toList();
    this.checkpoints = Map.copyOf(b.resolvedCheckpoints);
    this.eventStore = b.eventStore;
    this.deadLetterStore = b.deadLetterStore;
    // One instance for the runner, so its projection threads share one backlog-sampling flag.
    this.runnerMetrics =
        new ProjectionRunnerMetrics(b.metrics, new DeadLetterBacklog(b.deadLetterStore), logger);
    this.leadership = b.leadership;
    this.classifier = b.classifier != null ? b.classifier : ProjectionErrorClassifier.DEFAULT;
    this.healthContributor = b.healthContributor;
    this.drainRetryInitialBackoff = b.drainRetryInitialBackoff;
    this.drainRetryMaxBackoff = b.drainRetryMaxBackoff;
    this.maxTransientRetries = b.maxTransientRetries;
    this.maxReadPoisonRetries = b.maxReadPoisonRetries;
    this.stopTimeoutMs = b.stopTimeoutMs;
    this.time = TimeSource.of(b.clock);

    for (var reg : registrations) {
      var notStarted = new ScheduledRun(reg);
      notStarted.consumer.reportAtFirst(
          new ProjectionConsumer.Rounds(null, reg.cron().nextFire(time.instant()), 0), null);
      runs.put(reg.name(), notStarted);
    }
  }

  /**
   * Returns a new {@link Builder}.
   *
   * @return a new builder
   */
  public static Builder builder() {
    return new Builder();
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
                        checkpointOf(reg.name()).checkpoints(),
                        time.instant()))
            .toList());
  }

  /** Starts the runner — spawns a virtual thread per registered projection. */
  public void start() {
    // A reset in progress finishes before the claim: start() waits for it rather than racing it.
    synchronized (resetLock) {
      synchronized (threadsLock) {
        if (!started.compareAndSet(false, true)) {
          throw new IllegalStateException("ScheduledProjectionRunner already started");
        }
        starts++;
        startThreads();
      }
    }
  }

  private void startThreads() {
    for (var reg : registrations) {
      var run = new ScheduledRun(reg);
      ProjectionConsumer before = runs.get(reg.name()).consumer;
      run.consumer.reportAtFirst(before.rounds(), lastErrorOf(before));
      runs.put(reg.name(), run);
      // Register a lifecycle view of this projection with the health contributor (when wired) so
      // health() lists it and overallStatus() reflects its state: a scheduled projection that has
      // stopped or errored surfaces as DOWN instead of the endpoint reporting a silent UP. No-op
      // when no contributor is present.
      registerHealth(run);
      // The one INFO line per registration — build() already accepted the pairing, so this
      // re-evaluation of the pure policy only names the verdict — and the delivery-mode gauge.
      ConsumerCheckpoint checkpoint = checkpointOf(reg.name());
      var verdict =
          ProjectionDeliveryPolicy.require(
              reg.projection(),
              reg.deliveryMode(),
              checkpoint.processor(),
              RUNNER_NAME,
              reg.name().value(),
              checkpoint.targetName());
      logger.info(
          "Projection '{}' delivery mode {} on {} — {}",
          LogSanitizer.sanitizeForLog(reg.name().value()),
          reg.deliveryMode(),
          checkpoint.label(),
          verdict.describe());
      runnerMetrics.recordDeliveryMode(reg.name(), reg.deliveryMode());
      run.begin();
    }
  }

  /**
   * Registers a view of {@code run} with the health contributor. Lag is measured against the
   * checkpoints of the projection's own pair, and the entry names its checkpoint target.
   *
   * <p>The runner takes the lease at a projection's first fire, so the entry reads the role {@code
   * STANDBY} until then, on the only replica too. A projection in {@link
   * ScheduledProjectionState#ERROR} reads {@code RUNNING}, and is DOWN by the terminal mark.
   */
  private void registerHealth(ScheduledRun run) {
    ConsumerCheckpoint checkpoint = checkpointOf(run.name);
    healthContributor.register(
        consumerName(run.name),
        run.consumer.healthView(SubscriptionLifecycleState.RUNNING),
        checkpoint.checkpoints(),
        checkpoint.targetName());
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
   * <p>A stated start is recorded when the runner starts, not at the first fire of the cron. A
   * projection that states none records it at the first fire at which it leads.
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
    ScheduledRun run = runs.get(name);
    return started.get() && run.thread != null
        ? run.start.awaitBegun(timeout, () -> stopping.get() || run.hasEnded())
        : AwaitedStart.recorded(checkpoint.start());
  }

  /**
   * One registration from a {@link #start()} to the end of its thread, which the consumer's loop
   * drives. A stop that gave up its wait for the thread refuses the next start, so there is never a
   * second run beside this one.
   */
  private final class ScheduledRun implements ProjectionConsumer.Run {
    private final ProjectionName name;
    private final CronExpression cron;
    private final SubscriptionStart start;
    private final ProjectionConsumer consumer;
    private final InterruptDeferral interrupts = new InterruptDeferral();
    // Null until the run begins.
    private volatile Thread thread;

    ScheduledRun(ScheduledProjectionRegistration reg) {
      this.name = reg.name();
      this.cron = reg.cron();
      this.start =
          SubscriptionStart.ofProjection(
              name,
              reg.options().startAt().orElse(null),
              reg.deliveryMode(),
              eventStore,
              checkpointOf(name).checkpoints(),
              time.instant());
      this.consumer =
          new ProjectionConsumer(
              name,
              consumerName(name),
              reg.projection(),
              reg.deliveryMode(),
              checkpointOf(name),
              leadership,
              this,
              new ConsumerSettings(
                  reg.options().batching().orElseThrow(),
                  FailureRule.of(reg.errorStrategy()),
                  maxTransientRetries,
                  drainRetryInitialBackoff,
                  drainRetryInitialBackoff,
                  drainRetryMaxBackoff,
                  maxReadPoisonRetries),
              classifier,
              deadLetterStore,
              runnerMetrics,
              healthContributor,
              null,
              time,
              logger);
    }

    void begin() {
      Thread unstarted =
          Thread.ofVirtual().name("scheduled-projection-" + name.value()).unstarted(this::drive);
      thread = unstarted; // before it starts: the thread finds itself here (heldFromClose)
      unstarted.start();
    }

    private void drive() {
      try {
        consumer.run(eventStore, start, new Pacing.OnCron(cron));
      } catch (SubscriptionStartRefusedException _) {
        // Logged where the start was decided; the status reports it.
      } catch (Throwable t) {
        // An Error out of the projection too (an AssertionError, a NoClassDefFoundError): nobody
        // else waits for this thread. The consumer has logged a halt.
        if (!consumer.hasHalted()) {
          logger.error(
              "Projection '{}' terminated on an unrecoverable error",
              name.value(),
              ProjectionConsumer.loggable(t));
        }
      } finally {
        if (consumer.phase() == ProjectionConsumer.Phase.ERROR) {
          // The entry stays registered and DOWN until stop(), and not merely DEGRADED by its lag.
          healthContributor.markTerminalError(consumerName(name));
        }
      }
    }

    /** Whether the run stopped or failed. */
    @Override
    public boolean hasEnded() {
      return switch (consumer.phase()) {
        case STOPPED, ERROR -> true;
        case PENDING, STANDBY, DRAINING, IDLE -> false;
      };
    }

    @Override
    public boolean isRunning() {
      return !stopping.get();
    }

    @Override
    public boolean halt(Runnable haltConsumer) {
      if (stopping.get()) {
        return false;
      }
      haltConsumer.run();
      return true;
    }

    @Override
    public void unlessEnded(Runnable record) {
      record.run(); // the run ends with its thread, which is the caller
    }

    /**
     * Runs {@code write} with {@link #stop()}'s interrupt held back when called on the projection's
     * own thread: the flag is cleared for the call and a stop requested meanwhile (or already
     * flagged) is delivered afterwards. On a virtual thread an interrupt fails every blocking
     * socket call made while the flag is set, so a chunk commit, a dead-letter write, a checkpoint
     * advance, the epoch stamp or the resign would otherwise fail and leave its work unrecorded.
     * Sleeps stay outside, so stop() still cuts them short.
     */
    @Override
    public <T> T heldFromClose(Supplier<T> write) {
      if (thread != Thread.currentThread()) {
        return write.get();
      }
      interrupts.defer();
      try {
        return write.get();
      } finally {
        interrupts.resume();
      }
    }
  }

  /**
   * Signals all projection threads to stop and waits for them to finish.
   *
   * <p>The threads are interrupted to cut a cron or backoff sleep short, but never a store write: a
   * chunk commit, a dead-letter write, a checkpoint advance, the epoch stamp and the resign run
   * with the interrupt held back until they finish (on a virtual thread an interrupt fails every
   * blocking socket call made while the flag is set), so a chunk in flight commits and the lease is
   * released.
   *
   * <p>If a thread does not exit within the join timeout (e.g. stuck inside {@code process()} or a
   * black-holed read), this runner stays in the started/stopping state and {@link #start()} keeps
   * throwing {@link IllegalStateException} — resetting the guards would let a restart spawn a
   * SECOND drain thread against the same projection alongside the still-live stuck one (duplicate
   * offset writes), and would let the stuck thread itself, once it eventually unblocks, re-read
   * {@code !stopping.get()} as true again and resume its own loop.
   */
  public void stop() {
    List<ScheduledRun> begun;
    long stopped;
    synchronized (threadsLock) {
      if (!started.get()) {
        return;
      }
      stopping.set(true);
      begun = runs.values().stream().filter(run -> run.thread != null).toList();
      stopped = starts;
    }
    for (var run : begun) {
      run.interrupts.interrupt(run.thread);
    }
    boolean anyStuck = false;
    for (var run : begun) {
      Thread t = run.thread;
      try {
        t.join(stopTimeoutMs);
      } catch (InterruptedException _) {
        Thread.currentThread().interrupt();
        logger.warn("Interrupted while waiting for projection '{}' to stop", run.name.value());
      }
      if (t.isAlive()) {
        anyStuck = true;
        logger.warn(
            "Projection '{}' thread did not stop within {}ms; leaving the runner not-restartable"
                + " so a restart cannot spawn a duplicate drain against the same projection."
                + " Investigate the stuck thread.",
            run.name.value(),
            stopTimeoutMs);
      }
    }
    if (anyStuck) {
      // Do NOT reset `stopping` or `started` while any joined thread is still alive —
      // see the class-level contract in the javadoc above.
      return;
    }
    synchronized (threadsLock) {
      if (starts != stopped) {
        return;
      }
      // Drop each projection from the health view — a stopped runner should not linger as a
      // registered subscription.
      for (var reg : registrations) {
        healthContributor.unregister(consumerName(reg.name()));
      }
      // Reset both guards so start() can be called again on the same instance — matches the
      // restartable lifecycle contract (actuator restart, context refresh).
      stopping.set(false);
      started.set(false);
    }
  }

  /**
   * Returns an immutable snapshot of the current status for each registered projection, keyed by
   * projection name. A projection reads {@link ScheduledProjectionState#ERROR} before its lease is
   * given back; {@link #stop()} returns after that.
   *
   * @return an immutable snapshot of the status of each projection
   */
  public Map<ProjectionName, ScheduledProjectionStatus> status() {
    var result = new LinkedHashMap<ProjectionName, ScheduledProjectionStatus>();
    for (var reg : registrations) {
      ProjectionConsumer consumer = runs.get(reg.name()).consumer;
      ScheduledProjectionState state = stateOf(consumer.phase()); // first: ERROR has its reason
      ProjectionConsumer.Rounds rounds = consumer.rounds();
      result.put(
          reg.name(),
          new ScheduledProjectionStatus(
              reg.name(),
              state,
              checkpointOf(reg.name()).position(),
              rounds.lastEnded(),
              rounds.next(),
              rounds.batchesOfLast(),
              lastErrorOf(consumer)));
    }
    return result;
  }

  /**
   * Rewinds one registration's checkpoint to the start so it replays from the beginning on its next
   * fire after {@link #start()}. The checkpoint rewound is the one the registration reads: in its
   * {@link CheckpointTarget}'s store when it was registered with one, otherwise in the runner-wide
   * offset store. As with {@link org.streamrune.core.projection.ProjectionRunner#reset}, the
   * checkpoint is all this resets: read models and dead-letter entries are left untouched.
   *
   * <p>A {@link #start()} called while the reset runs waits for it to finish.
   *
   * @param name the registered projection to rewind
   * @throws IllegalArgumentException if no projection of that name is registered
   * @throws IllegalStateException if the runner is started (a running drain could save a higher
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
            RUNNER_NAME
                + " is started: stop it before resetting '"
                + LogSanitizer.sanitizeForLog(name.value())
                + "'");
      }
      checkpoint.reset();
    }
  }

  /** The checkpoint {@code name} reads and commits. */
  private ConsumerCheckpoint checkpointOf(ProjectionName name) {
    return checkpoints.get(name);
  }

  @Override
  public void close() {
    stop();
  }

  private static ScheduledProjectionState stateOf(ProjectionConsumer.Phase phase) {
    return switch (phase) {
      case PENDING -> ScheduledProjectionState.PENDING;
      case STANDBY, IDLE -> ScheduledProjectionState.SLEEPING;
      case DRAINING -> ScheduledProjectionState.RUNNING;
      case STOPPED -> ScheduledProjectionState.STOPPED;
      case ERROR -> ScheduledProjectionState.ERROR;
    };
  }

  /** What ended the run, or else the failure that is tried again now. */
  private static String lastErrorOf(ProjectionConsumer consumer) {
    String terminal = consumer.terminalError();
    return terminal != null ? terminal : consumer.lastFailure();
  }

  // --- Builder ---

  /** Builder for {@link ScheduledProjectionRunner}. */
  public static final class Builder {
    private EventStore eventStore;
    private OffsetStore offsetStore;
    private int fetchSize = ProjectionBatching.DEFAULT.fetchSize();
    private int batchSize = ProjectionBatching.DEFAULT.batchSize();
    private AtomicBatchProcessor atomicProcessor;
    private ProjectionDeadLetterStore deadLetterStore;
    private StreamRuneMetrics metrics = StreamRuneMetrics.NOOP;
    private SubscriptionLeadership leadership = SubscriptionLeadership.NOOP;
    private ProjectionErrorClassifier classifier = ProjectionErrorClassifier.DEFAULT;
    private SubscriptionHealthContributor healthContributor = SubscriptionHealthContributor.NOOP;
    private Duration drainRetryInitialBackoff = DEFAULT_DRAIN_RETRY_INITIAL_BACKOFF;
    private Duration drainRetryMaxBackoff = DEFAULT_DRAIN_RETRY_MAX_BACKOFF;
    private int maxTransientRetries = DEFAULT_MAX_TRANSIENT_RETRIES;
    private int maxReadPoisonRetries = DEFAULT_MAX_READ_POISON_RETRIES;
    private long stopTimeoutMs = STOP_TIMEOUT_MS;
    private Clock clock;
    private StreamRuneTracing tracing = StreamRuneTracing.NOOP;
    private final List<ScheduledProjectionRegistration> registrations = new ArrayList<>();
    // Filled by build(): each registration's resolved checkpoint, handed to the runner.
    private final Map<ProjectionName, ConsumerCheckpoint> resolvedCheckpoints =
        new LinkedHashMap<>();

    /**
     * Test-only: overrides the whole-tick drain-retry backoff bounds. Production uses {@link
     * #DEFAULT_DRAIN_RETRY_INITIAL_BACKOFF}/{@link #DEFAULT_DRAIN_RETRY_MAX_BACKOFF}.
     * Package-private so the transient-retry-budget test can exhaust the bound without minutes of
     * real backoff.
     */
    Builder drainRetryBackoff(Duration initial, Duration max) {
      this.drainRetryInitialBackoff = initial;
      this.drainRetryMaxBackoff = max;
      return this;
    }

    /**
     * Test-only: overrides the max consecutive TRANSIENT retries before a batch is skipped or
     * dead-lettered. Production uses {@link #DEFAULT_MAX_TRANSIENT_RETRIES}. Package-private.
     */
    Builder maxTransientRetries(int n) {
      this.maxTransientRetries = n;
      return this;
    }

    /**
     * Test-only: overrides the max consecutive deterministic read-poison failures before the
     * projection HALTs terminally. Production uses {@link #DEFAULT_MAX_READ_POISON_RETRIES}.
     * Package-private so the read-poison test halts fast.
     */
    Builder maxReadPoisonRetries(int n) {
      this.maxReadPoisonRetries = n;
      return this;
    }

    /**
     * Test-only: overrides the {@link #stop()} per-thread join timeout. Production uses {@link
     * #STOP_TIMEOUT_MS} (30s). Package-private so the stuck-thread test can shrink it and make the
     * join provably time out without a 30s wait, mirroring OutboxPoller's closeJoinTimeoutMs seam.
     */
    Builder stopTimeoutMs(long stopTimeoutMs) {
      this.stopTimeoutMs = stopTimeoutMs;
      return this;
    }

    /** Creates an empty builder. */
    public Builder() {}

    /**
     * Sets the event store from which events are read.
     *
     * @param es the event store to read from
     * @return this builder
     */
    public Builder eventStore(EventStore es) {
      this.eventStore = es;
      return this;
    }

    /**
     * Sets the offset store of the runner's default pair: the checkpoints of every registration
     * registered without a {@link CheckpointTarget} are read from it, and committed by {@link
     * #atomicProcessor}. Set both or neither; neither requires a target on every registration.
     *
     * @param os the offset store of the default pair
     * @return this builder
     */
    public Builder offsetStore(OffsetStore os) {
      this.offsetStore = os;
      return this;
    }

    /**
     * Maximum number of events fetched per read call (default: 100), for every registration without
     * {@linkplain ProjectionOptions#batching(ProjectionBatching) sizes} of its own. It limits the
     * batch: see {@link #batchSize(int)}.
     *
     * @param n the most events fetched per read call
     * @return this builder
     */
    public Builder fetchSize(int n) {
      this.fetchSize = n;
      return this;
    }

    /**
     * Maximum number of events passed to the projection per {@code process()} call (default: 50),
     * for every registration without {@linkplain ProjectionOptions#batching(ProjectionBatching)
     * sizes} of its own. A batch holds at most {@link #fetchSize(int)} events: with a larger batch
     * size {@link #build()} logs one WARN.
     *
     * @param n the most events passed to the projection per call
     * @return this builder
     */
    public Builder batchSize(int n) {
      this.batchSize = n;
      return this;
    }

    /**
     * Sets the processor of the runner's default pair: every registration registered without a
     * {@link CheckpointTarget} commits through it, advancing its checkpoint in {@link
     * #offsetStore}. Set both or neither; neither requires a target on every registration. Pass the
     * {@code JdbcProjectionRepository} your {@code TRANSACTIONAL_LOCAL} / {@code EXTERNAL_EFFECT}
     * projections write to, so each chunk's read-model write and its offset checkpoint commit — or
     * roll back — in one transaction for those registrations, giving SCHEDULED projections the same
     * split-brain guard the continuous and polling runners have; or {@link
     * AtomicBatchProcessor#nonAtomicAtLeastOnce()} for a runner of {@code AT_LEAST_ONCE_IDEMPOTENT}
     * projections. A transactional registration's {@code process(batch, repository)} override must
     * write through the supplied transaction-scoped repository (the framework's {@link
     * org.streamrune.core.projection.BaseProjection} does this transparently). A {@code
     * JdbcProjectionRepository} checkpoints in {@code readmodel_checkpoint}, so its {@link
     * #offsetStore} is {@code PostgresReadModelCheckpoints} on the same {@code DataSource} ({@code
     * PostgresReadModelStore#checkpointTarget()}), never a {@code PostgresOffsetStore}. {@link
     * #build()} checks each registration's declared mode against the processor.
     *
     * @throws IllegalArgumentException if {@code processor} is {@code null}
     * @param processor the processor of the default pair
     * @return this builder
     */
    public Builder atomicProcessor(AtomicBatchProcessor processor) {
      if (processor == null) {
        throw new IllegalArgumentException(
            "atomicProcessor cannot be null: pass the JdbcProjectionRepository your"
                + " TRANSACTIONAL_LOCAL projections write to, or"
                + " AtomicBatchProcessor.nonAtomicAtLeastOnce()");
      }
      this.atomicProcessor = processor;
      return this;
    }

    /**
     * Dead-letter store required when any projection uses {@link ProjectionErrorStrategy#DLQ}.
     *
     * @param s the dead-letter store
     * @return this builder
     */
    public Builder deadLetterStore(ProjectionDeadLetterStore s) {
      this.deadLetterStore = s;
      return this;
    }

    /**
     * Sets the metrics collector. Optional; the default {@link StreamRuneMetrics#NOOP} records
     * nothing. Records processed/failed counts and processing duration per chunk, tagged with the
     * projection name.
     *
     * @param m the metrics; not {@code null}
     * @return this builder
     */
    public Builder metrics(StreamRuneMetrics m) {
      this.metrics = Objects.requireNonNull(m, "metrics is required");
      return this;
    }

    /**
     * Sets the single-active-consumer leadership coordinator. Optional; defaults to {@link
     * SubscriptionLeadership#NOOP} (always leader), so single-instance behavior is unchanged. When
     * a real leadership is injected, only the leader for a projection's name drains its ticks; a
     * non-leader skips each tick until it takes over on the leader's death.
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
     * (retry the tick with backoff, skip or dead-letter only if the bound is exhausted) from a
     * POISON batch (skip or dead-letter after the first failure). Optional; defaults to {@link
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
     * Sets the subscription health contributor. Optional; when present, each scheduled projection
     * is registered with it (so {@code health()} lists it and {@code overallStatus()} reflects its
     * state) and each chunk's processing outcome feeds the contributor's success/error counters.
     * The default {@link SubscriptionHealthContributor#NOOP} tracks nothing.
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
     * The clock the runner reads time from: it computes each projection's next fire from it,
     * records the fire ({@link ScheduledProjectionStatus#lastFireAt()}), stamps a dead-letter
     * entry's {@code failedAt} and times each batch for {@code streamrune.projections.duration}.
     * Optional; without one the runner reads {@link Clock#systemUTC()} and times with {@link
     * System#nanoTime()}, and a system clock leaves the timing on {@code System.nanoTime()} too.
     *
     * <p>The runner sleeps in real time for the distance its clock computes to the next fire, and
     * fires when it wakes: advancing the clock neither shortens the sleep of a started runner nor
     * fires a projection, and on a clock that does not move, a started runner fires each time that
     * distance passes in real time. A test reads {@link ScheduledProjectionRunner#status()} without
     * starting the runner, or waits real time.
     *
     * @param clock the clock; not {@code null}
     * @return this builder
     */
    public Builder clock(Clock clock) {
      this.clock = Objects.requireNonNull(clock, "clock is required");
      return this;
    }

    /**
     * The tracing each drain's batches are traced through, as the span {@code
     * projection/{name}/process} (default {@link StreamRuneTracing#NOOP}, which traces nothing).
     * When its {@link TracingArea#PROJECTION} area is on, the runner decorates every registered
     * projection with a {@link TracingProjectionDecorator}; a projection that already is one is not
     * decorated again.
     *
     * @param tracing the tracing; not {@code null}
     * @return this builder
     */
    public Builder tracing(StreamRuneTracing tracing) {
      this.tracing = Objects.requireNonNull(tracing, "tracing is required");
      return this;
    }

    /**
     * Registers a projection with a cron expression, the default HALT error strategy and its
     * delivery mode.
     *
     * @param name unique projection name
     * @param p the projection
     * @param cron Spring 6-field cron expression, read in UTC
     * @param mode the delivery guarantee this projection declares
     * @throws IllegalArgumentException if the cron is invalid
     * @return this builder
     */
    public Builder register(
        ProjectionName name, Projection p, String cron, ProjectionDeliveryMode mode) {
      return register(name, p, cron, ProjectionErrorStrategy.HALT, mode);
    }

    /**
     * Registers a projection with a cron expression, an explicit error strategy and its delivery
     * mode.
     *
     * @param name unique projection name
     * @param p the projection
     * @param cron Spring 6-field cron expression, read in UTC
     * @param strategy how to handle processing failures
     * @param mode the delivery guarantee this projection declares
     * @throws IllegalArgumentException if the cron is invalid
     * @return this builder
     */
    public Builder register(
        ProjectionName name,
        Projection p,
        String cron,
        ProjectionErrorStrategy strategy,
        ProjectionDeliveryMode mode) {
      return register(name, p, cron, strategy, mode, null);
    }

    /**
     * Registers a projection with a cron expression, an explicit error strategy and its delivery
     * mode, reading its checkpoint from and committing through {@code target} instead of the
     * runner's default pair. {@link #build()} checks its delivery mode, its name and (under real
     * leadership) its fencing against {@code target}'s processor.
     *
     * @param name unique projection name
     * @param p the projection
     * @param cron Spring 6-field cron expression, read in UTC
     * @param strategy how to handle processing failures
     * @param mode the delivery guarantee this projection declares
     * @param target the pair this registration reads and commits through; {@code null} uses the
     *     runner's default pair
     * @return this builder
     * @throws IllegalArgumentException if the cron is invalid
     */
    public Builder register(
        ProjectionName name,
        Projection p,
        String cron,
        ProjectionErrorStrategy strategy,
        ProjectionDeliveryMode mode,
        CheckpointTarget target) {
      return register(name, p, cron, strategy, mode, target, null);
    }

    /**
     * Registers a projection as {@link #register(ProjectionName, Projection, String,
     * ProjectionErrorStrategy, ProjectionDeliveryMode, CheckpointTarget)} does, with the settings
     * of {@code options}.
     *
     * @param name unique projection name
     * @param p the projection
     * @param cron Spring 6-field cron expression, read in UTC
     * @param strategy how to handle processing failures
     * @param mode the delivery guarantee this projection declares
     * @param target the pair this registration reads and commits through; {@code null} uses the
     *     runner's default pair
     * @param options the settings of this registration: its start position, and sizes instead of
     *     the runner's {@link #batchSize(int)} and {@link #fetchSize(int)}; {@code null} states
     *     nothing
     * @return this builder
     * @throws IllegalArgumentException if the cron is invalid
     */
    public Builder register(
        ProjectionName name,
        Projection p,
        String cron,
        ProjectionErrorStrategy strategy,
        ProjectionDeliveryMode mode,
        CheckpointTarget target,
        ProjectionOptions options) {
      var parsed = CronExpression.parse(cron, ZoneOffset.UTC);
      registrations.add(
          new ScheduledProjectionRegistration(name, p, parsed, strategy, mode, target, options));
      return this;
    }

    /** The registration's own sizes, or the runner's. */
    private ProjectionBatching sizesOf(ScheduledProjectionRegistration reg) {
      return reg.options().batching().orElseGet(() -> new ProjectionBatching(batchSize, fetchSize));
    }

    /**
     * Builds and returns a {@link ScheduledProjectionRunner}.
     *
     * @throws IllegalArgumentException if validation fails
     * @return the runner
     */
    public ScheduledProjectionRunner build() {
      if (eventStore == null) {
        throw new IllegalArgumentException("eventStore is required");
      }
      ConsumerCheckpoint.requireWholeDefaultPair(offsetStore, atomicProcessor);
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
      // The scheduled drain runs the same acquire → stamp → chunked-commit protocol as
      // the continuous runner, so each registration needs the same fencing-capable processor.
      // Each is checked against the processor IT commits through and its OWN declared mode — a
      // runner that mixes targets refuses only the offending registration, by name, and one
      // at-least-once projection never loosens the check for a sibling that declares a
      // transactional mode.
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
      var sizesByName = new LinkedHashMap<String, ProjectionBatching>();
      for (var reg : registrations) {
        sizesByName.put(reg.name().value(), sizesOf(reg));
      }
      ProjectionBatchingWarning.logEach(logger, RUNNER_NAME, sizesByName);
      resolvedCheckpoints.clear();
      resolvedCheckpoints.putAll(resolved);
      return new ScheduledProjectionRunner(this);
    }
  }
}
