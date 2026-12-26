package org.streamrune.runtime;

import static org.streamrune.runtime.RunnerLeaseRole.consumerName;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.EventStore;
import org.streamrune.core.Internal;
import org.streamrune.core.OptimisticLockException;
import org.streamrune.core.StreamRuneMetrics;
import org.streamrune.core.projection.AtomicBatchProcessor;
import org.streamrune.core.projection.CheckpointTarget;
import org.streamrune.core.projection.OffsetStore;
import org.streamrune.core.projection.Projection;
import org.streamrune.core.projection.ProjectionBatching;
import org.streamrune.core.projection.ProjectionCheckpointSaveException;
import org.streamrune.core.projection.ProjectionCommitFencedException;
import org.streamrune.core.projection.ProjectionDeadLetterEntry;
import org.streamrune.core.projection.ProjectionDeadLetterStore;
import org.streamrune.core.projection.ProjectionDeliveryMode;
import org.streamrune.core.projection.ProjectionEpochRegressionException;
import org.streamrune.core.projection.ProjectionErrorClass;
import org.streamrune.core.projection.ProjectionErrorClassifier;
import org.streamrune.core.projection.ProjectionErrorStrategy;
import org.streamrune.core.projection.ProjectionOptions;
import org.streamrune.core.subscription.LeaseRole;
import org.streamrune.core.subscription.SubscriptionLeadership;
import org.streamrune.core.subscription.SubscriptionLifecycle;
import org.streamrune.core.subscription.SubscriptionLifecycleState;
import org.streamrune.core.tracing.StreamRuneTracing;
import org.streamrune.core.tracing.TracingArea;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.LogSanitizer;
import org.streamrune.core.types.ProjectionName;
import org.streamrune.runtime.jdbc.CheckpointRowHeldException;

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

  /** How often a wait looks at the lease. */
  private static final Duration LEASE_CHECK = Duration.ofSeconds(1);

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
  // The no-op updater for a fenced empty-batch checkpoint advance. An empty-batch
  // executeAtomically takes the checkpoint row lock, runs the epoch fence + monotonic guard, and
  // stamps the epoch WITHOUT touching the read model, so the updater writes nothing.
  private static final AtomicBatchProcessor.ProjectionUpdater NO_OP_UPDATER = repository -> {};

  private final List<ScheduledProjectionRegistration> registrations;
  // Each registration's pair, resolved once at build(): its target's, or the runner's default.
  private final Map<ProjectionName, RegistrationCheckpoints> checkpoints;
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
  // dead-letter entry's timestamp, a drain's duration. The builder's clock, or the system's.
  private final TimeSource time;

  private final ConcurrentHashMap<ProjectionName, RuntimeStatus> statuses =
      new ConcurrentHashMap<>();
  private final ConcurrentHashMap<ProjectionName, Thread> threads = new ConcurrentHashMap<>();
  // One per projection thread: stop() interrupts through it, so the interrupt never lands in a
  // store write (see runHeldFromStop).
  private final ConcurrentHashMap<ProjectionName, InterruptDeferral> interrupts =
      new ConcurrentHashMap<>();
  // Per-CHUNK transient-retry budget, keyed by projection and the chunk's START offset. It is
  // fully DECOUPLED from the tick-level drainWithRetry counter: a transient SKIP or
  // DLQ failure rethrows out of drain() and drainWithRetry re-drains, which re-reads the SAME chunk
  // first (its offset did not advance). This state — living on the runner, not on the discarded
  // drain() stack frame — carries the chunk's own accumulated transient count across those
  // re-drains and resets when the offset advances (a new chunk). A whole-tick read/offset failure
  // never touches it, so a read outage cannot inflate a chunk's budget.
  private final ConcurrentHashMap<ProjectionName, ChunkTransientState> chunkTransientStates =
      new ConcurrentHashMap<>();
  // Per-projection count of consecutive deterministic read-poison failures at the current (stuck)
  // checkpoint. A successful read removes the entry, so the count only ever
  // accumulates across the tick-retries that a poison read triggers (the read fails first, so no
  // successful read resets it between attempts). Once it reaches maxReadPoisonRetries the
  // projection HALTs.
  private final ConcurrentHashMap<ProjectionName, Integer> readPoisonFailures =
      new ConcurrentHashMap<>();
  // Per projection: the reads of the event stream that failed in a row, transient and poison
  // alike, across the drains that retry them. A successful read and a standby tick remove the
  // entry. The projection's health view reports it (ReadFailureAware).
  private final ConcurrentHashMap<ProjectionName, Integer> failedReads = new ConcurrentHashMap<>();

  /**
   * The waits in a row for a checkpoint row another transaction holds, as the health entry counts
   * them; absent for none. They end with the lease, unlike the recorded errors.
   */
  private final ConcurrentHashMap<ProjectionName, Integer> checkpointRowWaits =
      new ConcurrentHashMap<>();

  // Per projection: where it starts, new with every start().
  private final ConcurrentHashMap<ProjectionName, SubscriptionStart> starts =
      new ConcurrentHashMap<>();
  // Per projection: tells a commit rejection the next tick's re-read resolves from one that repeats
  // at an unchanged checkpoint (see CommitRejectionTracker).
  private final ConcurrentHashMap<ProjectionName, CommitRejectionTracker> commitRejections =
      new ConcurrentHashMap<>();
  private final AtomicBoolean started = new AtomicBoolean(false);
  // Makes reset() and start()'s claim mutually exclusive: reset() holds it for its whole rewind
  // (checking that the runner is not started inside it), start() claims `started` inside it. The
  // `started` flag alone cannot serve as reset's claim, because stop() clears it unconditionally
  // once every thread has exited: a stop() landing during a reset would release the claim, let a
  // start() through, and the reset's own release would then clear a running runner's flag.
  private final Object resetLock = new Object();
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
      statuses.put(
          reg.name(),
          new RuntimeStatus(
              ScheduledProjectionState.PENDING,
              null,
              reg.cron().nextFire(time.instant()),
              0L,
              null));
    }
  }

  /** Returns a new {@link Builder}. */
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
                        checkpointsOf(reg.name()).checkpoints(),
                        time.instant()))
            .toList());
  }

  /** Starts the runner — spawns a virtual thread per registered projection. */
  public void start() {
    // A reset in progress finishes before the claim: start() waits for it rather than racing it.
    synchronized (resetLock) {
      if (!started.compareAndSet(false, true)) {
        throw new IllegalStateException("ScheduledProjectionRunner already started");
      }
    }

    for (var reg : registrations) {
      // Register a lifecycle view of this projection with the health contributor (when wired) so
      // health() lists it and overallStatus() reflects its state: a scheduled projection that has
      // stopped or errored surfaces as DOWN instead of the endpoint reporting a silent UP. No-op
      // when no contributor is present.
      registerHealth(reg.name());
      // The one INFO line per registration — build() already accepted the pairing, so this
      // re-evaluation of the pure policy only names the verdict — and the delivery-mode gauge.
      RegistrationCheckpoints pair = checkpointsOf(reg.name());
      var verdict =
          ProjectionDeliveryPolicy.require(
              reg.projection(),
              reg.deliveryMode(),
              pair.processor(),
              RUNNER_NAME,
              reg.name().value(),
              pair.targetName());
      logger.info(
          "Projection '{}' delivery mode {} on {} — {}",
          LogSanitizer.sanitizeForLog(reg.name().value()),
          reg.deliveryMode(),
          pair.processorLabel(),
          verdict.describe());
      runnerMetrics.recordDeliveryMode(reg.name(), reg.deliveryMode());
      interrupts.put(reg.name(), new InterruptDeferral());
      starts.put(
          reg.name(),
          SubscriptionStart.ofProjection(
              reg.name(),
              reg.options().startAt().orElse(null),
              reg.deliveryMode(),
              eventStore,
              pair.checkpoints(),
              time.instant()));
      // Published before it starts, so the thread finds itself in the map (runHeldFromStop).
      Thread t =
          Thread.ofVirtual()
              .name("scheduled-projection-" + reg.name().value())
              .unstarted(() -> runLoop(reg));
      threads.put(reg.name(), t);
      t.start();
    }
  }

  /**
   * Registers a {@link SubscriptionLifecycle} view of the scheduled projection {@code name} with
   * the health contributor. The view derives its lifecycle state from the runner's live {@link
   * ScheduledProjectionState}, so a STOPPED/ERROR projection reports DOWN. Pause/resume are
   * unsupported (scheduled projections have no pausable subscription). Lag is measured against the
   * checkpoints of the projection's own pair, and the entry names its checkpoint target.
   */
  private void registerHealth(ProjectionName name) {
    RegistrationCheckpoints pair = checkpointsOf(name);
    healthContributor.register(
        consumerName(name),
        new ScheduledSubscriptionView(name),
        pair.checkpoints(),
        pair.targetName());
  }

  /**
   * Read-only {@link SubscriptionLifecycle} adapter exposing a scheduled projection's state to the
   * health contributor. Only {@link #state()}, {@link #isRunning()}, and {@link #close()} are
   * meaningful; {@link #start()}, {@link #pause()}, and {@link #resume()} throw since the runner —
   * not the health contributor — owns the lifecycle. It reports the role the runner plays under its
   * lease ({@link RunnerLeaseRole}): the runner takes the lease at a projection's first fire, so
   * the view reads {@code STANDBY} until then, on the only replica too, and {@code LEADING} from
   * then on. Its errors — ticks that dead-lettered or skipped a chunk — survive a standby ({@link
   * StandbyKeepsErrors}). The reads of the event stream that failed in a row, across the drains
   * that retry them, count as errors while they last ({@link ReadFailureAware}): a projection whose
   * drains cannot read the next page reads {@code DEGRADED}, not {@code UP}. The waits in a row for
   * a held checkpoint row count the same way.
   */
  private final class ScheduledSubscriptionView
      implements SubscriptionLifecycle, LeaseRoleAware, ReadFailureAware, StandbyKeepsErrors {
    private final ProjectionName name;

    ScheduledSubscriptionView(ProjectionName name) {
      this.name = name;
    }

    @Override
    public LeaseRole leaseRole() {
      return RunnerLeaseRole.of(leadership, name);
    }

    @Override
    public int consecutiveReadFailures() {
      return failedReads.getOrDefault(name, 0) + checkpointRowWaits.getOrDefault(name, 0);
    }

    @Override
    public SubscriptionLifecycleState state() {
      var rs = statuses.get(name);
      if (rs == null || rs.state == ScheduledProjectionState.STOPPED) {
        return SubscriptionLifecycleState.STOPPED;
      }
      // ERROR, RUNNING, SLEEPING, and PENDING all map to RUNNING for lifecycle purposes; the
      // contributor's consecutive-error count (fed by recordError) reports DEGRADED separately.
      return SubscriptionLifecycleState.RUNNING;
    }

    @Override
    public boolean isRunning() {
      return state() == SubscriptionLifecycleState.RUNNING;
    }

    @Override
    public void start() {
      throw new UnsupportedOperationException("lifecycle owned by ScheduledProjectionRunner");
    }

    @Override
    public void pause() {
      throw new UnsupportedOperationException("scheduled projections cannot be paused");
    }

    @Override
    public void resume() {
      throw new UnsupportedOperationException("scheduled projections cannot be resumed");
    }

    @Override
    public void close() {
      // No-op: the runner owns the lifecycle; unregistration happens in stop().
    }
  }

  private void runLoop(ScheduledProjectionRegistration reg) {
    setState(reg.name(), ScheduledProjectionState.SLEEPING);
    try {
      // Before the first fire: otherwise everything appended up to it would lie before the head.
      boolean begun = settleStatedStart(reg);
      while (begun && !stopping.get()) {
        Instant nextFire = reg.cron().nextFire(time.instant());

        // Guard: Instant.MAX means the cron will never fire again.
        if (nextFire.equals(Instant.MAX)) {
          logger.warn(
              "Projection '{}' cron '{}' has no future fire — stopping loop.",
              reg.name().value(),
              reg.cron());
          break;
        }

        updateNextFire(reg.name(), nextFire);

        long sleepMs = Duration.between(time.instant(), nextFire).toMillis();
        if (sleepMs > 0) {
          try {
            Thread.sleep(sleepMs);
          } catch (InterruptedException _) {
            Thread.currentThread().interrupt();
            break;
          }
        }

        if (stopping.get()) {
          break;
        }

        // Sample the fleet-wide projection dead-letter backlog when it is due, BEFORE the
        // leadership gate so any replica reports it (the backlog is a shared-store depth, and a
        // non-leader replica is exactly where an operator may look). Mirrors the saga sweeper,
        // which samples its faulted backlog ahead of its own leadership gate.
        runnerMetrics.sampleDeadLetterBacklog();

        // Single-active-consumer gate: only the leader for this name drains this tick. A non-leader
        // skips entirely (no read/process/advance) and re-checks on the next fire — takes over on
        // the leader's death. NOOP is always leader, so single-instance behavior is unchanged.
        Optional<SubscriptionLeadership.Lease> tickLease =
            leadership.tryAcquire(consumerName(reg.name()));
        if (tickLease.isEmpty()) {
          logger.info(
              "Projection '{}' is STANDBY — another instance holds leadership; skipping this tick",
              reg.name().value());
          // A standby reads nothing: its run of failed reads ended with its lease.
          failedReads.remove(reg.name());
          checkpointRowWaits.remove(reg.name());
          setState(reg.name(), ScheduledProjectionState.SLEEPING);
          continue;
        }

        // Durably stamp the held epoch on the checkpoint row BEFORE this tick reads or
        // processes anything. The epoch fence compares against the epoch STORED on the row, which
        // a committed advance alone would stamp — for a cron-cadence runner the takeover window
        // (acquire -> first committed advance) could span a whole idle cron period, during which
        // the superseded leader's writes (including advanceCheckpointFenced's empty-batch
        // forward-jumps) would pass the fence. Stamping every leader tick is an idempotent 0-row
        // no-op once stamped (the store's WHERE only fires on a strictly newer epoch). FAIL-CLOSED
        // on a stamp failure: skip the tick rather than process with the fence inert — the next
        // fire retries; with the DB down, the drain could not have proceeded anyway.
        StampOutcome stamp = stampTakeoverEpoch(reg.name(), tickLease.get().epoch());
        if (stamp == StampOutcome.FATAL) {
          // The acquired epoch is below the stored one AND we still hold the lease
          // (the superseded case routes to RETRY/sleep), so the lease table and the
          // checkpoint have diverged and no tick can ever commit past the fence.
          // stampTakeoverEpoch already recorded the ERROR state and lastError; leave
          // the loop so the finally takes the markTerminalError branch, exactly as for an
          // unrecoverable drain error, instead of skipping ticks forever while /health reports the
          // projection healthy.
          break;
        }
        if (stamp == StampOutcome.RETRY) {
          setState(reg.name(), ScheduledProjectionState.SLEEPING);
          continue;
        }

        setState(reg.name(), ScheduledProjectionState.RUNNING);
        long batchesProcessed;
        try {
          batchesProcessed = drainWithRetry(reg);
          runnerMetrics.sampleUncountedDeadLetters();
        } catch (Throwable t) {
          // drainWithRetry retries RuntimeExceptions internally, so only an unrecoverable
          // Error (AssertionError under -ea, NoClassDefFoundError, StackOverflowError, OOME) from
          // the drain/process path escapes here. Terminate as ERROR — populate lastError and let
          // the finally take the markTerminalError branch (health DOWN) — instead of unwinding to
          // the finally's clean STOPPED branch, which would be indistinguishable from a deliberate
          // stop. Mirrors ContinuousProjectionRunner's catch-Throwable discipline.
          setError(reg.name(), t);
          logger.error(
              "Projection '{}' terminated on an unrecoverable error", reg.name().value(), t);
          break;
        }
        recordFire(reg.name(), time.instant(), batchesProcessed);

        if (statuses.get(reg.name()).state == ScheduledProjectionState.ERROR) {
          break;
        }

        setState(reg.name(), ScheduledProjectionState.SLEEPING);
      }
    } finally {
      // The loop terminated (stop, cron-exhausted, or HALT error) — resign leadership so a healthy
      // standby replica can take over immediately instead of waiting for process exit / context
      // shutdown to release the lease. NOOP.resign is a no-op, so single-instance
      // behavior is unchanged.
      //
      // The SubscriptionLeadership contract requires resign to be no-throw for transient
      // failures — but the bookkeeping below must survive even a contract-breaking implementation.
      // A resign throw must not truncate this finally: the STOPPED transition (or the terminal-DOWN
      // health marking for an ERROR exit) would be skipped, so the status view would keep showing a
      // dead projection as SLEEPING/RUNNING — and the throw would replace any in-flight failure,
      // mislabeling the death in logs. A RuntimeException from resign is logged and swallowed; the
      // state/health bookkeeping runs in a nested finally so even an Error unwinding out of resign
      // completes it before propagating.
      try {
        // Resign is a store write: on a thread interrupted by stop() it would fail at the socket
        // and leave the lease to expire at its TTL. Clear the flag around it and restore it.
        runHeldFromStop(
            reg.name(),
            () -> {
              leadership.resign(consumerName(reg.name()));
              return null;
            });
      } catch (RuntimeException resignFailure) {
        logger.warn(
            "Projection '{}' could not resign leadership on termination; the lease will expire"
                + " naturally at its TTL",
            reg.name().value(),
            resignFailure);
      } finally {
        // Only mark STOPPED if not already in ERROR
        var current = statuses.get(reg.name());
        if (current == null || current.state != ScheduledProjectionState.ERROR) {
          setState(reg.name(), ScheduledProjectionState.STOPPED);
        } else {
          // Permanent ERROR/halt exit (HALT strategy set state=ERROR and the loop broke): keep the
          // projection registered and force its health terminally DOWN so overallStatus() — and
          // the /health endpoint — stays DOWN, not merely DEGRADED via lag/error-count. A clean
          // stop() unregisters instead; a STANDBY tick stays SLEEPING and never reaches this ERROR
          // branch.
          healthContributor.markTerminalError(consumerName(reg.name()));
        }
      }
    }
  }

  /**
   * Decides the start the registration states and records it, without a lease, on a standby too;
   * asks a store that does not answer again after the backoff of a failed drain. Each failure
   * counts in the health entry as a failed read does.
   *
   * @return {@code false} when the runner is stopping or the start was refused (state ERROR)
   */
  private boolean settleStatedStart(ScheduledProjectionRegistration reg) {
    SubscriptionStart start = starts.get(reg.name());
    int failures = 0;
    while (start.pendingBeforeLease()) {
      if (stopping.get()) {
        return false;
      }
      try {
        runHeldFromStop(reg.name(), start::decideBeforeLease);
        failedReads.remove(reg.name());
        clearTransientError(reg.name());
      } catch (SubscriptionStartRefusedException refused) {
        endBy(reg.name(), refused);
        return false;
      } catch (RuntimeException failed) {
        if (stopping.get()) {
          return false;
        }
        failures++;
        failedReads.merge(reg.name(), 1, Integer::sum);
        recordTransientError(reg.name(), failed);
        Duration backoff =
            ResilientPollLoop.backoffDelay(
                drainRetryInitialBackoff, drainRetryMaxBackoff, failures);
        logger.error(
            "Projection '{}' could not decide where it starts ({} consecutive failure(s)). Nothing"
                + " is processed before that; trying again in {} ms",
            LogSanitizer.sanitizeForLog(reg.name().value()),
            failures,
            backoff.toMillis(),
            failed);
        try {
          Thread.sleep(backoff.toMillis());
        } catch (InterruptedException _) {
          Thread.currentThread().interrupt();
          return false;
        }
      }
    }
    return true;
  }

  /** Records a refused start: state ERROR, so that the loop's finally marks the health DOWN. */
  private void endBy(ProjectionName name, SubscriptionStartRefusedException refused) {
    logger.error("{} The projection has stopped", refused.getMessage(), refused);
    setError(name, refused);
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
    RegistrationCheckpoints pair = checkpoints.get(name);
    if (pair == null) {
      throw new IllegalArgumentException(
          "No projection registered as '" + LogSanitizer.sanitizeForLog(name.value()) + "'");
    }
    SubscriptionStart start = started.get() ? starts.get(name) : null;
    return start != null
        ? start.awaitBegun(
            timeout,
            () -> {
              var state = statuses.get(name).state;
              return stopping.get()
                  || state == ScheduledProjectionState.STOPPED
                  || state == ScheduledProjectionState.ERROR;
            })
        : AwaitedStart.recorded(pair.checkpoints().startOffset(name));
  }

  /**
   * Durably stamps the held leadership epoch on the projection's checkpoint row (via {@link
   * AtomicBatchProcessor#stampFencingEpoch}) so the epoch fence rejects the superseded leader's
   * writes from the moment of takeover instead of only after this leader's first committed advance.
   * Called on every leader tick before the drain — idempotent and monotonic in the store, so a
   * re-stamp of an already-stamped epoch is a 0-row no-op. Epoch {@code 0} ({@link
   * SubscriptionLeadership#NOOP} — unfenced single-node) skips the write entirely.
   *
   * <p>A transient DB blip is {@link StampOutcome#RETRY} — skip the tick, the next fire retries. A
   * {@link ProjectionEpochRegressionException} is {@link StampOutcome#FATAL}: leadership is handing
   * out an epoch BELOW the one stored on the checkpoint row, so every commit this runner could make
   * is guaranteed to be rejected by the fence. Skipping the tick forever would freeze the read
   * model silently at cron cadence, so the registration terminates as ERROR and its health goes
   * terminally DOWN.
   *
   * <p><b>An epoch regression has TWO shapes, and only one of them is a bug.</b> The stored epoch
   * is higher than ours either because the lease table diverged from the checkpoint ({@code
   * subscription_leases} cleared or restored on its own) or because a NEWER leader legitimately
   * took over and stamped its higher epoch while this tick stalled between {@code tryAcquire} and
   * this call: a GC pause, a VM freeze, or a {@code dataSource.getConnection()} wait longer than
   * the lease TTL. The second is an ordinary failover — the exact race the fence exists to handle
   * gracefully — and terminating on it removes a healthy replica from the failover pool for good,
   * with health DOWN, so nothing takes over when the new leader later dies. Leadership is the
   * discriminator, and it is the same question this loop already asks one instruction earlier:
   * superseded ⇒ SLEEP this tick, exactly as if {@code tryAcquire} had returned empty (a later fire
   * re-acquires at a fresh higher epoch once the current leader goes away, and the stamp then
   * succeeds); still holding the lease ⇒ the lease table can hand this name nothing higher, so it
   * is the divergence and no retry can help. A leadership probe that cannot answer keeps the loud
   * verdict — see {@link #stillLeader}.
   */
  private StampOutcome stampTakeoverEpoch(ProjectionName projectionName, long epoch) {
    if (epoch == 0L) {
      return StampOutcome.STAMPED;
    }
    try {
      return stampOnceTheRowIsFree(projectionName, epoch)
          ? StampOutcome.STAMPED
          : StampOutcome.RETRY;
    } catch (ProjectionEpochRegressionException regression) {
      if (!stillLeader(projectionName)) {
        logger.info(
            "Projection '{}' was superseded before its takeover stamp landed: it was handed epoch"
                + " {} but the checkpoint row already stores epoch {}, written by the newer leader"
                + " that took over while this tick was stalled. This is an ordinary failover —"
                + " sleeping this tick, exactly as if the acquire itself had lost. (A regression"
                + " observed while this replica STILL held its lease is the lease/checkpoint"
                + " divergence, and terminates the registration instead.)",
            projectionName.value(),
            regression.acquiredEpoch(),
            regression.storedEpoch());
        return StampOutcome.RETRY;
      }
      logger.error(
          "Projection '{}' cannot arm its epoch fence: leadership handed out epoch {} but the"
              + " checkpoint row already stores epoch {}. Every commit would be rejected by the"
              + " fence, so every tick would drain nothing and the read model would freeze"
              + " silently — terminating this projection as ERROR and reporting health DOWN"
              + " instead. {}",
          projectionName.value(),
          regression.acquiredEpoch(),
          regression.storedEpoch(),
          regression.getMessage());
      setError(projectionName, regression);
      return StampOutcome.FATAL;
    } catch (RuntimeException e) {
      logger.warn(
          "Projection '{}' could not stamp takeover epoch {} on the checkpoint row — skipping"
              + " this tick rather than draining with the epoch fence inert; the next fire"
              + " retries",
          projectionName.value(),
          epoch,
          e);
      return StampOutcome.RETRY;
    }
  }

  /**
   * Stamps the epoch, and tries again with the backoff of a failed drain while another transaction
   * holds the checkpoint row: waiting for the next fire would put a projection with a daily cron
   * off by a day for a transaction that ends in a minute.
   *
   * @return {@code false} when the runner is stopping or has lost the lease
   */
  private boolean stampOnceTheRowIsFree(ProjectionName projectionName, long epoch) {
    int waits = 0;
    while (true) {
      try {
        runHeldFromStop(
            projectionName,
            () -> {
              checkpointsOf(projectionName).processor().stampFencingEpoch(projectionName, epoch);
              return null;
            });
        checkpointRowWaits.remove(projectionName);
        if (waits > 0) {
          clearTransientError(projectionName);
        }
        return true;
      } catch (CheckpointRowHeldException held) {
        waits++;
        checkpointRowWaits.merge(projectionName, 1, Integer::sum);
        recordTransientError(projectionName, held);
        Duration backoff =
            ResilientPollLoop.backoffDelay(drainRetryInitialBackoff, drainRetryMaxBackoff, waits);
        logger.warn(
            "Projection '{}' waits for its checkpoint row before it processes anything; trying"
                + " again in {} ms: {}",
            LogSanitizer.sanitizeForLog(projectionName.value()),
            backoff.toMillis(),
            held.getMessage());
        if (!sleptWhileLeading(projectionName, backoff)) {
          return false;
        }
      }
    }
  }

  /**
   * Whether this runner still holds the lease for {@code projectionName}. Asked to diagnose an
   * epoch regression and during the wait before another try, never as a safety gate: nothing is
   * drained on either answer. A {@link SubscriptionLeadership#current} that throws therefore
   * answers "assume still leader", which keeps the loud, terminal verdict as the default so a
   * broken leadership probe cannot silence a genuine lease/checkpoint divergence into an INFO-level
   * skipped tick.
   */
  private boolean stillLeader(ProjectionName projectionName) {
    return stillLeader(projectionName, new AtomicBoolean());
  }

  /**
   * As above, for a wait that asks every second.
   *
   * @param probeFailureLogged set once a failed probe was logged, which logs the next ones no more
   */
  private boolean stillLeader(ProjectionName projectionName, AtomicBoolean probeFailureLogged) {
    try {
      return leadership.current(consumerName(projectionName)).isPresent();
    } catch (RuntimeException probeFailed) {
      if (probeFailureLogged.compareAndSet(false, true)) {
        logger.warn(
            "Projection '{}' could not re-check leadership; assuming this replica still leads. An"
                + " epoch regression then counts as the lease/checkpoint divergence, and a wait"
                + " before another try goes on",
            projectionName.value(),
            probeFailed);
      }
      return true;
    }
  }

  /** Outcome of {@link #stampTakeoverEpoch}. */
  private enum StampOutcome {
    /** The fence is durably armed at this leader's epoch; the tick may drain. */
    STAMPED,
    /**
     * Skip this tick; the next fire retries. Two causes, one response: a transient stamp failure
     * (DB blip), and an epoch regression observed after this replica was legitimately superseded —
     * for which sleeping IS the correct answer, since a later fire re-acquires at a fresh higher
     * epoch once the current leader goes away.
     */
    RETRY,
    /**
     * The acquired epoch is below the stored one AND this runner still holds its lease, so the
     * lease table and the checkpoint have diverged and no retry can help.
     */
    FATAL
  }

  /**
   * Runs {@link #drain(ScheduledProjectionRegistration)} and retries transient failures (event
   * store reads, offset store access, dead-letter writes) with capped exponential backoff instead
   * of letting the projection thread die. Processing failures inside the drain are handled by the
   * registration's error strategy and do not reach this method — only infrastructure errors do.
   * While retrying, the failure is recorded in the status as {@code lastError} and the state stays
   * RUNNING; on success the transient error is cleared (unless the strategy set ERROR). A failed
   * read of the event stream also counts in the projection's health entry until a read succeeds
   * ({@link ScheduledSubscriptionView}).
   */
  private long drainWithRetry(ScheduledProjectionRegistration reg) {
    // Tick-level counter — drives whole-drain (tick) backoff for genuine infrastructure failures
    // (event-store read, offset-store access, or a DLQ-write blip that rethrows out of drain). It
    // does not seed any chunk's transient-retry budget: the per-chunk
    // budget lives in chunkTransientStates and is position-local, so an infra outage that inflates
    // this counter cannot cause a chunk to be dead-lettered on its first transient failure.
    int consecutiveFailures = 0;
    while (!stopping.get()) {
      try {
        long batches = drain(reg);
        // A drain that ends because the lease is gone has recovered nothing.
        if (consecutiveFailures > 0 && stillLeader(reg.name())) {
          logger.info(
              "Projection '{}' drain recovered after {} failed attempt(s)",
              reg.name().value(),
              consecutiveFailures);
        }
        clearTransientError(reg.name());
        return batches;
      } catch (CheckpointRowHeldException held) {
        consecutiveFailures++;
        Duration backoff =
            ResilientPollLoop.backoffDelay(
                drainRetryInitialBackoff, drainRetryMaxBackoff, consecutiveFailures);
        logger.warn(
            "Projection '{}' waits for its checkpoint row; draining again from the checkpoint in"
                + " {} ms: {}",
            LogSanitizer.sanitizeForLog(reg.name().value()),
            backoff.toMillis(),
            held.getMessage());
        recordTransientError(reg.name(), held);
        if (!waitedToDrainAgain(reg.name(), backoff)) {
          return 0;
        }
      } catch (RuntimeException e) {
        if (stopping.get()) {
          return 0; // the stop's interrupt ended the drain; the next start reads the chunk again
        }
        consecutiveFailures++;
        Duration backoff =
            ResilientPollLoop.backoffDelay(
                drainRetryInitialBackoff, drainRetryMaxBackoff, consecutiveFailures);
        logger.error(
            "Projection '{}' drain failed ({} consecutive failure(s)); retrying in {} ms",
            reg.name().value(),
            consecutiveFailures,
            backoff.toMillis(),
            e);
        recordTransientError(reg.name(), e);
        if (!waitedToDrainAgain(reg.name(), backoff)) {
          return 0;
        }
      }
    }
    return 0;
  }

  /**
   * Waits before the next drain. A lost lease ends the wait and not the retries: the drain asks for
   * the lease itself, and its end clears the recorded error.
   *
   * @return {@code false} when the runner is stopping
   */
  private boolean waitedToDrainAgain(ProjectionName projectionName, Duration backoff) {
    return sleptWhileLeading(projectionName, backoff)
        || !(stopping.get() || Thread.currentThread().isInterrupted());
  }

  /**
   * Waits before the next try of a leader, and looks at the lease every second meanwhile: the waits
   * grow to a minute, and an instance that lost its lease must not report that it leads for as
   * long.
   *
   * @return {@code false} when the runner is stopping or has lost the lease
   */
  private boolean sleptWhileLeading(ProjectionName projectionName, Duration backoff) {
    long end = System.nanoTime() + backoff.toNanos();
    var probeFailureLogged = new AtomicBoolean();
    do {
      Duration left = Duration.ofNanos(Math.max(0, end - System.nanoTime()));
      if (!sleptThrough(left.compareTo(LEASE_CHECK) < 0 ? left : LEASE_CHECK) || stopping.get()) {
        return false;
      }
      if (!stillLeader(projectionName, probeFailureLogged)) {
        return false;
      }
    } while (end - System.nanoTime() > 0);
    return true;
  }

  /** Sleeps; {@code false}, with the interrupt flag set again, when it was interrupted. */
  private static boolean sleptThrough(Duration backoff) {
    try {
      Thread.sleep(backoff);
      return true;
    } catch (InterruptedException _) {
      Thread.currentThread().interrupt();
      return false;
    }
  }

  private long drain(ScheduledProjectionRegistration reg) {
    long batches = 0;
    ProjectionBatching sizes = reg.options().batching().orElseThrow();
    while (!stopping.get()) {
      // Re-check leadership before reading the next page: leadership can be lost mid-drain (leader
      // connection blip / failover). If we are not the leader, stop draining this tick so a
      // stale leader cannot advance offsets — the drain gates every offset-advancing write on live
      // leadership, matching ContinuousProjectionRunner's per-advance re-check. NOOP is always
      // leader, so this is a no-op for single-instance deployments.
      if (leadership.current(consumerName(reg.name())).isEmpty()) {
        logger.info(
            "Projection '{}' lost leadership before reading the next page; stopping this drain",
            reg.name().value());
        return batches;
      }
      GlobalOffset currentOffset =
          checkpointsOf(reg.name()).checkpoints().getLastOffset(reg.name());
      List<EventEnvelope> events;
      try {
        GlobalOffset lastOffset =
            runHeldFromStop(
                reg.name(), () -> starts.get(reg.name()).decideUnderLeaseAt(currentOffset));
        events = eventStore.readGlobalStream(lastOffset, sizes.fetchSize());
        // A successful read clears any accumulated read-poison streak and the run of failed reads.
        readPoisonFailures.remove(reg.name());
        failedReads.remove(reg.name());
      } catch (SubscriptionStartRefusedException refused) {
        endBy(reg.name(), refused);
        return batches; // runLoop observes ERROR and breaks the loop
      } catch (RuntimeException readError) {
        // Counted in the health entry (ScheduledSubscriptionView): a projection that cannot read
        // its next page has stopped advancing, as one whose chunks fail has. drainWithRetry
        // records it as the status's lastError too. A read that stop() cut short is no failure.
        if (!stopping.get()) {
          failedReads.merge(reg.name(), 1, Integer::sum);
        }
        // Distinguish a deterministic read/deserialization POISON (unregistered event type,
        // corrupt/schema-incompatible payload) from a genuine TRANSIENT infra blip. A
        // poison read fails identically every tick; left as "transient" it retries forever and the
        // read model never advances, never reaching the error strategy/DLQ (the failure is before
        // process() runs). Bound it: once exhausted, HALT terminally with a distinct signal.
        if (ReadPoisonClassifier.isDeterministicReadPoison(readError)) {
          int failures = readPoisonFailures.merge(reg.name(), 1, Integer::sum);
          if (failures >= maxReadPoisonRetries) {
            readPoisonFailures.remove(reg.name());
            var poison = new ProjectionReadPoisonException(reg.name().value(), failures, readError);
            logger.error(
                "Projection '{}' halting on a read/deserialization poison at checkpoint {} after {}"
                    + " attempt(s) — the offending event can never be read on retry; not retrying"
                    + " the tick forever",
                reg.name().value(),
                currentOffset.value(),
                failures,
                readError);
            setError(reg.name(), poison);
            return batches; // runLoop observes ERROR and breaks the loop
          }
        }
        // Transient, or poison still under the bound: rethrow so drainWithRetry backs off and
        // retries the tick. A transient read never touches readPoisonFailures, so a DB outage can
        // never push a chunk toward the poison bound.
        throw readError;
      }

      if (events.isEmpty()) {
        break;
      }

      // Chunk by batchSize
      int batchSize = sizes.batchSize();
      for (int i = 0; i < events.size(); i += batchSize) {
        var chunk = events.subList(i, Math.min(i + batchSize, events.size()));
        long start = time.nanoTime();
        try {
          // Re-check leadership BEFORE the offset-advancing commit: the
          // atomic commit below advances the offset in the SAME transaction as the read-model
          // write, a forward checkpoint move the monotonic guard cannot reject, so a stale leader
          // must NOT commit. Abandon and stop draining without recording success; the next leader
          // re-reads from the last committed offset. NOOP is always leader (epoch 0, unfenced), so
          // this is a no-op for single-instance deployments.
          Optional<SubscriptionLeadership.Lease> lease =
              leadership.current(consumerName(reg.name()));
          if (lease.isEmpty()) {
            logger.info(
                "Projection '{}' lost leadership before a checkpoint advance; abandoning batch and"
                    + " stopping this drain",
                reg.name().value());
            return batches;
          }
          // Route chunk processing through the AtomicBatchProcessor so
          // the read-model write and the offset checkpoint commit — or roll back — together,
          // exactly like ContinuousProjectionRunner/PollingProjectionRunner. A
          // crash between processing and the checkpoint cannot redeliver-and-double-apply
          // the chunk, and the in-transaction monotonic/overlap guard rejects a superseded
          // split-brain leader. What the updater receives is decided per registration by its
          // delivery mode: a TRANSACTIONAL_LOCAL / EXTERNAL_EFFECT registration gets the
          // transaction-scoped repository, an AT_LEAST_ONCE_IDEMPOTENT one gets null and writes
          // outside this transaction.
          GlobalOffset newOffset = chunk.getLast().globalOffset();
          // Thread the held lease's fencing epoch into the atomic commit so a transactional
          // processor rejects a superseded leader's write (epoch below the stored one). NOOP's
          // epoch 0 is unfenced.
          // Held from stop()'s interrupt: one landing in the commit would fail it at the socket and
          // hand an intact chunk to the error strategy. stop() waits for it.
          // The registration's own pair: the processor commits the checkpoint it read.
          RegistrationCheckpoints pair = checkpointsOf(reg.name());
          runHeldFromStop(
              reg.name(),
              () -> {
                // Only a registration that writes through the handed repository has a read model
                // in the processor's store to prepare.
                if (reg.deliveryMode().writesInCheckpointTransaction()) {
                  pair.processor().prepareReadModel(reg.name());
                }
                pair.processor()
                    .executeAtomically(
                        reg.name(),
                        chunk,
                        newOffset,
                        lease.get().epoch(),
                        txRepository ->
                            reg.projection()
                                .process(
                                    chunk,
                                    reg.deliveryMode().writesInCheckpointTransaction()
                                        ? txRepository
                                        : null),
                        pair.checkpoints());
                return null;
              });
          commitRejectionsFor(reg.name()).reset();
          runnerMetrics.recordProcessed(reg.name(), chunk.size());
          recordHealthSuccess(reg.name());
          batches++;
          // A chunk advanced cleanly — clear the per-chunk transient budget so the next chunk
          // starts fresh. Keyed by start offset, so this is a no-op if no failure
          // was recorded for it.
          chunkTransientStates.remove(reg.name());
        } catch (ProjectionCommitFencedException fenced) {
          // The atomic commit was rejected by executeAtomically — the epoch fence (a newer
          // leader took over the lease), the first-offset overlap guard, or the monotonic guard.
          // This is a LEADERSHIP/CAS signal, NOT a projection error: it must NEVER reach
          // handleError, because SKIP (and DLQ) would convert the REJECTION into a forward
          // checkpoint advance by the very stale leader the fence just rejected — silently,
          // permanently skipping the un-applied events. Mirror the leadership-lost handling above:
          // abandon this drain WITHOUT advancing and WITHOUT recording a processing failure; the
          // next tick re-reads from the fresh committed checkpoint (and a genuine monotonic/overlap
          // rejection resolves the same way — reload the checkpoint, retry from fresh state). A
          // rejection that repeats at an unchanged checkpoint halts the projection instead:
          // haltIfRejectionRepeats records the ERROR and runLoop breaks on it.
          if (!haltIfRejectionRepeats(reg.name(), fenced)) {
            logger.info(
                "Projection '{}' atomic commit rejected ({} guard) — abandoning drain without"
                    + " advancing, will re-read from the checkpoint next tick: {}",
                LogSanitizer.sanitizeForLog(reg.name().value()),
                fenced.guard(),
                fenced.getMessage());
          }
          return batches;
        } catch (CheckpointRowHeldException held) {
          // Another transaction holds the checkpoint row (see ContinuousProjectionRunner.catchUp):
          // the chunk never started and its events are not at fault. It never reaches the error
          // strategy; drainWithRetry logs it, backs off and drains again from the checkpoint.
          runnerMetrics.recordFailed(reg.name());
          checkpointRowWaits.merge(reg.name(), 1, Integer::sum);
          throw held;
        } catch (ProjectionCheckpointSaveException saveFailed) {
          // Applied, not checkpointed, store unavailable. End this drain without advancing and
          // without the error strategy; the next tick re-reads from the checkpoint.
          runnerMetrics.recordFailed(reg.name());
          recordHealthError(reg.name());
          logger.warn(
              "Projection '{}' applied the batch up to {} but the checkpoint save failed; the next"
                  + " tick re-reads from the checkpoint: {}",
              LogSanitizer.sanitizeForLog(reg.name().value()),
              saveFailed.offset().value(),
              String.valueOf(saveFailed.getCause()));
          return batches;
        } catch (RuntimeException e) {
          runnerMetrics.recordFailed(reg.name());
          recordHealthError(reg.name());
          // Per-CHUNK transient budget: the count is scoped to THIS chunk's start
          // offset, NOT to the tick-level counter. Read the accumulated count for this chunk (0 for
          // a fresh chunk), and persist the incremented count BEFORE calling handleError so it
          // survives handleError's rethrow of a TRANSIENT-under-bound failure (which unwinds this
          // whole stack frame; drainWithRetry then re-drains and re-reads this same chunk).
          GlobalOffset chunkStart = chunk.getFirst().globalOffset();
          // This failure's 1-based attempt count. ContinuousProjectionRunner increments
          // BEFORE its bound check (first failure = 1), so pass the POST-increment count here too —
          // handleError's `< maxTransientRetries` bounds and the dead-letter attempts field are
          // then off-by-one-free (halt on the Nth failure where N == the bound, not N+1).
          BatchFailures chunkFailures = failuresOf(reg.name(), chunkStart).and(e);
          chunkTransientStates.put(reg.name(), new ChunkTransientState(chunkStart, chunkFailures));
          // handleError rethrows a TRANSIENT SKIP or DLQ error (while chunkFailures < the bound) so
          // drainWithRetry retries the whole tick with backoff — the offset is NOT advanced and no
          // dead-letter is written; on the next drain this same chunk is re-read with its carried
          // count. It also gates every SKIP/DLQ offset advance on live leadership; a
          // lost lease returns false so we stop this drain without advancing.
          if (!handleError(reg, chunk, e, chunkFailures)) {
            // Non-throwing false: HALT (terminal) or leadership lost (chunk abandoned, offset not
            // advanced). Clear the budget — neither is a transient processing failure that should
            // consume this chunk's budget; a leadership churn must not burn it, and a HALT is dead.
            chunkTransientStates.remove(reg.name());
            return batches;
          }
          batches++;
          // A SKIP/dead-letter advanced past this chunk — clear the per-chunk budget so the next
          // chunk gets its OWN full budget instead of inheriting this chunk's.
          chunkTransientStates.remove(reg.name());
        } finally {
          runnerMetrics.recordDuration(reg.name(), time.nanoTime() - start);
        }
      }

      // A short page is not the end of the stream: a store may return fewer events than asked
      // for while more are committed, and readGlobalStream withholds everything from the append
      // still in flight at the tail onwards. The offset advanced past this page, so the loop reads
      // again from there within THIS drain and ends only when a read returns nothing (the
      // isEmpty() break above).
    }
    return batches;
  }

  /**
   * Returns the failures already accumulated for the chunk starting at {@code chunkStart}, or none
   * if this is a fresh chunk (no recorded state, or the recorded state belongs to a different —
   * already-advanced — chunk). Position-local by design: a stale entry for a different start offset
   * does not leak into a new chunk's budget.
   */
  private BatchFailures failuresOf(ProjectionName name, GlobalOffset chunkStart) {
    ChunkTransientState state = chunkTransientStates.get(name);
    return state != null && state.chunkStart().equals(chunkStart)
        ? state.failures()
        : BatchFailures.NONE;
  }

  /**
   * Per-chunk transient-retry budget: the START offset of the chunk it counts for and the failures
   * that chunk has accumulated. Keyed by projection in {@link #chunkTransientStates}; carried
   * across re-drains for the SAME chunk (its offset does not advance) and cleared when the offset
   * advances.
   */
  private record ChunkTransientState(GlobalOffset chunkStart, BatchFailures failures) {}

  /**
   * Returns {@code true} if drain should continue; {@code false} if it should halt (HALT strategy).
   *
   * <p><b>Note:</b> Unlike {@code ContinuousProjectionRunner} where DLQ halts after writing, this
   * runner's DLQ strategy advances past the bad batch and continues draining. Scheduled projections
   * fire periodically so resilience (skip bad batch, keep processing) is preferred over halting.
   * Advancing leaves a hole in the read model — once the cause is fixed, replay the dead-lettered
   * range with {@link ProjectionDeadLetterReplayer} to restore completeness.
   *
   * <p><b>Poison-vs-transient.</b> Under SKIP and DLQ the error is classified: a POISON batch is
   * skipped or dead-lettered and advanced past; a TRANSIENT infra blip is <em>rethrown</em> (batch
   * not given up, offset not advanced) so {@link #drainWithRetry} backs off and retries the whole
   * tick — a blip does not punch a permanent hole. Only after {@link
   * #DEFAULT_MAX_TRANSIENT_RETRIES} transient failures OF THE SAME CHUNK is the batch given up and
   * advanced past, so a genuinely stuck read-model does not spin forever. The transient budget is
   * per-CHUNK and fully DECOUPLED from the tick-level {@code consecutiveFailures} counter : it is
   * tracked in {@link #chunkTransientStates} keyed by the chunk's start offset, carries across the
   * re-drains a rethrow triggers (the offset does not advance, so the same chunk is re-read), and
   * resets once the offset advances (cleanly, on SKIP, or after a dead-letter). So a chunk that
   * exhausts the bound never robs the next chunk of its own full budget, and a whole-tick
   * read/offset outage — which drives only the tick counter — never consumes any chunk's transient
   * budget.
   *
   * <p><b>Failed dead-letter write.</b> If the dead-letter STORE WRITE itself throws (the DLQ store
   * is down), that is a TRANSIENT infra failure: the offset is <em>not</em> advanced and the
   * exception is rethrown so {@link #drainWithRetry} backs off and retries the whole tick — the
   * poison range is re-read and re-attempted once the store recovers rather than being silently
   * lost from the read model.
   */
  private boolean handleError(
      ScheduledProjectionRegistration reg,
      List<EventEnvelope> chunk,
      RuntimeException error,
      BatchFailures failures) {
    int consecutiveTransientFailures = failures.inARow();
    switch (reg.errorStrategy()) {
      case HALT -> {
        // Bounded backoff-retry parity with ContinuousProjectionRunner, which retries a
        // HALT-strategy failure from the checkpoint up to MAX_CONSECUTIVE_ERRORS before halting. A
        // single transient read-model blip must self-heal, not permanently halt the projection
        // (halting on the FIRST failure would make every blip terminal). Retry the tick from the
        // checkpoint — rethrow so drainWithRetry backs off and re-drains; the offset did not
        // advance, so the SAME chunk is re-read with its carried per-chunk count — until
        // maxTransientRetries consecutive failures OF THE SAME CHUNK, then HALT terminally. Unlike
        // DLQ, HALT does not classify: every failure counts toward the bound, matching the
        // CONTINUOUS HALT path.
        if (consecutiveTransientFailures < maxTransientRetries) {
          logger.warn(
              "Projection '{}' HALT error (attempt {}/{}) — retrying the tick from the checkpoint,"
                  + " not halting yet: {}",
              reg.name().value(),
              consecutiveTransientFailures,
              maxTransientRetries,
              error.getMessage(),
              error);
          throw error;
        }
        logger.error(
            "Projection '{}' halted after {} consecutive failure(s) of the same chunk",
            reg.name().value(),
            consecutiveTransientFailures);
        setError(reg.name(), error);
        return false;
      }
      case SKIP -> {
        classifyOrRethrowForRetry(reg, error, failures);
        // Not transient, or the retry bound is exhausted. Re-check leadership before the SKIP
        // checkpoint advance: a forward move the
        // monotonic guard cannot reject, so a stale leader must NOT advance. Return false to stop
        // draining without advancing; the next leader re-reads (and re-skips) from the checkpoint.
        Optional<SubscriptionLeadership.Lease> lease = leadership.current(consumerName(reg.name()));
        if (lease.isEmpty()) {
          logger.info(
              "Projection '{}' lost leadership before a SKIP checkpoint advance; abandoning batch",
              reg.name().value());
          return false;
        }
        if (stopping.get()) {
          return abandonWhileStopping(reg.name()); // the failure may be the stop itself
        }
        logger.warn(
            "Projection '{}' SKIP of the batch [{}-{}] of {} event(s) after {} failure(s) in a row: {}",
            reg.name().value(),
            chunk.getFirst().globalOffset().value(),
            chunk.getLast().globalOffset().value(),
            chunk.size(),
            consecutiveTransientFailures,
            error.getMessage(),
            error);
        // Route the checkpoint-only advance through the EPOCH-FENCED empty-batch commit
        // rather than a raw saveOffset — see advanceCheckpointFenced. A fence rejection means a
        // newer leader has taken over: abandon this drain WITHOUT advancing (return false).
        boolean skipped = advanceCheckpointFenced(reg.name(), chunk, lease.get().epoch());
        if (skipped) {
          runnerMetrics.recordSkipped(reg.name());
        }
        return skipped;
      }
      case DLQ -> {
        ProjectionErrorClass errorClass = classifyOrRethrowForRetry(reg, error, failures);
        // POISON, or TRANSIENT bound exhausted: dead-letter the range and advance past it.
        if (errorClass == ProjectionErrorClass.TRANSIENT) {
          logger.warn(
              "Projection '{}' DLQ TRANSIENT error exhausted the retry bound ({}); dead-lettering"
                  + " and continuing",
              reg.name().value(),
              maxTransientRetries);
        } else {
          logger.warn(
              "Projection '{}' DLQ POISON error — dead-lettering after first failure and"
                  + " continuing: {}",
              reg.name().value(),
              error.getMessage(),
              error);
        }
        // Re-check leadership before dead-lettering + advancing past the range:
        // advancing is a forward checkpoint move the monotonic guard cannot reject, so a stale
        // leader must NOT advance (and must not write a spurious dead-letter). Return false to stop
        // draining; the next leader re-reads from the last committed checkpoint.
        Optional<SubscriptionLeadership.Lease> lease = leadership.current(consumerName(reg.name()));
        if (lease.isEmpty()) {
          logger.info(
              "Projection '{}' lost leadership before a DLQ checkpoint advance; abandoning batch",
              reg.name().value());
          return false;
        }
        if (stopping.get()) {
          return abandonWhileStopping(reg.name()); // the failure may be the stop itself
        }
        GlobalOffset fromOffset = chunk.getFirst().globalOffset();
        GlobalOffset toOffset = chunk.getLast().globalOffset();
        var entry =
            new ProjectionDeadLetterEntry(
                reg.name(),
                fromOffset,
                toOffset,
                chunk.size(),
                error.getClass().getName(),
                // Persisted free text, sanitized at the projection_dead_letters sink.
                LogSanitizer.sanitizeFreeText(error.getMessage()),
                consecutiveTransientFailures > 0 ? consecutiveTransientFailures : 1,
                time.instant());
        try {
          runHeldFromStop(
              reg.name(),
              () -> {
                deadLetterStore.save(entry);
                return null;
              });
        } catch (RuntimeException dlqError) {
          // The dead-letter STORE WRITE itself failed (DLQ store down) — a TRANSIENT infra failure,
          // NOT a reason to advance. Do NOT saveOffset; rethrow so drainWithRetry backs off and
          // retries the whole tick (identical to a transient read/offset-store failure). The offset
          // stays put, so the poison range is re-read and re-attempted once the store recovers and
          // is NEVER silently lost from the read model. The WARN carries the context only, not the
          // throwable: drainWithRetry ERROR-logs this same exception with its stack trace on every
          // retry, so attaching it here printed two stack traces per attempt.
          logger.warn(
              "Projection '{}' DLQ dead-letter WRITE failed — transient infra failure; not"
                  + " advancing, retrying the tick",
              reg.name().value());
          throw dlqError;
        }
        // Fence the checkpoint-only advance (empty-batch executeAtomically) so a stale
        // leader cannot forward-jump the checkpoint past events a newer leader has not applied. If
        // fenced out, the dead-letter stays (idempotent upsert on (projection_name, from_offset),
        // so the next leader re-dead-letters as a no-op) but the checkpoint is NOT advanced by the
        // stale leader — abandon this drain (return false).
        boolean advanced = advanceCheckpointFenced(reg.name(), chunk, lease.get().epoch());
        if (advanced) {
          runnerMetrics.recordDeadLettered(reg.name());
        }
        runnerMetrics.sampleDeadLetterBacklogAfterWrite();
        return advanced;
      }
      default -> {
        return false;
      }
    }
  }

  /**
   * Classifies a failed chunk for {@link ProjectionErrorStrategy#SKIP} and {@link
   * ProjectionErrorStrategy#DLQ}. A TRANSIENT failure under the bound is rethrown: the offset has
   * not advanced, so {@link #drainWithRetry} backs off and reads the same chunk again. Otherwise
   * the class is returned and the strategy gives the chunk up.
   */
  private ProjectionErrorClass classifyOrRethrowForRetry(
      ScheduledProjectionRegistration reg, RuntimeException error, BatchFailures failures) {
    ProjectionErrorClass errorClass =
        ProjectionErrorClassification.classify(classifier, reg.name(), error, logger);
    if (failures.isRetried(errorClass, maxTransientRetries)) {
      logger.warn(
          "Projection '{}' {} TRANSIENT error ({}) — not advancing, retrying the tick: {}",
          reg.name().value(),
          reg.errorStrategy(),
          failures.describe(maxTransientRetries),
          error.getMessage(),
          error);
      throw error;
    }
    return errorClass;
  }

  /**
   * Advances the checkpoint past a SKIP'd or dead-lettered chunk through the EPOCH-FENCED
   * empty-batch commit of the registration's processor ({@code executeAtomically(name, List.of(),
   * toOffset, fencingEpoch, ...)} with the registration's own checkpoints) rather than a raw {@link
   * OffsetStore#saveOffset}.
   *
   * <p>A raw forward {@code saveOffset} of the skip/DLQ endpoint cannot be rejected by the
   * monotonic guard, so a stale leader still inside its local {@code
   * leadership.current()}-staleness window could advance the checkpoint past events a newer leader
   * has not yet applied — silently skipping them from the read model (no dead-letter under SKIP).
   * The empty-batch commit takes the checkpoint row lock, runs the epoch fence ({@code
   * rejectStaleEpoch}) and monotonic guard, and stamps the epoch WITHOUT any read-model write.
   * Under {@code nonAtomicAtLeastOnce()} (single-node, {@code fencingEpoch == 0}) this is the plain
   * {@code saveOffset}.
   *
   * <p>Returns {@code true} if the advance committed (drain continues past the chunk); {@code
   * false} if the commit was fenced out ({@link OptimisticLockException} — a newer leader took over
   * the lease, or the monotonic guard rejected a non-advancing save), in which case the caller
   * abandons this drain WITHOUT advancing and the next leader re-reads from the fresh committed
   * checkpoint. A fence rejection is a LEADERSHIP/CAS signal, never a transient blip, so it is not
   * retried. Any OTHER commit failure (a transient store blip) propagates so {@link
   * #drainWithRetry} backs off and retries the whole tick from the un-advanced checkpoint — the
   * pre-existing at-least-once behavior.
   */
  private boolean advanceCheckpointFenced(
      ProjectionName name, List<EventEnvelope> chunk, long fencingEpoch) {
    GlobalOffset toOffset = chunk.getLast().globalOffset();
    try {
      runHeldFromStop(
          name,
          () -> {
            RegistrationCheckpoints pair = checkpointsOf(name);
            pair.processor()
                .executeAtomically(
                    name, List.of(), toOffset, fencingEpoch, NO_OP_UPDATER, pair.checkpoints());
            return null;
          });
      commitRejectionsFor(name).reset();
      return true;
    } catch (ProjectionCommitFencedException fenced) {
      if (!haltIfRejectionRepeats(name, fenced)) {
        logger.info(
            "Projection '{}' SKIP/DLQ checkpoint advance to {} rejected ({} guard) — abandoning"
                + " without advancing; the next tick re-reads from the fresh checkpoint: {}",
            LogSanitizer.sanitizeForLog(name.value()),
            toOffset.value(),
            fenced.guard(),
            fenced.getMessage());
      }
      return false;
    } catch (RuntimeException saveError) {
      // Without the throwable: drainWithRetry logs it with its stack trace.
      logger.warn(
          "Projection '{}' failed to advance the checkpoint past the SKIP/DLQ'd batch [{}-{}] —"
              + " transient infra failure; the batch was not skipped, retrying the tick",
          name.value(),
          chunk.getFirst().globalOffset().value(),
          toOffset.value());
      throw saveError;
    }
  }

  private CommitRejectionTracker commitRejectionsFor(ProjectionName name) {
    return commitRejections.computeIfAbsent(name, n -> new CommitRejectionTracker());
  }

  /**
   * Decides whether a commit rejection is one the next tick's re-read resolves, or one that repeats
   * on every tick. A rejection by the epoch fence names a newer leader and is never counted. An
   * overlap or monotonic rejection means the processor's checkpoint is ahead of the one this runner
   * read: tolerated once (a commit whose acknowledgement was lost is rejected on its retry, and the
   * re-read starts after the moved checkpoint), and on a second consecutive one with the runner's
   * checkpoint unchanged the projection is put in {@code ERROR} with a {@link
   * ProjectionCheckpointDivergedException} as its last error, so {@code runLoop} leaves the loop
   * and marks it terminally DOWN.
   *
   * @return {@code true} when the projection was halted
   */
  private boolean haltIfRejectionRepeats(
      ProjectionName name, ProjectionCommitFencedException fenced) {
    if (fenced.guard() == ProjectionCommitFencedException.Guard.EPOCH_FENCE) {
      commitRejectionsFor(name).reset();
      return false;
    }
    long checkpoint;
    try {
      checkpoint = checkpointsOf(name).checkpoints().getLastOffset(name).value();
    } catch (RuntimeException _) {
      // Whether the checkpoint moved is unknown; the next rejection decides.
      return false;
    }
    if (!commitRejectionsFor(name).repeatsAt(checkpoint)) {
      return false;
    }
    var diverged = new ProjectionCheckpointDivergedException(name.value(), checkpoint, fenced);
    logger.error(
        "Projection '{}' halting on a configuration error: {}",
        LogSanitizer.sanitizeForLog(name.value()),
        diverged.getMessage());
    setError(name, diverged);
    return true;
  }

  /**
   * Runs {@code write} with {@link #stop()}'s interrupt held back when called on the projection's
   * own thread: the flag is cleared for the call and a stop requested meanwhile (or already
   * flagged) is delivered afterwards. On a virtual thread an interrupt fails every blocking socket
   * call made while the flag is set, so a chunk commit, a dead-letter write, a checkpoint advance,
   * the epoch stamp or the resign would otherwise fail and leave its work unrecorded. Sleeps stay
   * outside, so stop() still cuts them short.
   */
  private <T> T runHeldFromStop(ProjectionName name, Supplier<T> write) {
    InterruptDeferral deferral = interrupts.get(name);
    if (deferral == null || threads.get(name) != Thread.currentThread()) {
      return write.get();
    }
    deferral.defer();
    try {
      return write.get();
    } finally {
      deferral.resume();
    }
  }

  /**
   * A chunk failed after stop() was called: the failure may be the stop's interrupt cutting the
   * chunk short, so the error strategy writes nothing and the drain ends. The chunk is read again
   * on the next start.
   */
  private boolean abandonWhileStopping(ProjectionName name) {
    logger.info(
        "Projection '{}' is stopping; the failed chunk is neither skipped nor dead-lettered and is"
            + " read again on the next start",
        LogSanitizer.sanitizeForLog(name.value()));
    return false;
  }

  /** Feeds a clean chunk advance to the health contributor (resets the error count). */
  private void recordHealthSuccess(ProjectionName projectionName) {
    checkpointRowWaits.remove(projectionName);
    healthContributor.recordSuccess(consumerName(projectionName));
  }

  /** Feeds a chunk processing failure to the health contributor. */
  private void recordHealthError(ProjectionName projectionName) {
    checkpointRowWaits.remove(projectionName); // the chunk had its row and failed on something else
    healthContributor.recordError(consumerName(projectionName));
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
    stopping.set(true);
    for (var entry : threads.entrySet()) {
      InterruptDeferral deferral = interrupts.get(entry.getKey());
      if (deferral != null) {
        deferral.interrupt(entry.getValue());
      } else {
        entry.getValue().interrupt();
      }
    }
    boolean anyStuck = false;
    for (var entry : threads.entrySet()) {
      Thread t = entry.getValue();
      try {
        t.join(stopTimeoutMs);
      } catch (InterruptedException _) {
        Thread.currentThread().interrupt();
        logger.warn(
            "Interrupted while waiting for projection '{}' to stop", entry.getKey().value());
      }
      if (t.isAlive()) {
        anyStuck = true;
        logger.warn(
            "Projection '{}' thread did not stop within {}ms; leaving the runner not-restartable"
                + " so a restart cannot spawn a duplicate drain against the same projection."
                + " Investigate the stuck thread.",
            entry.getKey().value(),
            stopTimeoutMs);
      }
    }
    if (anyStuck) {
      // Do NOT reset `stopping` or `started` while any joined thread is still alive —
      // see the class-level contract in the javadoc above.
      return;
    }
    // Drop each projection from the health view — a stopped runner should not linger as a
    // registered subscription.
    for (var reg : registrations) {
      healthContributor.unregister(consumerName(reg.name()));
    }
    // Clear thread references and reset both guards so start() can be called again on the same
    // instance — matches the restartable lifecycle contract (actuator restart, context refresh).
    threads.clear();
    interrupts.clear();
    // Drop any in-flight per-chunk transient budgets so a restart begins each chunk fresh — a
    // restart re-reads from the committed offset, so a stale in-memory retry count must not carry
    // over.
    chunkTransientStates.clear();
    // Same rationale for the read-poison streak: a restart re-reads from the committed
    // offset, so a stale in-memory poison count must not carry into the fresh run.
    readPoisonFailures.clear();
    failedReads.clear();
    checkpointRowWaits.clear();
    // A restart re-reads from the committed offset, so a rejection seen by the previous run says
    // nothing about this one.
    commitRejections.clear();
    stopping.set(false);
    started.set(false);
  }

  /**
   * Returns an immutable snapshot of the current status for each registered projection, keyed by
   * projection name.
   */
  public Map<ProjectionName, ScheduledProjectionStatus> status() {
    var result = new LinkedHashMap<ProjectionName, ScheduledProjectionStatus>();
    for (var reg : registrations) {
      var rs = statuses.get(reg.name());
      result.put(
          reg.name(),
          new ScheduledProjectionStatus(
              reg.name(),
              rs.state,
              checkpointsOf(reg.name()).checkpoints().getLastOffset(reg.name()),
              rs.lastFireAt,
              rs.nextFireAt,
              rs.batchesProcessedLastFire,
              rs.lastError));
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
    RegistrationCheckpoints pair = checkpoints.get(name);
    if (pair == null) {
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
      pair.reset(name);
    }
  }

  /** The pair {@code name} reads its checkpoint from and commits through. */
  private RegistrationCheckpoints checkpointsOf(ProjectionName name) {
    return checkpoints.get(name);
  }

  @Override
  public void close() {
    stop();
  }

  // --- internal status mutators ---

  private void setState(ProjectionName name, ScheduledProjectionState newState) {
    statuses.compute(
        name,
        (k, v) ->
            v == null
                ? new RuntimeStatus(newState, null, null, 0L, null)
                : new RuntimeStatus(
                    newState, v.lastFireAt, v.nextFireAt, v.batchesProcessedLastFire, v.lastError));
  }

  private void updateNextFire(ProjectionName name, Instant nextFire) {
    statuses.compute(
        name,
        (k, v) ->
            new RuntimeStatus(
                v.state, v.lastFireAt, nextFire, v.batchesProcessedLastFire, v.lastError));
  }

  private void recordFire(ProjectionName name, Instant when, long batches) {
    statuses.compute(
        name, (k, v) -> new RuntimeStatus(v.state, when, v.nextFireAt, batches, v.lastError));
  }

  private void setError(ProjectionName name, Throwable e) {
    statuses.compute(
        name,
        (k, v) ->
            new RuntimeStatus(
                ScheduledProjectionState.ERROR,
                v.lastFireAt,
                v.nextFireAt,
                v.batchesProcessedLastFire,
                e.getMessage()));
  }

  /** Records a transient drain failure in {@code lastError} without changing the state. */
  private void recordTransientError(ProjectionName name, Throwable e) {
    statuses.compute(
        name,
        (k, v) ->
            new RuntimeStatus(
                v.state, v.lastFireAt, v.nextFireAt, v.batchesProcessedLastFire, e.getMessage()));
  }

  /** Clears a recorded transient error unless the projection is in ERROR state. */
  private void clearTransientError(ProjectionName name) {
    statuses.compute(
        name,
        (k, v) ->
            v.state == ScheduledProjectionState.ERROR
                ? v
                : new RuntimeStatus(
                    v.state, v.lastFireAt, v.nextFireAt, v.batchesProcessedLastFire, null));
  }

  private record RuntimeStatus(
      ScheduledProjectionState state,
      Instant lastFireAt,
      Instant nextFireAt,
      long batchesProcessedLastFire,
      String lastError) {}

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
    // Filled by build(): each registration's resolved pair, handed to the runner.
    private final Map<ProjectionName, RegistrationCheckpoints> resolvedCheckpoints =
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

    /** Sets the event store from which events are read. */
    public Builder eventStore(EventStore es) {
      this.eventStore = es;
      return this;
    }

    /**
     * Sets the offset store of the runner's default pair: the checkpoints of every registration
     * registered without a {@link CheckpointTarget} are read from it, and committed by {@link
     * #atomicProcessor}. Set both or neither; neither requires a target on every registration.
     */
    public Builder offsetStore(OffsetStore os) {
      this.offsetStore = os;
      return this;
    }

    /**
     * Maximum number of events fetched per read call (default: 100), for every registration without
     * {@linkplain ProjectionOptions#batching(ProjectionBatching) sizes} of its own. It limits the
     * batch: see {@link #batchSize(int)}.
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

    /** Dead-letter store required when any projection uses {@link ProjectionErrorStrategy#DLQ}. */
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
     * entry's {@code failedAt} and times each drain for {@code streamrune.projections.duration}.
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
     */
    public ScheduledProjectionRunner build() {
      if (eventStore == null) {
        throw new IllegalArgumentException("eventStore is required");
      }
      RegistrationCheckpoints.requireWholeDefaultPair(offsetStore, atomicProcessor);
      if (registrations.isEmpty()) {
        throw new IllegalArgumentException("at least one projection must be registered");
      }
      var names = new HashSet<ProjectionName>();
      var pairs = new LinkedHashMap<ProjectionName, RegistrationCheckpoints>();
      for (var reg : registrations) {
        // Each registration's pair — its target's, or the runner's default — resolved once; a
        // registration with neither fails here, by name.
        RegistrationCheckpoints pair =
            RegistrationCheckpoints.resolve(
                reg.target(), offsetStore, atomicProcessor, RUNNER_NAME, reg.name());
        // A name the processor cannot store read models under fails here, at startup. With
        // the JDBC repository every valid name has a table of its own, so the exact-name duplicate
        // check below is also the check that no two registrations share a read-model table.
        pair.processor().checkProjectionName(reg.name());
        if (!names.add(reg.name())) {
          throw new IllegalArgumentException("Duplicate projection name: " + reg.name().value());
        }
        pairs.put(reg.name(), pair);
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
        RegistrationCheckpoints pair = pairs.get(reg.name());
        ProjectionFencingPolicy.requireFencingCapable(
            leadership, pair.processor(), RUNNER_NAME, reg.name().value(), pair.targetName());
        ProjectionDeliveryPolicy.require(
            reg.projection(),
            reg.deliveryMode(),
            pair.processor(),
            RUNNER_NAME,
            reg.name().value(),
            pair.targetName());
      }
      var sizesByName = new LinkedHashMap<String, ProjectionBatching>();
      for (var reg : registrations) {
        sizesByName.put(reg.name().value(), sizesOf(reg));
      }
      ProjectionBatchingWarning.logEach(logger, RUNNER_NAME, sizesByName);
      resolvedCheckpoints.clear();
      resolvedCheckpoints.putAll(pairs);
      return new ScheduledProjectionRunner(this);
    }
  }
}
