package org.streamrune.runtime;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.LongSupplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.streamrune.core.StreamRuneMetrics;
import org.streamrune.core.saga.SagaId;
import org.streamrune.core.saga.SagaState;
import org.streamrune.core.saga.SagaStateSerializationException;
import org.streamrune.core.saga.SagaStore;
import org.streamrune.core.saga.SagaUnstampedCompensationEpisodeException;
import org.streamrune.core.subscription.SubscriptionLeadership;
import org.streamrune.core.types.LogSanitizer;
import org.streamrune.core.types.SagaType;
import org.streamrune.core.types.SubscriptionName;

/**
 * Durable, automatic recovery driver for stuck {@code COMPENSATING} sagas. Runs on a virtual
 * thread; call {@link #start()} to begin sweeping and {@link #close()} to stop it.
 *
 * <p><b>The gap it closes.</b> When a saga's compensation command fails <em>transiently</em>,
 * {@link SagaRunner} correctly leaves it {@link org.streamrune.core.saga.SagaStatus#COMPENSATING}
 * (never force-{@code FAILED}) so the undo is not abandoned on a momentary blip — the episode is
 * meant to be re-driven "until it durably succeeds". But the two other re-drive paths do not fire
 * for a saga with an empty {@link org.streamrune.core.saga.SagaDecider#timeout()}: there is no
 * {@link SagaTimeoutRunner} for it, and the correlated-event compensation resume (driven by {@link
 * SagaStepExecutor}) only runs on a <em>redelivered</em> correlated event — which never arrives,
 * because the triggering event's offset already advanced when the transient failure returned
 * normally. Such a saga would otherwise stay {@code COMPENSATING} forever with the refund never
 * issued / the stock never released, and nothing alerts. This sweeper is the missing driver: it
 * periodically finds those sagas and re-drives their compensation until it completes.
 *
 * <p><b>How it re-drives (no double-dispatch, and no re-drive of the same episode missed across
 * concurrent drivers).</b> This is a race-coordination guarantee only — it does not make a
 * compensation list that omits an already-executed-but-unrecorded forward command complete; that is
 * the orchestrator's cancel/void responsibility (see {@code SagaOrchestrator.compensate}). Each
 * cycle it queries {@link SagaStore#findCompensating} for {@code COMPENSATING} sagas of its type
 * last written before {@code now - retryInterval} (the age cutoff excludes an episode the event
 * path just claimed and is still compensating), then calls {@link SagaRunner#sweepCompensation} for
 * each — which re-drives at the saga's <em>current</em> episode version under the shared {@link
 * SagaCommandDispatch#episodeCompensationKey}. So an already-succeeded compensation dedups in the
 * command inbox (only the failed one re-runs), and the terminal write is a version-CAS: if a
 * concurrent event-path resume or {@link SagaTimeoutRunner} re-pick drives the same episode,
 * exactly one terminal write wins and the losers skip. A transient failure leaves the saga {@code
 * COMPENSATING} for the next cycle; a success terminalizes it.
 *
 * <p><b>Bounded (poison protection).</b> A compensation that keeps failing "transiently" forever
 * (e.g. a permanently broken downstream) must not loop indefinitely. The sweeper measures the
 * episode's total stuck-{@code COMPENSATING} time from the durable claim instant ({@code
 * episode_claimed_at} — fault-cycle-immutable, surfaced by {@link SagaStore#findCompensating};
 * every write that enters {@code COMPENSATING} stamps it, and a row surfaced without one is refused
 * — {@link SagaUnstampedCompensationEpisodeException}, logged, nothing dispatched — rather than
 * measured from {@code updated_at}); once that exceeds {@code giveUpAfter}, for a saga this sweeper
 * re-drove in the preceding cycle, it terminalizes the saga {@code FAULTED} (halted, excluded from
 * future sweeps) with a WARN + fault metric. The anchor is deliberately NOT {@code updated_at}:
 * while a transient-failure re-drive leaves the row untouched, a fault→replay cycle refreshes
 * {@code updated_at} ({@code markFaulted} and the replay feed's own CAS that clears the fault are
 * both writes), which would reset the give-up clock and let the episode dwell past the
 * command-inbox retention window — after which a re-drive misses the pruned dedup key of an
 * already-succeeded compensation and re-executes it (double refund). A deterministic (business)
 * compensation failure or a throwing {@code compensate()} is bounded even sooner — the former
 * terminalizes {@code FAILED} on the first re-drive that leaves no other command to retry, the
 * latter {@code FAULTED}.
 *
 * <p><b>A refused re-drive is not bounded by {@code giveUpAfter}.</b> A re-drive whose every failed
 * compensation command attempted nothing ({@code COMPENSATING_REFUSED}: refused admission by an
 * open circuit breaker, a closing bus or an interceptor veto, or refused by the event store because
 * this replica is behind the stored schema of the command's aggregate) is not an attempt, and the
 * give-up horizon never fires for it. A saga refused on every cycle — a policy veto, a breaker that
 * never closes, a replica that stays behind — stays {@code COMPENSATING} indefinitely unless {@link
 * Builder#inboxRetentionMaxAge} is set (the key-age guard below then faults it once the episode
 * outlives the inbox window) or a {@link SagaTimeoutRunner} for the saga type has {@code
 * maxCompensatingDwell} set (a time-based bound that also applies to a refused resume).
 *
 * <p><b>Key-age guard.</b> The give-up horizon bounds dwell only while this sweeper actually runs.
 * An episode that dwelled past the <em>command-inbox retention window</em> anyway — a
 * deployment-wide outage longer than the window, or {@code giveUpAfter} misconfigured at or above
 * it (the boot-time {@code SagaRetentionValidator} deliberately only WARNs on that config) — must
 * NOT be re-driven: its succeeded-compensation dedup keys may already be pruned, so the re-dispatch
 * would re-execute an already-succeeded compensation (double refund). With {@link
 * Builder#inboxRetentionMaxAge} configured (the auto-configs wire {@code
 * streamrune.inbox.retention-max-age}), such an episode is CAS-FAULTed via the give-up path
 * <em>without any dispatch</em> — the same quarantine-for-operator-reconciliation remedy as the
 * replayer's {@code STALE_COMPENSATION_BLOCKED}, measured from the same {@code episode_claimed_at}
 * anchor — and this deliberately overrides the first-re-drive grant.
 *
 * <p><b>A cycle drains while batches come back full.</b> After a batch that returned {@code
 * batchSize} sagas this release can read and ended at least one episode — compensated, failed,
 * faulted or found ended by another path — the sweeper queries again at once instead of waiting
 * {@code retryInterval}. A partial or empty batch ends the cycle, and so does a batch whose every
 * re-drive failed transiently, was refused or failed in the store, so the sweeper never walks a
 * poison compensation back to back; a stop or an interrupt; a lost lease; and the {@linkplain
 * #DRAIN_BUDGET_POLL_INTERVALS drain budget} of 10 retry intervals plus the batch in progress,
 * measured on {@link System#nanoTime()}. The first cycle that reaches the budget and every tenth
 * one after it log an INFO line. A saga re-driven in one batch is not re-driven again in the same
 * cycle: a re-drive that fails transiently writes nothing, so the next query of the cycle returns
 * it again, and it is skipped. Within a batch the sagas are re-driven one after the other. The
 * backlog gauges are sampled once per cycle, at its start, so while a backlog drains they can be
 * about 11 retry intervals old.
 *
 * <p><b>Sampling-only mode.</b> The {@code streamrune.saga.compensating} and {@code
 * streamrune.saga.faulted_rows} gauges are emitted by this sweeper's per-cycle sample and by
 * nothing else, so the integrations do not withhold the sweeper when {@code
 * streamrune.saga.compensation-retry-enabled=false}: they build it with {@link
 * Builder#compensationRetryEnabled(boolean) compensationRetryEnabled(false)}, and it then samples
 * every cycle but never takes the lease or re-drives. Switching the re-drive off does not blind the
 * saga backlog observability. The one exception: when no {@code StreamRuneMetrics} is wired either,
 * such a sweeper would neither re-drive nor sample anything, so the integrations do not build it at
 * all.
 *
 * <p><b>Single-active-consumer.</b> A sweeper of a runner that carries a lease ({@link
 * SagaRunner#lease()}) follows that lease: it re-drives only while a subscription of this process
 * anchors it and leads — the replica that delivers the saga type — and never acquires or resigns
 * it, so its {@link #close()} leaves the lease alone. In a process where no subscription ever
 * anchored the lease it re-drives nothing: one INFO within the anchor grace after its start, one
 * WARN past it, and {@link #leaseUnanchored()} turns its health {@code DEGRADED}. A sweeper of a
 * runner without a lease is gated like {@link DeadLetterRetryRunner}: only the instance holding
 * leadership for {@code "saga-compensation-retry:<sagaType>"} polls; a non-leader returns before
 * reading a single row. When its thread ends, whether by {@link #close()} or on its own, the
 * sweeper resigns that name so a standby replica can take over immediately. Until then it keeps the
 * lease, also when a {@link #close()} has given up on a compensation command that does not return:
 * no other replica retries a compensation beside that command. The default leadership is {@link
 * SubscriptionLeadership#NOOP} (always leader), so single-instance behavior is unchanged. Either
 * gate is defense-in-depth on top of the shared-episode-key + terminal-CAS invariant, which already
 * makes even a concurrent double-drive safe. The backlog gauges are sampled on every replica either
 * way.
 *
 * <p><b>A saga this release cannot read holds nothing up.</b> An episode whose stored state does
 * not convert to the runner's state class, on a failure no retry can change, is neither re-driven
 * nor given up: the row is left as it is, because another replica of a rolling deployment may read
 * it. The sweeper remembers it and asks the store for one row more in its place. Each cycle loads
 * at most one batch of the remembered sagas again, in turn, and at most {@value
 * UnreadableSagas#NEW_BATCHES_PER_CYCLE} batches of new ones. While there are any, a WARN names
 * their number at most once per {@value FailureLogLimiter#INTERVAL_MINUTES} minutes and the health
 * check reports the sweeper {@code DEGRADED}. At most {@value UnreadableSagas#MAX_REMEMBERED} are
 * read past; one beyond them takes a place in its batch.
 *
 * @param <S> the saga state type
 */
public final class SagaCompensationRetrySweeper<S extends SagaState> implements AutoCloseable {

  private static final Logger LOG = LoggerFactory.getLogger(SagaCompensationRetrySweeper.class);

  /** Single-active-consumer name prefix; the saga type name of the runner is appended. */
  static final String CONSUMER_NAME_PREFIX = "saga-compensation-retry:";

  private static final Duration MAX_FAILURE_BACKOFF = Duration.ofSeconds(60);

  /** How long {@link #close()} waits for the sweep thread, unless a test shortens it. */
  private volatile Duration stopTimeout;

  /**
   * How many retry intervals one sweep cycle may keep draining full batches before it yields to the
   * schedule. Checked between batches, never inside one, and measured on {@link System#nanoTime()}
   * whatever clock the builder was given.
   */
  static final int DRAIN_BUDGET_POLL_INTERVALS = 10;

  /**
   * How often, in consecutive cycles that reach their drain budget, the sweeper logs it at INFO: on
   * the first such cycle and on every tenth after it; DEBUG otherwise.
   */
  private static final int BUDGET_YIELD_LOG_EVERY = 10;

  /** {@link #DRAIN_BUDGET_POLL_INTERVALS} retry intervals in nanoseconds, saturated. */
  private final long drainBudgetNanos;

  /** The monotonic time the drain budget is measured on: System::nanoTime, or a test's ticker. */
  private final LongSupplier drainTicker;

  /** Consecutive cycles that ended on the drain budget; reset by one that ended otherwise. */
  private final AtomicInteger budgetYieldStreak = new AtomicInteger();

  private final SagaRunner<S> sagaRunner;
  private final SagaStore sagaStore;
  private final SagaType sagaType;
  private final String sagaTypeName;
  private final SubscriptionName consumerName;
  private final SubscriptionLeadership leadership;
  private final Duration retryInterval;
  private final Duration giveUpAfter;
  private final Duration inboxRetentionMaxAge;
  private final int batchSize;
  private final Clock clock;
  private final StreamRuneMetrics metrics;

  /**
   * {@code false} puts the sweeper in sampling-only mode — it still reports the saga backlog gauges
   * every cycle but never takes the lease or re-drives compensation.
   */
  private final boolean compensationRetryEnabled;

  /**
   * The follower of the runner's lease when the runner carries one ({@link SagaRunner#lease()}):
   * the sweep then re-drives only while a subscription of this process anchors that lease and
   * leads, and never acquires or resigns. {@code null} for a runner without a lease: the sweep then
   * takes its own lease ({@link #CONSUMER_NAME_PREFIX}) over {@link #leadership}.
   */
  private final LeaseFollower follower;

  private final BackgroundLoop loop;

  /** Whether a close has logged that this process leads; one line per start, whoever closes. */
  private final AtomicBoolean closeWhileLeadingLogged = new AtomicBoolean();

  // Set false the first time countByStatus throws UnsupportedOperationException (a custom
  // store that does not support counting), so the backlog gauge degrades gracefully without probing
  // every cycle. Mirrors OutboxPoller.backlogSamplingSupported.
  private volatile boolean backlogSamplingSupported = true;

  /**
   * Saga ids this sweeper actually re-drove in the immediately-preceding cycle. The give-up horizon
   * is only honored for a saga that appears here — i.e. one this sweeper has already made at least
   * one real re-drive attempt for. Without this, downtime longer than {@code giveUpAfter} would
   * make the episode's age exceed the horizon on the very first cycle back and CAS-FAULT a
   * recoverable COMPENSATING saga with zero attempts. The evidence expires with the cycle that
   * produced it: {@link #sweepOnce()} replaces it on every exit, so a cycle that re-drives nothing
   * — standby at the leadership gate, a failed {@code findCompensating}, retry switched off —
   * leaves it empty, and a new sweep thread begins without any. Every saga therefore gets one real
   * attempt after a restart, an outage of the store or a standby period alike; bounded by the sagas
   * one cycle re-drives, each at most once. A re-drive that fails transiently writes nothing, so
   * the same due sagas head the first batch of every cycle and the horizon applies to them; while
   * more than {@code batchSize} of them keep failing, the sagas behind them wait until the head
   * ones end or are given up (the drain ends on a batch that ended no episode). Only ever touched
   * by the single sweep thread (or a test thread), never concurrently.
   */
  private volatile java.util.Set<org.streamrune.core.saga.SagaId> previouslyReDriven =
      java.util.Set.of();

  /** The compensating sagas whose state this release cannot read; the cycles read past them. */
  private final UnreadableSagas unreadable;

  private SagaCompensationRetrySweeper(Builder<S> b) {
    this.stopTimeout = b.stopTimeout;
    this.compensationRetryEnabled = b.compensationRetryEnabled;
    this.sagaRunner = b.sagaRunner;
    this.sagaStore = b.sagaStore;
    this.sagaType = b.sagaRunner.sagaType();
    // The health component and metric tag key is the saga type: the name the saga declares.
    this.sagaTypeName = sagaType.value();
    this.consumerName = SubscriptionName.of(CONSUMER_NAME_PREFIX + sagaType.value());
    this.leadership = b.leadership;
    SubscriptionLease runnerLease = b.sagaRunner.lease();
    this.follower =
        runnerLease.isGated()
            ? new LeaseFollower(
                runnerLease,
                LOG,
                "compensation-retry sweeper",
                sagaTypeName,
                "compensation retries are run",
                b.anchorGrace,
                System::nanoTime)
            : null;
    this.retryInterval = b.retryInterval;
    this.giveUpAfter = b.giveUpAfter;
    // zero/negative means the inbox retention sweeper is DISABLED (keys are never
    // pruned — see SagaRetentionValidator's convention), so the key-age guard must be inert, same
    // as when the window is simply unknown (null).
    this.inboxRetentionMaxAge =
        b.inboxRetentionMaxAge == null
                || b.inboxRetentionMaxAge.isZero()
                || b.inboxRetentionMaxAge.isNegative()
            ? null
            : b.inboxRetentionMaxAge;
    this.batchSize = b.batchSize;
    this.unreadable =
        new UnreadableSagas(sagaType, "their compensations are not retried", b.batchSize);
    this.drainTicker = b.drainTicker;
    this.drainBudgetNanos = drainBudgetNanos(b.retryInterval);
    this.clock = b.clock;
    this.metrics =
        GuardedMetrics.of(b.metrics, "SagaCompensationRetrySweeper[" + sagaTypeName + "]");
    Duration maxBackoff =
        retryInterval.compareTo(MAX_FAILURE_BACKOFF) > 0 ? retryInterval : MAX_FAILURE_BACKOFF;
    String threadName = "saga-compensation-retry-" + sagaType.value();
    this.loop =
        new BackgroundLoop(
            "SagaCompensationRetrySweeper",
            threadName,
            "SagaCompensationRetrySweeper thread did not stop",
            this::stopTimeout,
            goesOn ->
                new ResilientPollLoop(
                    threadName, goesOn, () -> retryInterval, retryInterval, maxBackoff),
            new Sweeping());
  }

  /** What the sweep thread does: sweep cycles, under the sweeper's own lease if it takes one. */
  private final class Sweeping implements BackgroundLoop.Work {

    // A start after a stop, like a fresh process, gives each saga a re-drive before it is given up.
    @Override
    public void begins() {
      previouslyReDriven = Set.of();
    }

    @Override
    public void round(BackgroundLoop.Run run) {
      sweepOnce();
    }

    // The leadership renews a held lease for as long as it lives: kept by a dead thread, no other
    // replica would retry the compensations while this one retries none.
    @Override
    public void ended() {
      resignTheOwnLease();
    }

    @Override
    public void closedUnstarted() {
      previouslyReDriven = Set.of();
      resignTheOwnLease();
    }
  }

  /**
   * Gives back the lease this sweeper takes itself. In sampling-only mode it takes none, and a
   * lease it follows is the subscription's to resign.
   */
  private void resignTheOwnLease() {
    if (!compensationRetryEnabled || follower != null) {
      return;
    }
    try {
      leadership.resign(consumerName);
    } catch (RuntimeException resignFailure) {
      LOG.warn(
          "SagaCompensationRetrySweeper could not resign leadership; the lease will expire"
              + " naturally at its TTL",
          resignFailure);
    }
  }

  /**
   * Starts the sweep loop on a virtual thread. Not idempotent — call exactly once, or after a
   * preceding {@link #close()}.
   *
   * <p>After a close() from inside a compensation command, the new thread begins its first cycle
   * once the old one has ended and has given its lease back. A start() that meets a close() from
   * another thread which waits for that command waits for that close() first.
   *
   * @throws IllegalStateException if already started, also while a close() waits for the sweep
   *     thread, or if called on the sweep thread while another thread closes the sweeper
   */
  public void start() {
    loop.refuseIfStarted();
    closeWhileLeadingLogged.set(false);
    if (follower != null) {
      follower.started();
    }
    loop.start();
    if (!compensationRetryEnabled) {
      // Worded by mode — with no metrics wired this loop is a pure idle no-op (still
      // health-registered, so a dead thread would still surface DOWN), so the log must not claim
      // it "reports the saga backlog gauges" when sampleBacklog() has nothing to report through.
      if (metrics == StreamRuneMetrics.NOOP) {
        LOG.info(
            "SagaCompensationRetrySweeper for {} runs in sampling-only mode (compensation retry is"
                + " disabled) with no metrics wired — a pure idle loop, present only so /health can"
                + " report on it; it never re-drives compensation",
            sagaTypeName);
      } else {
        LOG.info(
            "SagaCompensationRetrySweeper for {} runs in sampling-only mode (compensation retry is"
                + " disabled): it reports the saga backlog gauges each cycle and never re-drives"
                + " compensation",
            sagaTypeName);
      }
    }
  }

  /**
   * Stops the sweep thread and waits for it to end; start() may be called again afterwards. A
   * re-drive in progress is finished: the interrupt of the stop is held back until its outcome is
   * stored, and no further saga is re-driven.
   *
   * <p>The wait ends after the {@linkplain Builder#stopTimeout(Duration) stop timeout} (30 seconds
   * by default), or by an interrupt of the closing thread. Both log a WARN: the compensation may
   * still be running, and the sweeper stays started, alive and not restartable until a later
   * close() finds the thread ended. A compensation command that hangs is not broken. The timeout
   * counts from the first close(); a later one waits for what is left of it, but for one second at
   * least.
   *
   * <p>A sweeper with a lease of its own gives it back as the last step of its thread. After a
   * close() that gave up it therefore keeps the lease until the command has returned, or until the
   * {@link SubscriptionLeadership} itself is closed.
   *
   * <p>Called from inside a compensation command, it asks for the stop and returns at once. The
   * sweeper then reads as stopped, and a close() from another thread waits for that command to
   * return.
   *
   * <p>A started sweeper that re-drives under a lease this process holds logs an INFO: while its
   * subscription keeps the lease, no replica retries the compensations of the saga type.
   */
  @Override
  public void close() {
    try {
      logAStopWhileLeading();
    } finally {
      loop.close();
    }
  }

  /** Asks for the stop that {@link #close()} asks for, and returns at once; a close() follows. */
  void askToStop() {
    try {
      logAStopWhileLeading();
    } finally {
      loop.askToStop();
    }
  }

  private void logAStopWhileLeading() {
    // INFO, not WARN: the integration closes the sweeper in an order, relative to the
    // application's saga subscription, that the application does not control, so on a normal
    // shutdown it usually closes while the subscription still anchors the lease.
    if (loop.isStarted()
        && compensationRetryEnabled
        && follower != null
        && sagaRunner.lease().isLeadingHere()
        && closeWhileLeadingLogged.compareAndSet(false, true)) {
      LOG.info(
          "The compensation-retry sweeper of saga type {} closes while this process leads that saga"
              + " type: no replica retries its compensations until the sweeper is started again or"
              + " this process stops leading the saga type",
          sagaTypeName);
    }
  }

  /** How long a close waits for the work in flight. */
  Duration stopTimeout() {
    return stopTimeout;
  }

  /** Lowers the bound on the wait of {@link #close()}; for the tests of this package. */
  void closeJoinTimeoutMs(long millis) {
    this.stopTimeout = Duration.ofMillis(millis);
  }

  /**
   * The same answer as {@link #isAlive()}.
   *
   * @return {@code true} if the sweep thread is alive
   */
  public boolean isRunning() {
    return loop.isAlive();
  }

  /**
   * Whether {@link #start()} has been called and no {@link #close()} has seen the sweep thread end
   * since. A close() from inside a compensation command ends this at once. Combined with {@link
   * #isAlive()} this distinguishes a sweeper that was never started (or was cleanly closed) from
   * one whose sweep thread <em>died</em> — {@code isStarted() && !isAlive()} is the dead-driver
   * signal the saga health check reports DOWN. Mirrors the outbox/DLQ relay liveness surface.
   *
   * @return {@code true} if the sweeper was started and has not been closed, also when its sweep
   *     thread has died
   */
  public boolean isStarted() {
    return loop.isStarted();
  }

  /** What the health check reads of the loop, at one moment. */
  BackgroundLoop.State loopState() {
    return loop.state();
  }

  /**
   * Whether the sweeper's thread is alive, also after a {@link #close()} that gave up waiting for
   * it. A started sweeper whose thread is not alive died unexpectedly: an {@link Error} escaped the
   * sweep loop, or something other than close() interrupted it — see {@link #isStarted()}.
   *
   * @return {@code true} if the sweep thread is alive
   */
  public boolean isAlive() {
    return loop.isAlive();
  }

  /**
   * Consecutive sweep-cycle failures; {@code 0} when the last cycle succeeded, rising while the
   * {@link ResilientPollLoop} is in backoff-retry (saga store unreachable). A nonzero value means
   * the sweeper is DEGRADED but still alive. Mirrors {@code OutboxPoller.consecutiveFailures()}.
   *
   * @return the number of sweep cycles that failed in a row
   */
  public int consecutiveFailures() {
    return loop.pollLoop().consecutiveFailures();
  }

  /**
   * Whether this sweeper re-drives stuck compensation ({@code true}, the default) or only samples
   * the saga backlog gauges (sampling-only mode, {@code
   * streamrune.saga.compensation-retry-enabled=false} in the integrations).
   *
   * @return {@code true} if the sweeper re-drives stuck compensation
   */
  public boolean isCompensationRetryEnabled() {
    return compensationRetryEnabled;
  }

  /**
   * The saga type this sweeper re-drives: the name its runner's saga declares, as every saga driver
   * reports it ({@link SagaRunner#sagaType()}, {@link SagaTimeoutRunner#sagaType()}). Its {@link
   * SagaType#value() value} is the value the saga store persists in {@code saga_type}, keys the
   * sweeper's health component ({@code saga-compensation-retry:<saga type>}) and is the {@code
   * saga.type} tag of its metrics.
   *
   * @return the saga type this sweeper re-drives
   */
  public SagaType sagaType() {
    return sagaType;
  }

  /**
   * Whether this sweeper follows a saga runner's lease that no subscription of this process has
   * anchored since its start, past the anchor grace: it re-drives nothing here, and the health
   * check reports it {@code DEGRADED}. Always {@code false} for a sweeper of a runner without a
   * lease.
   *
   * @return {@code true} if the sweeper follows a lease that no subscription of this process has
   *     anchored, past the anchor grace
   */
  public boolean leaseUnanchored() {
    return follower != null && follower.unanchoredPastGrace();
  }

  /**
   * How many compensating sagas this release cannot read, as the latest cycle left it: their
   * compensations are not retried, and the health check reports the sweeper {@code DEGRADED}.
   */
  int unreadableSagas() {
    return unreadable.count();
  }

  /** Package-private for testing — the single-active-consumer coordinator the sweep gates on. */
  SubscriptionLeadership leadership() {
    return leadership;
  }

  /**
   * Executes one sweep cycle: leadership-gated, then batch after batch of due {@code COMPENSATING}
   * sagas while each comes back full and ended at least one episode ({@link #sweepBatch}); for each
   * saga, decide give-up vs re-drive and delegate to {@link SagaRunner#sweepCompensation}.
   * Package-private so tests can drive a single cycle synchronously with a fixed clock, without a
   * background thread.
   */
  void sweepOnce() {
    // The ids this cycle re-drives become the next cycle's give-up evidence — and only the next
    // cycle's. Every exit stamps them, the early returns and a failed findCompensating included, so
    // a cycle that re-drives nothing leaves no evidence behind: after an outage or a standby period
    // longer than giveUpAfter, the first cycle that reaches the loop again re-drives every due saga
    // once instead of faulting the ones re-driven before the pause.
    java.util.Set<org.streamrune.core.saga.SagaId> reDrivenThisCycle =
        java.util.concurrent.ConcurrentHashMap.newKeySet();
    try {
      // Sample the COMPENSATING backlog gauge each cycle BEFORE the leadership gate, so every
      // replica (leader or standby) reports the same backlog — a stalled/dead leader is then
      // visible both via the driver-liveness health check AND a climbing
      // streamrune.saga.compensating gauge.
      sampleBacklog();
      // With compensation retry switched off this sweeper is sampling-only. The two saga
      // backlog gauges above are emitted nowhere else, so the knob must stop the RE-DRIVE (below),
      // not the observability. No lease is taken either — sampling is per-replica by design.
      if (!compensationRetryEnabled) {
        return;
      }
      // Single-active-consumer gate: only the leader for this saga type polls and re-drives. A
      // non-leader returns before reading a single row (no findCompensating, no re-drive), so N
      // replicas never all re-drive the same episode. NOOP (single-instance default) always hands
      // out a lease. Re-drives are command-inbox idempotent, so no fencing epoch is threaded — the
      // lease gate alone suffices.
      //
      // A sweeper of a runner that carries a lease follows that lease instead: it re-drives only
      // while a subscription of this process anchors the lease and leads, so the replica that
      // delivers the saga type is the one that retries its compensations.
      if (follower != null) {
        if (!follower.mayAct()) {
          unreadable.clear();
          return;
        }
      } else if (leadership.tryAcquire(consumerName).isEmpty()) {
        unreadable.clear();
        return;
      }
      drain(reDrivenThisCycle);
    } finally {
      previouslyReDriven = reDrivenThisCycle;
    }
  }

  /**
   * The batches of one cycle: the next one at once while the last came back full and ended an
   * episode, the sweeper still leads, nothing asked it to stop, and the cycle is inside its drain
   * budget.
   */
  private void drain(Set<SagaId> reDrivenThisCycle) {
    long cycleStart = drainTicker.getAsLong();
    Set<SagaId> seen = new HashSet<>();
    int batches = 1;
    boolean budgetReached = false;
    unreadable.beginCycle();
    try {
      while (sweepBatch(seen, reDrivenThisCycle)) {
        if (stopRequested() || !stillLeads()) {
          return;
        }
        if (drainTicker.getAsLong() - cycleStart >= drainBudgetNanos) {
          budgetReached = true;
          reportDrainBudgetReached(batches);
          unreadable.endCycle();
          return;
        }
        batches++;
      }
      if (!stopRequested()) {
        unreadable.endCycle();
      }
    } finally {
      if (!budgetReached) {
        budgetYieldStreak.set(0);
      }
    }
  }

  /**
   * One batch: the due sagas the store returns, each re-driven once unless the cycle has seen it
   * already, until a stop is requested. Each batch reads the clock again for its cutoff and its
   * give-up instant.
   *
   * <p>A saga whose state this release cannot read takes no slot of the batch ({@link
   * UnreadableSagas}): the query asks for one row more for each one known, and is made again while
   * it found new ones and the batch is not full.
   *
   * @return whether the cycle may query again at once: the batch came back full, no stop was
   *     requested and at least one of its re-drives ended the saga's episode
   */
  private boolean sweepBatch(Set<SagaId> seen, Set<SagaId> reDrivenThisCycle) {
    Instant now = clock.instant();
    Instant dueCutoff = now.minus(retryInterval);
    boolean ended = false;
    int handled = 0;
    Set<SagaId> readThisBatch = new HashSet<>();
    while (true) {
      int limit = batchSize + unreadable.count();
      int unreadableFound = unreadable.foundThisCycle();
      List<SagaStore.CompensatingSaga> due = sagaStore.findCompensating(sagaType, dueCutoff, limit);
      for (SagaStore.CompensatingSaga cs : due) {
        // Checked before every re-drive, not only between batches: a close() must not wait for the
        // rest of a batch, and on a virtual thread a connection pool can swallow its interrupt.
        if (stopRequested()) {
          return false;
        }
        if (!readThisBatch.add(cs.sagaId()) || unreadable.readPast(cs.sagaId())) {
          continue;
        }
        if (handled == batchSize) {
          return ended; // the batch is full, and the store has more
        }
        handled++;
        if (!seen.add(cs.sagaId())) {
          continue; // re-driven earlier in this cycle and left as it was: not twice in one cycle
        }
        // The interrupt of a stop would break the compensation command it meets, on a virtual
        // thread the database call as well, and leave the saga COMPENSATING.
        BackgroundLoop.Run run = loop.runOfTheCaller();
        if (run.held(() -> !run.stopRequested() && reDrive(cs, now, reDrivenThisCycle))) {
          ended = true;
        }
        if (unreadable.contains(cs.sagaId())) {
          handled--; // its load failed just now: it takes no slot
          if (!unreadable.maySearchOn()) {
            return false;
          }
        }
      }
      if (due.size() < limit) {
        return false;
      }
      if (handled >= batchSize || unreadable.foundThisCycle() == unreadableFound) {
        return ended;
      }
    }
  }

  /**
   * Whether this sweeper still leads between two batches: the lease it follows is still led here,
   * or it still holds its own lease. A local check, not a new acquisition.
   */
  private boolean stillLeads() {
    return follower != null ? follower.mayAct() : leadership.current(consumerName).isPresent();
  }

  /**
   * Whether a {@link #close()} has asked the sweep thread to stop, when that is the calling thread,
   * or the calling thread is interrupted.
   */
  private boolean stopRequested() {
    return loop.runOfTheCaller().stopRequested();
  }

  /**
   * Logs a cycle that drained full batches until its budget: at INFO on the first of a streak of
   * such cycles and on every {@value #BUDGET_YIELD_LOG_EVERY}th, so a sweeper that cannot keep up
   * is visible in the logs as well as in {@code streamrune.saga.compensating}.
   */
  private void reportDrainBudgetReached(int batches) {
    int streak = budgetYieldStreak.incrementAndGet();
    if (streak == 1 || streak % BUDGET_YIELD_LOG_EVERY == 0) {
      LOG.info(
          "The compensation-retry sweeper of {} is draining a backlog at its full rate: {}"
              + " consecutive cycle(s) reached the drain budget of {} retry intervals ({} full"
              + " batches this cycle); the backlog gauges are sampled once per cycle",
          sagaTypeName,
          streak,
          DRAIN_BUDGET_POLL_INTERVALS,
          batches);
    } else {
      LOG.debug(
          "The compensation-retry sweeper of {} drained {} full batches and reached its drain"
              + " budget ({} consecutive cycles); yielding to the schedule",
          sagaTypeName,
          batches,
          streak);
    }
  }

  /**
   * {@link #DRAIN_BUDGET_POLL_INTERVALS} times {@code interval} in nanoseconds, or {@link
   * Long#MAX_VALUE} when the product does not fit.
   */
  private static long drainBudgetNanos(Duration interval) {
    try {
      return interval.multipliedBy(DRAIN_BUDGET_POLL_INTERVALS).toNanos();
    } catch (ArithmeticException _) {
      return Long.MAX_VALUE;
    }
  }

  /**
   * Reports the {@code streamrune.saga.compensating} backlog gauge — the current count of {@code
   * COMPENSATING} sagas of this type (refunds not yet issued / stock not yet released). Runs in its
   * own guard so a saga-store outage does not abort the sweep: a transient count failure is logged
   * and swallowed (the gauge holds its last value), a store that does not support {@link
   * SagaStore#countByStatus} disables the sample permanently, and the outage still surfaces via the
   * driver-liveness health check.
   *
   * <p><b>The {@code streamrune.saga.faulted_rows} gauge is sampled from the SAME cycle, off the
   * SAME {@code countByStatus} capability.</b> Every automatic quarantine this framework performs
   * writes {@code FAULTED} with NO dead-letter entry — this sweeper's own stale-key / give-up route
   * ({@code SagaRunner.faultStuckCompensation}), {@code SagaTimeoutRunner}'s dwell and
   * stale-episode faults, and {@code SagaStepExecutor.faultEpisode} when a {@code compensate()}
   * throws on a resume. Such a saga is HALTED (every runner, sweeper and timeout poller skips
   * {@code FAULTED}), frequently with money half-moved, and it was invisible to every standing
   * series: {@code streamrune.saga.faulted_backlog} is computed purely from {@code
   * saga_dead_letters} rows and reports 0 because no row exists, {@code
   * streamrune.saga.compensating} reports 0 because the status moved off {@code COMPENSATING}, and
   * {@code streamrune.saga.faulted} is a one-shot counter, not a depth. The operator's alert sat
   * green over a stuck refund. Counting the saga rows themselves is the only signal that covers the
   * whole halted population; {@code faulted_backlog} remains correct for what it measures, the
   * replayable subset.
   *
   * <p>Both samples share one degradation switch on purpose: they need the identical store
   * capability, and a store lacking it must report NO series rather than a false 0 for either.
   */
  private void sampleBacklog() {
    if (metrics == StreamRuneMetrics.NOOP || !backlogSamplingSupported) {
      return;
    }
    // The STORE READS and the METRICS WRITES are deliberately two separate steps, not one try.
    // Store-read failures keep the behavior below (propagate in sampling-only mode so a real
    // outage surfaces as DEGRADED; swallow-and-WARN in re-drive mode, where the leader's own
    // findCompensating failure already surfaces the same outage). Metric-write failures never
    // leave the guarded metrics (GuardedMetrics), whatever the mode: a throwing sink (a Prometheus
    // meter-id collision, a closed registry) is not a saga-store outage and must not read as one.
    long compensatingCount;
    long faultedCount;
    try {
      compensatingCount =
          sagaStore.countByStatus(sagaType, org.streamrune.core.saga.SagaStatus.COMPENSATING);
      faultedCount = sagaStore.countByStatus(sagaType, org.streamrune.core.saga.SagaStatus.FAULTED);
    } catch (UnsupportedOperationException _) {
      backlogSamplingSupported = false;
      LOG.debug(
          "SagaStore {} does not support countByStatus; saga compensating/faulted backlog gauges"
              + " disabled",
          sagaStore.getClass().getSimpleName());
      return;
    } catch (RuntimeException e) {
      if (!compensationRetryEnabled) {
        // In sampling-only mode this IS the whole sweep cycle — sweepOnce() returns right
        // after this call, before the leadership gate, so there is no OTHER store interaction
        // (like findCompensating in re-drive mode) whose failure could surface the outage.
        // Swallowing here left consecutiveFailures() stuck at 0 (health UP) through a sustained
        // saga-store outage, under a component name that implies an active driver. Let it
        // propagate so the poll loop's backoff + consecutiveFailures (and thus DEGRADED health)
        // reflect the outage. re-drive mode is unaffected ONLY for the LEADER — its own
        // findCompensating failure already propagates the same way; a STANDBY in re-drive mode
        // never reaches findCompensating (tryAcquire returns empty first), so for a standby this
        // swallow-and-WARN is the only per-replica signal, by design (sampling is per-replica —
        // the durable, fleet-wide signal is streamrune.saga.faulted_backlog / the dead-letter
        // store, not this gauge).
        throw e;
      }
      LOG.warn("Failed to sample saga backlog gauges this cycle: {}", e.getMessage());
      return;
    }
    metrics.recordSagaCompensatingBacklog(sagaTypeName, compensatingCount);
    metrics.recordSagaFaultedRows(sagaTypeName, faultedCount);
  }

  /**
   * Re-drives (or gives up on) one due saga.
   *
   * @return whether the saga's episode ended: it was compensated, failed or faulted here, or found
   *     ended by another path; {@code false} for a re-drive that failed transiently, was refused,
   *     or failed in the store, and for a row refused for its missing stamp
   */
  private boolean reDrive(
      SagaStore.CompensatingSaga cs, Instant now, Set<SagaId> reDrivenThisCycle) {
    // The give-up horizon anchors on the episode's durable, fault-cycle-immutable
    // claim instant (episode_claimed_at — the same anchor discipline as the replayer's
    // stale guard) and on nothing else. Anchoring on updatedAt was sound only while it equaled the
    // claim instant: every CAS write refreshes it, so a fault->replay cycle (markFaulted + the
    // replay feed's fault-clearing CAS) would RESET the give-up clock — the episode could dwell
    // past the command-inbox retention window, after which a re-drive misses the pruned dedup key
    // of an already-succeeded compensation and re-executes it (double refund). The due cutoff
    // (findCompensating's updated_at predicate) deliberately stays on updatedAt: spacing re-drives
    // around fresh writes is exactly what it is for.
    // Every write that enters COMPENSATING stamps the claim
    // instant, so a COMPENSATING row surfaced without one violates the SagaStore contract. It is
    // REFUSED — logged, nothing dispatched, the row left for the next cycle to refuse again until
    // the store is fixed — never re-driven on a guessed anchor (the deleted updatedAt fallback).
    Instant episodeAnchor = cs.episodeClaimedAt();
    if (episodeAnchor == null) {
      var unstamped = SagaUnstampedCompensationEpisodeException.ofEnumeration(cs.sagaId());
      LOG.warn(
          "Refusing to re-drive compensation for saga {} — the row is COMPENSATING without a durable"
              + " episode stamp, a SagaStore contract violation; nothing was dispatched and the row"
              + " is unchanged. Fix the store (or repair the row), then it is re-driven normally",
          LogSanitizer.sanitizeForLog(cs.sagaId().value()),
          unstamped);
      return false;
    }
    // Key-age guard — the automatic-path companion of the replayer's
    // STALE_COMPENSATION_BLOCKED, anchored on the SAME durable claim instant (episodeAnchor
    // above; no third clock). Once the episode's age exceeds the command-inbox retention window,
    // its succeeded-compensation dedup keys are unprovably fresh: the InboxRetentionSweeper may
    // already have pruned them — after an outage longer than the window, or under a giveUpAfter
    // misconfigured >= the window (the boot validator deliberately only WARNs there; this guard is
    // the runtime compensating control) — and a re-dispatch would MISS the inbox and RE-EXECUTE an
    // already-succeeded compensation (double refund). Route to the existing give-up handling
    // (CAS-FAULT via sweepCompensation(giveUp=true), NO dispatch), deliberately overriding
    // The one-free-re-drive-after-restart grant: that grant exists for recoverable downtime,
    // not for an episode whose dedup keys may be gone.
    boolean staleKeys =
        inboxRetentionMaxAge != null
            && Duration.between(episodeAnchor, now).compareTo(inboxRetentionMaxAge) > 0;
    // Only honor the give-up horizon for a saga this sweeper already re-drove at least
    // once (in the immediately-preceding cycle). A saga past the horizon on its first sight — e.g.
    // after a restart, a store outage or a standby period longer than giveUpAfter — is re-driven,
    // not faulted, so a saga stuck solely because of downtime gets a real recovery attempt before
    // it can be quarantined.
    boolean pastHorizon = Duration.between(episodeAnchor, now).compareTo(giveUpAfter) > 0;
    boolean giveUp = staleKeys || (pastHorizon && previouslyReDriven.contains(cs.sagaId()));
    StepOutcome outcome;
    try {
      outcome = sagaRunner.sweepCompensation(cs.sagaId(), giveUp);
      unreadable.forget(cs.sagaId());
    } catch (RuntimeException infra) {
      if (infra instanceof SagaStateSerializationException failure
          && unreadable.remember(cs.sagaId(), failure)) {
        return false;
      }
      // SagaStore I/O (load/update) failed for THIS saga — log and move on to the next; the whole
      // sweep cycle is not aborted, and the row is retried next cycle. (A cycle-wide failure is
      // handled by ResilientPollLoop's backoff.)
      LOG.warn(
          "Failed to re-drive compensation for saga {} — will retry next sweep",
          LogSanitizer.sanitizeForLog(cs.sagaId().value()),
          infra);
      return false;
    }
    switch (outcome) {
      // A real re-drive attempt happened — the episode reached a terminal status (COMPENSATED /
      // FAILED) or was left COMPENSATING for the next cycle. Record it so a still-stuck saga can be
      // given up on the NEXT cycle (a terminalized COMPENSATED/FAILED saga simply won't be swept
      // again).
      case COMPENSATED, FAILED, COMPENSATING_LEFT -> {
        reDrivenThisCycle.add(cs.sagaId());
        metrics.recordSagaCompensationRetry(sagaTypeName);
        LOG.info(
            "Re-drove stuck compensation for {} saga {} (no timeout runner / no redelivery needed);"
                + " already-succeeded compensations dedup, only the failed one re-runs",
            sagaTypeName,
            LogSanitizer.sanitizeForLog(cs.sagaId().value()));
      }
      case COMPENSATING_REFUSED -> {
        // Every failed compensation command attempted nothing — REFUSED ADMISSION (open breaker,
        // closing bus, interceptor veto), or refused by this replica being behind the stored
        // schema (the store refused the load), or refused because the episode outlived the inbox
        // window while the command waited — so this is NOT recorded as a re-drive:
        // counting it would, one cycle past giveUpAfter, FAULT the saga with zero actual
        // dispatches (the class DeadLetterRetryRunner also guards against). The saga stays
        // COMPENSATING and is re-driven next cycle, until the gate lifts or a replica that reads
        // the stored schema re-drives it. The staleKeys route above
        // is untouched: an episode whose dedup keys may already be pruned still gives up on the
        // key-age bound regardless of how its re-drives fared.
        // NOT counted in streamrune.saga.compensation_retries either — that series is
        // defined as re-driven episodes (MetricNames), and a refused admission re-drove nothing;
        // counting it made a breaker-open window read as a climbing retry rate with zero
        // dispatches behind it. The INFO line below is the refusal's only signal.
        LOG.info(
            "Re-drive of stuck compensation for {} saga {} was refused (circuit breaker open, bus"
                + " closing, interceptor veto, this replica is behind the stored schema of the"
                + " command's aggregate, or the episode's keys expired while the command waited)"
                + " — not counted as an attempt; retried next cycle",
            sagaTypeName,
            LogSanitizer.sanitizeForLog(cs.sagaId().value()));
      }
      case FAULTED -> {
        if (staleKeys) {
          LOG.warn(
              "{} saga {} dwelled COMPENSATING for {} — past the command-inbox retention window"
                  + " ({}) — so its episode's succeeded-compensation dedup keys may already be"
                  + " pruned; a re-dispatch could RE-EXECUTE an already-succeeded compensation"
                  + " (double refund). Marked FAULTED WITHOUT re-dispatching —"
                  + " reconcile the partial compensation manually, treating the episode's dedup"
                  + " keys as expired, then resume it with"
                  + " SagaDeadLetterReplayer.resumeFaulted(sagaId, true)",
              sagaTypeName,
              LogSanitizer.sanitizeForLog(cs.sagaId().value()),
              Duration.between(episodeAnchor, now),
              inboxRetentionMaxAge);
        } else if (giveUp) {
          LOG.warn(
              "{} saga {} was stuck COMPENSATING past the give-up horizon ({}); marked FAULTED —"
                  + " its compensation never durably completed. Once the cause is fixed, resume"
                  + " it with SagaDeadLetterReplayer.resumeFaulted(sagaId)",
              sagaTypeName,
              LogSanitizer.sanitizeForLog(cs.sagaId().value()),
              giveUpAfter);
        }
        // else: a throwing compensate() or a state no write can convert — the poison FAULT is
        // already WARN-logged + fault-metric'd inside SagaStepExecutor; nothing to do here.
      }
      case NOT_COMPENSATING -> {
        // a concurrent path terminalized it first — nothing to do
      }
      default -> {
        // CLAIM_LOST and the forward outcomes cannot occur on a ResumeCompensation trigger; no-op.
      }
    }
    return switch (outcome) {
      case COMPENSATED, FAILED, FAULTED, NOT_COMPENSATING -> true;
      default -> false;
    };
  }

  /**
   * Returns a new builder.
   *
   * @param <S> the type of the saga state
   * @return a new builder
   */
  public static <S extends SagaState> Builder<S> builder() {
    return new Builder<>();
  }

  /**
   * Builder for {@link SagaCompensationRetrySweeper}.
   *
   * @param <S> the type of the saga state
   */
  public static final class Builder<S extends SagaState> {
    private SagaRunner<S> sagaRunner;
    private SagaStore sagaStore;
    private SubscriptionLeadership leadership = SubscriptionLeadership.NOOP;
    private Duration retryInterval = Duration.ofSeconds(60);
    private Duration giveUpAfter = Duration.ofHours(1);
    private Duration inboxRetentionMaxAge;
    private int batchSize = 50;
    private Clock clock = Clock.systemUTC();
    private StreamRuneMetrics metrics = StreamRuneMetrics.NOOP;
    private boolean compensationRetryEnabled = true;
    private Duration anchorGrace = LeaseFollower.DEFAULT_ANCHOR_GRACE;
    private Duration stopTimeout = StopTimeouts.DEFAULT;
    private LongSupplier drainTicker = System::nanoTime;

    /** Creates an empty builder. */
    public Builder() {}

    /**
     * The saga runner whose compensation logic (and saga type) this sweeper re-drives.
     *
     * @param sagaRunner the saga runner whose compensation is re-driven
     * @return this builder
     */
    public Builder<S> sagaRunner(SagaRunner<S> sagaRunner) {
      this.sagaRunner = sagaRunner;
      return this;
    }

    /**
     * The saga store to poll for stuck {@code COMPENSATING} sagas (must be the runner's store).
     *
     * @param sagaStore the saga store to poll
     * @return this builder
     */
    public Builder<S> sagaStore(SagaStore sagaStore) {
      this.sagaStore = sagaStore;
      return this;
    }

    /**
     * Single-active-consumer coordinator. Optional; defaults to {@link SubscriptionLeadership#NOOP}
     * (always leader), which makes single- and multi-instance behavior identical.
     *
     * @param leadership the single-active-consumer coordinator
     * @return this builder
     */
    public Builder<S> leadership(SubscriptionLeadership leadership) {
      this.leadership = Objects.requireNonNull(leadership, "leadership is required");
      return this;
    }

    /**
     * How often to sweep, and the age cutoff below which a freshly-{@code COMPENSATING} saga is not
     * yet re-driven (so the sweeper does not race an in-flight event-path compensation). Defaults
     * to 60 seconds. Must be positive.
     *
     * @param retryInterval how often to sweep
     * @return this builder
     */
    public Builder<S> retryInterval(Duration retryInterval) {
      this.retryInterval = retryInterval;
      return this;
    }

    /**
     * How long a saga may stay {@code COMPENSATING} before the sweeper gives up and terminalizes it
     * {@code FAULTED} (poison bound). Measured as {@code now - episode_claimed_at} — the durable,
     * fault-cycle-immutable claim instant of the episode (a row surfaced without one is refused,
     * never measured from {@code updated_at}). Never the refreshable {@code updated_at}: a
     * fault→replay cycle rewrites the row and would reset the clock, letting the episode dwell past
     * the command-inbox retention window (double refund on the next re-drive). Defaults to 1 hour.
     * Must be positive, and must stay strictly below {@code streamrune.inbox.retention-max-age}
     * (validated by {@code SagaRetentionValidator}).
     *
     * <p>The horizon is honoured only for a saga this sweeper actually re-drove in the preceding
     * cycle. A re-drive refused admission or refused by a replica behind the stored schema ({@code
     * COMPENSATING_REFUSED}: an open circuit breaker, a closing bus, an interceptor veto, an event
     * the replica cannot read) is not an attempt, so a saga refused on every cycle never reaches
     * this bound and stays {@code COMPENSATING} indefinitely — unless {@link #inboxRetentionMaxAge}
     * is set, or a {@code SagaTimeoutRunner} for the saga type has {@code maxCompensatingDwell}
     * set. Configure one of them wherever a permanent refusal is possible.
     *
     * @param giveUpAfter how long a saga may stay compensating before it is faulted
     * @return this builder
     */
    public Builder<S> giveUpAfter(Duration giveUpAfter) {
      this.giveUpAfter = giveUpAfter;
      return this;
    }

    /**
     * Sets the command-inbox retention window (i.e. {@code streamrune.inbox.retention-max-age}) so
     * the sweeper can refuse to re-drive an episode whose dedup keys may already be pruned.
     * Effectively-once re-drive relies on a succeeded compensation's command-inbox row surviving
     * until the episode terminalizes; an episode that dwelled past this window — through an outage
     * longer than the window, or a {@code giveUpAfter} misconfigured above it (the boot-time {@code
     * SagaRetentionValidator} deliberately only WARNs there) — may have lost those rows to the
     * {@code InboxRetentionSweeper}, so a re-dispatch would MISS the inbox and RE-EXECUTE an
     * already-succeeded compensation (double refund). When the episode's age — measured from the
     * same durable anchor as the give-up horizon and the replayer's stale guard: {@code
     * episode_claimed_at}, which every row in a compensation episode carries — exceeds this window,
     * the sweeper CAS-FAULTs the saga via the existing give-up path <em>without dispatching
     * anything</em>, overriding the one-free-re-drive-after-restart grant: that grant exists for
     * recoverable downtime, not for an episode whose dedup keys are unprovably fresh. This is the
     * automatic-path companion of {@code SagaDeadLetterReplayer.Builder#inboxRetentionMaxAge}
     * ({@code STALE_COMPENSATION_BLOCKED}).
     *
     * <p>Optional; {@code null} (the default) disables the guard (the sweeper cannot reason about
     * key staleness), and zero/negative also disables it — that value means inbox pruning itself is
     * disabled, so keys are never swept and can never go stale. The framework auto-configs wire
     * {@code streamrune.inbox.retention-max-age} in.
     *
     * @param inboxRetentionMaxAge the command-inbox retention window
     * @return this builder
     */
    public Builder<S> inboxRetentionMaxAge(Duration inboxRetentionMaxAge) {
      this.inboxRetentionMaxAge = inboxRetentionMaxAge;
      return this;
    }

    /**
     * The most sagas one batch reads. Defaults to 50. Must be positive. A batch that comes back
     * full and ends at least one episode is followed at once by the next batch of the same cycle.
     *
     * @param batchSize the most sagas one batch reads
     * @return this builder
     */
    public Builder<S> batchSize(int batchSize) {
      this.batchSize = batchSize;
      return this;
    }

    /**
     * The clock the due cutoff and the give-up age are computed from. Defaults to {@link
     * Clock#systemUTC()}.
     *
     * @param clock the clock the cutoffs are computed from
     * @return this builder
     */
    public Builder<S> clock(Clock clock) {
      this.clock = clock;
      return this;
    }

    /**
     * Whether the sweeper re-drives stuck compensation. Defaults to {@code true}. {@code false}
     * keeps the sweeper alive in sampling-only mode: it reports {@code
     * streamrune.saga.compensating} and {@code streamrune.saga.faulted_rows} every cycle — those
     * gauges are emitted nowhere else — but never takes the lease or re-drives. The integrations
     * wire {@code streamrune.saga.compensation-retry-enabled} here instead of withholding the
     * sweeper, so switching the re-drive off does not blind the saga backlog observability; they
     * skip the sweeper only when no {@code StreamRuneMetrics} is wired either, since it would then
     * have nothing to re-drive or sample. {@link #build()} validates {@code retryInterval} and
     * {@code giveUpAfter} in both modes.
     *
     * @param enabled {@code true} to re-drive stuck compensation, {@code false} for sampling only
     * @return this builder
     */
    public Builder<S> compensationRetryEnabled(boolean enabled) {
      this.compensationRetryEnabled = enabled;
      return this;
    }

    /**
     * How long after {@link SagaCompensationRetrySweeper#start()} a lease no subscription of this
     * process has anchored is still expected to be; for tests.
     */
    Builder<S> anchorGrace(Duration anchorGrace) {
      this.anchorGrace = Objects.requireNonNull(anchorGrace, "anchorGrace is required");
      return this;
    }

    /**
     * Overrides the monotonic time the drain budget is measured on; for tests. Production uses
     * {@link System#nanoTime()}.
     */
    Builder<S> drainTicker(LongSupplier drainTicker) {
      this.drainTicker = Objects.requireNonNull(drainTicker, "drainTicker is required");
      return this;
    }

    /**
     * Metrics collector. Optional; defaults to {@link StreamRuneMetrics#NOOP}.
     *
     * @param metrics the metrics collector
     * @return this builder
     */
    public Builder<S> metrics(StreamRuneMetrics metrics) {
      this.metrics = Objects.requireNonNull(metrics, "metrics is required");
      return this;
    }

    /**
     * How long {@link SagaCompensationRetrySweeper#close()} waits for the re-drive in progress
     * before it gives up with a WARN. It counts from the first close(); a later one waits for what
     * is left of it, but for one second at least, or for a shorter timeout as a whole. Defaults to
     * 30 seconds. {@link #build()} refuses {@code null} and less than one millisecond. A
     * compensation command that takes longer is not broken: it goes on after the close.
     *
     * @param timeout the longest wait of a close
     * @return this builder
     */
    public Builder<S> stopTimeout(Duration timeout) {
      this.stopTimeout = timeout;
      return this;
    }

    /**
     * Builds the sweeper. All required fields must be set and durations must be positive. A saga
     * store with another storage identity than the runner's logs a WARN.
     *
     * @return the sweeper
     * @throws NullPointerException if a required dependency is missing
     * @throws IllegalArgumentException if a duration or the batch size is not positive
     */
    public SagaCompensationRetrySweeper<S> build() {
      Objects.requireNonNull(sagaRunner, "sagaRunner is required");
      Objects.requireNonNull(sagaStore, "sagaStore is required");
      Objects.requireNonNull(clock, "clock is required");
      requirePositive(retryInterval, "retryInterval");
      requirePositive(giveUpAfter, "giveUpAfter");
      StopTimeouts.require(stopTimeout);
      if (batchSize <= 0) {
        throw new IllegalArgumentException("batchSize must be positive");
      }
      SagaTypeOwnership.warnOfOtherRowsThanTheRunner(sagaRunner, sagaStore);
      return new SagaCompensationRetrySweeper<>(this);
    }

    private static void requirePositive(Duration d, String name) {
      if (d == null || d.isZero() || d.isNegative()) {
        throw new IllegalArgumentException(
            name + " must be non-null and positive (Duration.ZERO causes a tight spin loop)");
      }
    }
  }
}
