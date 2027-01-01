package org.streamrune.runtime;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import java.util.function.Function;
import java.util.function.LongSupplier;
import java.util.function.Supplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.streamrune.core.CommandBus;
import org.streamrune.core.OptimisticLockException;
import org.streamrune.core.StreamRuneMetrics;
import org.streamrune.core.saga.LoadedSaga;
import org.streamrune.core.saga.SagaDecider;
import org.streamrune.core.saga.SagaId;
import org.streamrune.core.saga.SagaState;
import org.streamrune.core.saga.SagaStateSerializationException;
import org.streamrune.core.saga.SagaStatus;
import org.streamrune.core.saga.SagaStore;
import org.streamrune.core.saga.SagaTimeoutException;
import org.streamrune.core.saga.SagaUnstampedCompensationEpisodeException;
import org.streamrune.core.tracing.SpanAttributes;
import org.streamrune.core.tracing.SpanKind;
import org.streamrune.core.tracing.StreamRuneTracing;
import org.streamrune.core.tracing.TraceAttributes;
import org.streamrune.core.tracing.TraceScope;
import org.streamrune.core.tracing.TracingArea;
import org.streamrune.core.types.LogSanitizer;
import org.streamrune.core.types.SagaType;

/**
 * Polls {@link SagaStore} for sagas that have exceeded their {@link SagaDecider#timeout()} and
 * drives compensation to a terminal status. Runs on a virtual thread.
 *
 * <p><b>Claim-first ownership:</b> for each timed-out saga the runner first claims exclusive
 * ownership of the compensation episode by CAS-writing the saga to {@link SagaStatus#COMPENSATING}
 * <em>before</em> dispatching any compensation command. The order matters: if compensation were
 * dispatched first and the event path won a subsequent race on the terminal write, the
 * already-dispatched compensation would be orphaned (executed against live aggregates but never
 * reconciled in the saga record). With claim-first, losing the claim CAS means no compensation
 * commands were ever dispatched for this attempt — there are no orphaned side effects. Only after
 * the claim succeeds does the runner:
 *
 * <ol>
 *   <li>Pass a {@link org.streamrune.core.saga.SagaTimeoutException} to {@link
 *       SagaDecider#compensate} and classify the outcome via {@link
 *       SagaCommandDispatch#compensateAndClassify} — the same shared utility used by {@link
 *       SagaRunner}, using per-episode idempotency keys (see below).
 *   <li>Persist the terminal status ({@code COMPENSATED} or {@code FAILED}) to the {@link
 *       SagaStore} at the episode's version, so the saga is not re-selected on the next poll cycle.
 * </ol>
 *
 * <p><b>Crash-resume semantics:</b> {@code COMPENSATING} means "a timeout episode has claimed this
 * saga". If the runner crashes after claiming but before the terminal write lands, the saga stays
 * {@code COMPENSATING} and is re-picked by {@code findTimedOut} once another timeout interval
 * elapses (see the class docs on {@link SagaStatus#COMPENSATING}). On resume, {@code
 * processTimedOutSaga} recognizes the saga is already {@code COMPENSATING} and does not re-claim —
 * it reuses the <em>same</em> episode version for its compensation keys. Because the command inbox
 * dedups on that stable key, redispatching the same compensation commands is effectively-once: any
 * command that already ran on the crashed attempt short-circuits, and only truly unexecuted
 * commands run. A genuinely new episode (a fresh claim) gets a new version and therefore fresh
 * keys, so it never collides with a prior episode's dispatches.
 *
 * <p><b>Optimistic concurrency:</b> the claim write ({@link SagaStore#claimCompensating}) and the
 * terminal-status write ({@link SagaStore#update}) are both a version CAS. If the event path (or
 * another timeout replica) advances the saga between our load and our claim, the claim CAS fails
 * with an {@link org.streamrune.core.OptimisticLockException}: we skip immediately, before any
 * compensation dispatch — the saga is simply left to whichever writer won. If the claim succeeds
 * but the terminal write later loses a race, the winner can be another timeout-runner replica
 * resuming the same episode, OR the event path resuming the same episode on a redelivered
 * correlated event (it does not merely defer to a claimed/{@code COMPENSATING} saga — see {@link
 * SagaStepExecutor}); either way the runner skips the terminal write silently (DEBUG log), since
 * the per-episode keys mean the winning party's dispatches are the ones that count and ours were
 * harmlessly deduped. A throwing {@code compensate()} on the timeout path has no triggering event
 * to quarantine; {@link SagaStepExecutor} marks the saga {@code FAULTED} (halted — excluded from
 * future polls) using the post-claim episode version and WARN-logs the cause before the CAS-FAULT
 * write.
 *
 * <p><b>It follows the runner's lease.</b> A runner built with {@link Builder#sagaRunner} from a
 * {@link SagaRunner} that carries a lease ({@link SagaRunner.Builder#leadership}) polls only while
 * that lease is held through a subscription of this process that anchors it ({@link
 * SubscriptionLease#isLeadingHere()}): one replica claims a saga type's deadlines — the one that
 * delivers its events, where its steps run under the step lock. A poll that does not lead reads and
 * writes nothing and forgets the claims it was deferring. The runner never acquires or resigns the
 * lease; {@link #start()} and {@link #close()} leave it alone. In a process where no subscription
 * ever anchored the lease the runner claims nothing: it logs one INFO within the anchor grace after
 * its start and one WARN past it, and {@link #leaseUnanchored()} turns its health {@code DEGRADED}.
 * A runner built with {@link Builder#stepLock}, or from a runner without a lease, polls wherever it
 * runs.
 *
 * <p><b>The claim waits for a step in flight in this process.</b> A saga's deadline can pass while
 * a delivery is dispatching its forward commands. A claim made then compensates from a state that
 * does not include that step; the step's next forward command is refused at its commit by a runner
 * that fences its forward commands ({@link SagaRunner.Builder#forwardFence}, the default), and is
 * stored after the compensation by one that does not. A runner built with {@link
 * Builder#sagaRunner} shares the runner's {@link SagaStepLock} and takes it around its read of the
 * row and its claim: while a step of the saga holds the lock the claim is not made, the row is left
 * as it is, and the saga — still past its deadline, still selected — is claimed on the first poll
 * that finds the step ended. After {@value #DEFERRALS_BEFORE_WAITING} polls in a row that passed a
 * saga over, the claim waits for the step, for a bounded time and in arrival order, so a delivery
 * that arrives later does not go ahead of it. The lock is released as soon as the claim is written,
 * before any compensation command. This holds within one process: a timeout runner on another node
 * shares nothing with this node's deliveries, and there the forward fence keeps a forward command
 * from being stored after the claim's compensation. {@link Builder#build()} refuses a builder that
 * names neither {@link Builder#sagaRunner} nor {@link Builder#stepLock}.
 *
 * <p><b>A step still in flight after the wait.</b> What a poll does when its bounded wait passes
 * with the step still in flight depends on the runner it was built from:
 *
 * <ul>
 *   <li>built with {@link Builder#sagaRunner} from a runner whose forward fence is on (read at that
 *       moment): the claim is made underneath the step, logged at INFO. Each forward command of the
 *       step committed before the claim, and the compensation covers it, or reaches its commit
 *       after the claim and is refused there; the step then resumes the episode. A step that does
 *       not return delays the saga's deadline by a bounded time (see "How long a step that does not
 *       return delays its saga's deadline" below);
 *   <li>built from a runner with the fence off, or with {@link Builder#stepLock}: the claim is
 *       never made underneath a step, however long the step lasts. The poll says so at WARN, counts
 *       {@link StreamRuneMetrics#recordSagaTimeoutClaimDeferred}, and the runner reports {@link
 *       #claimsDeferredPastTheWait()} to the health check.
 * </ul>
 *
 * <p><b>A saga whose claim is deferred takes no slot of the batch.</b> It stays a forward row past
 * its deadline and is selected again on every poll, so counted against {@code batchSize} it would
 * keep later sagas out of the batch for as long as its step lasts. A poll therefore asks the store
 * for two more ids for each saga it passes over — one for each of the store's two populations — and
 * handles everything it reads, so both populations keep the share {@code batchSize} gives them. It
 * reads past at most {@code batchSize} such sagas: no query asks for more than three times {@code
 * batchSize} ids for their sake, and a batch repeats its query only while the previous one passed
 * over sagas it had not counted. The sagas a poll has to wait for are tried after all the others,
 * as one page after the cycle's last batch, so their waits delay no other saga's claim; at a limit
 * above 1 their waits overlap, at a limit of 1 they add up.
 *
 * <p><b>Nor does a saga this release cannot read.</b> A row whose stored state does not convert to
 * the decider's state class, on a failure no retry can change, is left as it is: it is not claimed
 * and not faulted, because another replica of a rolling deployment may read it. It stays past its
 * deadline and selected, so the runner remembers it and asks the store for two more ids in its
 * place, as above. Each poll loads at most one batch of the remembered sagas again, in turn, and at
 * most {@value UnreadableSagas#NEW_BATCHES_PER_CYCLE} batches of new ones; a saga that has become
 * readable is acted on by the poll that loads it. While there are any, a WARN names their number at
 * most once per {@value FailureLogLimiter#INTERVAL_MINUTES} minutes and the health check reports
 * the runner {@code DEGRADED}. At most {@value UnreadableSagas#MAX_REMEMBERED} are read past; of
 * those beyond them a poll loads the same ten batches at most, without a WARN for each.
 *
 * <p><b>Fair batches:</b> each batch takes up to {@code batchSize} sagas from {@link
 * SagaStore#findTimedOut}, which serves forward timeouts (oldest deadline start first) and {@code
 * COMPENSATING} re-picks (idle longest first) as two populations interleaved by rank. A backlog of
 * episodes whose compensation keeps failing transiently — each re-drive writes nothing, so they
 * stay the oldest rows by last write — therefore cannot hold the whole batch: forward timeouts keep
 * at least half of every batch and are claimed in deadline order, not after the outage lifts.
 *
 * <p><b>A failing poll backs off.</b> When a poll itself fails — {@code findTimedOut} cannot reach
 * the store, a statement is refused — the loop logs it and retries after a capped exponential
 * backoff with jitter (the poll interval, doubling per consecutive failure, up to one minute), like
 * every other background loop, and {@link #consecutiveFailures()} reports the streak. A decider
 * with no {@link SagaDecider#timeout()} is refused by {@link Builder#build()}: there is nothing to
 * poll against, and such a saga is recovered by {@link SagaCompensationRetrySweeper} instead.
 *
 * <p><b>Sagas are claimed in parallel, on the runner's slots.</b> The sagas a query returns run as
 * one page, keyed by saga id: each on a virtual worker thread named {@code saga-timeout-<saga
 * type>-claim-<n>}, which carries the poll thread's request context and trace context, so the span
 * {@code saga/{SagaType}/timeout} of each saga is started on its worker. Each worker takes one of
 * the slots of the {@link SagaRunner} the builder named before it acts on its saga, and keeps it
 * until the saga's compensation has been dispatched and its terminal status written: the runner's
 * steps and these claims share the slots, so together they stay within the runner's budgeted steps
 * — its {@linkplain SagaRunner#parallelism() parallelism} per bound subscription, read at each
 * acquire — and the connection budget the integrations compute for the runner's steps also holds
 * the claims, with the one exception below. A slot is always taken before the saga's step lock,
 * never while one is held; a claim that waits its bound for a step in flight holds its slot, and
 * the step it waits for holds a slot of its own. One slow compensation therefore delays no other
 * saga's claim while a slot is free. A runner built with {@link Builder#stepLock} has no runner to
 * share slots with and acts on one saga at a time, on the poll thread; so does every runner whose
 * limit is 1. Two workers never act on one saga in a poll: a page's keys are distinct, and a saga
 * read once in a cycle is not acted on again in it.
 *
 * <p><b>While every slot is held.</b> A claim waits for a slot for at most the claim wait. A claim
 * of a saga not waited for that gets none is postponed to the next poll, with nothing read or
 * written, and the batch's later claims then ask for a slot once instead of each waiting as long,
 * so a batch whose claims find every slot held costs about one claim wait. A claim whose saga has a
 * step in flight, and that would only ask for the step lock once, is passed over before it takes a
 * slot. The claim of a saga the poll waits for waits for its slot and its step lock within one
 * claim wait; when no slot frees within it and a step of that saga is still in flight, it goes on
 * without a slot: a forward saga is claimed underneath the step with the forward fence on (an INFO
 * line) and deferred past the wait, not claimed, with it off; a compensating re-pick whose resume
 * step holds the saga's lock is resumed (an INFO line). A claim that acts without a slot exceeds
 * the budgeted steps by one while it runs. If that saga's step has ended by then, its claim is
 * postponed like any other and competes for a slot from the next poll on. The runner's budgeted
 * steps are thus exceeded only by claims of sagas whose own step is in flight, at most one per such
 * step. Each cycle that postponed claims says so in one INFO line (the first cycle of a streak and
 * every tenth).
 *
 * <p><b>How long a step that does not return delays its saga's deadline.</b> From the first poll
 * that reads the saga past its deadline: the {@value #DEFERRALS_BEFORE_WAITING} polls that pass it
 * over and the poll interval after each, then the fourth poll's batches and its page of the sagas
 * it waits for, in which each claim waits at most one claim wait — side by side at a limit above 1,
 * one after the other at a limit of 1. While every slot stays held — the case of steps that do not
 * return — no claim acts, so each of these polls is a single batch of about one claim wait: with
 * the defaults (a 30 s poll interval, a 5 s claim wait) and one saga to wait for, about 3 x 35 s +
 * 10 s, two minutes. While other claims act, a poll's cycle can drain, and each of these polls can
 * take up to the drain budget of {@value #DRAIN_BUDGET_POLL_INTERVALS} poll intervals plus the
 * batch in progress: the sagas a poll waits for are tried after its last batch.
 *
 * <p><b>A cycle drains while batches come back full.</b> After a batch whose last query returned as
 * many ids as it asked for and that acted on at least one saga it had not seen in the cycle, the
 * runner queries again at once instead of waiting {@code pollInterval}. A partial or empty batch
 * ends the cycle, and so does a batch whose sagas were all deferred, failed, postponed for want of
 * a slot or seen already, a {@link #close()} or an interrupt, and a poll that has lost the lease,
 * checked before every further query, batch and the page of sagas the poll waits for. Each batch
 * takes its cutoff from the clock again, since deadlines keep passing while a backlog drains. One
 * cycle drains for at most {@value #DRAIN_BUDGET_POLL_INTERVALS} poll intervals plus the batch in
 * progress, measured on {@link System#nanoTime()}; the first cycle that reaches the budget and
 * every tenth one after it log an INFO line. The timed-out backlog gauge is sampled once per cycle,
 * at its start, so while a backlog drains it can be about 11 poll intervals old.
 *
 * <p>Per-saga processing errors are caught and logged (not rethrown), so a single failing saga does
 * not abort the rest of the batch.
 *
 * @param <S> the saga state type
 */
public final class SagaTimeoutRunner<S extends SagaState> implements AutoCloseable {

  private static final String THREAD_NAME_PREFIX = "saga-timeout-";

  private static final Logger LOG = LoggerFactory.getLogger(SagaTimeoutRunner.class);

  /** Longest wait between retries of a failing poll, unless the poll interval itself is longer. */
  private static final Duration MAX_FAILURE_BACKOFF = Duration.ofSeconds(60);

  /**
   * How many polls in a row may pass a saga over because a step of it is in flight before the claim
   * waits for that step instead of asking once.
   */
  static final int DEFERRALS_BEFORE_WAITING = 3;

  /** How long a claim waits for a step in flight once it waits at all. */
  static final Duration DEFAULT_CLAIM_WAIT = Duration.ofSeconds(5);

  /**
   * How many poll intervals one poll cycle may keep draining full batches before it yields to the
   * schedule (see {@link #pollCycle(Instant)}). After a cycle the runner waits one {@code
   * pollInterval}, so under a sustained backlog it spends at least 10 of every 11 intervals
   * claiming, whatever the interval, and the backlog gauge is sampled at least every 11 intervals
   * plus one batch. The budget is checked between batches, never inside one, so a cycle can overrun
   * it by the batch in progress. Measured on {@link System#nanoTime()}, whatever clock the builder
   * was given, so a fixed or stepping test clock cannot stretch it.
   */
  static final int DRAIN_BUDGET_POLL_INTERVALS = 10;

  /**
   * How often, in consecutive poll cycles that reach their drain budget, the runner logs the
   * saturation at INFO: on the first such cycle and on every tenth after it; DEBUG otherwise.
   */
  private static final int BUDGET_YIELD_LOG_EVERY = 10;

  /**
   * How often, in consecutive poll cycles that postponed claims for want of a slot, the runner logs
   * them at INFO: on the first such cycle and on every tenth after it; DEBUG otherwise.
   */
  private static final int POSTPONED_LOG_EVERY = 10;

  private final SagaDecider<S> decider;
  private final SagaStore sagaStore;
  private final SagaType sagaType;
  private final Duration pollInterval;
  private final int batchSize;
  private final Clock clock;
  private final StreamRuneMetrics metrics;
  private final Duration maxCompensatingDwell;
  private final Duration inboxRetentionMaxAge;

  /**
   * The single-step executor to which the timeout path delegates the claim/compensate/terminalize
   * transitions. Built once from a compensation-only adapter over the bare {@link SagaDecider} (the
   * executor needs a {@code SagaOrchestrator}); {@link #processTimedOutSaga} is a thin load+route
   * adapter over {@link SagaStepExecutor#execute}, keeping only the path-specific {@code
   * maxCompensatingDwell} force-FAULT policy out of band.
   */
  private final SagaStepExecutor<S> executor;

  /**
   * The step lock a claim takes around its read of the row and its claim: the {@link SagaRunner}'s
   * when the builder named the runner, so the claim waits for that runner's steps; otherwise the
   * lock the builder named.
   */
  private final SagaStepLock stepLock;

  /**
   * The {@link SagaRunner} the builder named ({@link Builder#sagaRunner}), or {@code null} when it
   * named a lock ({@link Builder#stepLock}). A claim that waited its bound for a step of this
   * runner still in flight reads the runner's forward fence at that moment: on, the claim is made
   * underneath the step; off, it is not.
   */
  private final SagaRunner<?> boundRunner;

  private final Duration claimWait;

  /**
   * The slots of the {@link SagaRunner} the builder named, which this runner's claims share with
   * that runner's steps ({@link SagaSlots}); {@code null} for a runner built with {@link
   * Builder#stepLock}, which acts on one saga at a time.
   */
  private final SagaSlots slots;

  /** Runs the sagas of a query as one page, keyed by saga id. */
  private final KeyedPageExecutor claimPages;

  /**
   * The threads acting on a saga at this moment for a poll of the poll thread, each with what holds
   * its interrupt back while the saga is claimed and compensated.
   */
  private final Map<Thread, InterruptDeferral> claimThreads = new ConcurrentHashMap<>();

  /** The same for a {@link #pollOnce()} a caller runs. */
  private final Map<Thread, InterruptDeferral> claimThreadsOfCallers = new ConcurrentHashMap<>();

  /** How often {@link #close()} was called: a caller's poll ends when it changes. */
  private final AtomicInteger closes = new AtomicInteger();

  /** {@link #DRAIN_BUDGET_POLL_INTERVALS} poll intervals in nanoseconds, saturated. */
  private final long drainBudgetNanos;

  /** The monotonic time the drain budget is measured on: System::nanoTime, or a test's ticker. */
  private final LongSupplier drainTicker;

  /** Consecutive poll cycles that ended on the drain budget; reset by one that ended otherwise. */
  private final AtomicInteger budgetYieldStreak = new AtomicInteger();

  /** Consecutive poll cycles that postponed a claim; reset by one that postponed none. */
  private final AtomicInteger postponedStreak = new AtomicInteger();

  /**
   * The lease this runner follows: the {@link SagaRunner}'s when the builder named the runner,
   * otherwise none ({@link SubscriptionLease#ungated()}). The runner claims only while a
   * subscription of this process anchors the lease and leads; it never acquires or resigns it.
   */
  private final SubscriptionLease lease;

  /** Whether this runner may act on a poll, and its lines for a lease no subscription anchored. */
  private final LeaseFollower follower;

  /**
   * The sagas whose claim the last polls passed over because a step was in flight, with the number
   * of polls in a row. An entry is removed when the saga's claim gets the lock and when the saga
   * leaves the selection (its step wrote a terminal status, or the row is gone), so the map holds
   * only sagas that are past their deadline and in a step at this moment.
   */
  private final Map<SagaId, Integer> deferredClaims = new ConcurrentHashMap<>();

  /**
   * The sagas past their deadline whose state this release cannot read; the polls read past them.
   */
  private final UnreadableSagas unreadable;

  /** What {@link #claimsDeferredPastTheWait()} answers: written at the end of every poll. */
  private volatile int claimsDeferredPastTheWait;

  private final BackgroundLoop loop;

  /** Whether a close has logged that this process leads; one line per start, whoever closes. */
  private final AtomicBoolean closeWhileLeadingLogged = new AtomicBoolean();

  private final StreamRuneTracing tracing;

  /** Whether {@link #tracing} records the saga area, read once. */
  private final boolean traced;

  /** How long {@link #close()} waits for the poll thread. */
  private volatile Duration stopTimeout;

  /** Whether the builder named the stop timeout, which no deployment default then replaces. */
  private final boolean stopTimeoutNamed;

  private SagaTimeoutRunner(
      SagaDecider<S> decider,
      SagaStore sagaStore,
      CommandBus commandBus,
      SagaType sagaType,
      Duration pollInterval,
      int batchSize,
      Clock clock,
      StreamRuneMetrics metrics,
      Duration maxCompensatingDwell,
      Duration inboxRetentionMaxAge,
      SagaStepLock stepLock,
      SagaRunner<?> boundRunner,
      Duration claimWait,
      Duration anchorGrace,
      StreamRuneTracing tracing,
      Duration stopTimeout,
      boolean stopTimeoutNamed,
      LongSupplier drainTicker) {
    this.stopTimeout = stopTimeout;
    this.stopTimeoutNamed = stopTimeoutNamed;
    this.tracing = GuardedTracing.of(tracing, metrics);
    this.traced = this.tracing.enabled(TracingArea.SAGA);
    this.stepLock = stepLock;
    this.boundRunner = boundRunner;
    this.claimWait = claimWait;
    this.slots = boundRunner != null ? boundRunner.slots() : null;
    this.claimPages =
        new KeyedPageExecutor(THREAD_NAME_PREFIX + sagaType.value() + "-claim-", this.tracing);
    this.drainTicker = drainTicker;
    this.drainBudgetNanos = drainBudgetNanos(pollInterval);
    this.lease = boundRunner != null ? boundRunner.lease() : SubscriptionLease.ungated();
    this.follower =
        new LeaseFollower(
            lease,
            LOG,
            "timeout runner",
            sagaType.value(),
            "deadlines are claimed",
            anchorGrace,
            System::nanoTime);
    this.decider = decider;
    this.sagaStore = sagaStore;
    this.sagaType = sagaType;
    this.pollInterval = pollInterval;
    this.batchSize = batchSize;
    this.unreadable = new UnreadableSagas(sagaType, "their deadlines are not enforced", batchSize);
    this.clock = clock;
    this.metrics = GuardedMetrics.of(metrics, "SagaTimeoutRunner[" + sagaType.value() + "]");
    this.maxCompensatingDwell = maxCompensatingDwell;
    // zero/negative means inbox pruning is disabled (keys never swept), so the key-age
    // guard is inert — same as when the window is unknown (null).
    this.inboxRetentionMaxAge =
        inboxRetentionMaxAge == null
                || inboxRetentionMaxAge.isZero()
                || inboxRetentionMaxAge.isNegative()
            ? null
            : inboxRetentionMaxAge;
    this.executor =
        new SagaStepExecutor<>(
            SagaDeciderAdapter.compensationOnly(decider),
            sagaType,
            sagaStore,
            commandBus,
            metrics,
            inboxRetentionMaxAge,
            clock,
            this.tracing);
    Duration maxBackoff =
        pollInterval.compareTo(MAX_FAILURE_BACKOFF) > 0 ? pollInterval : MAX_FAILURE_BACKOFF;
    String threadName = THREAD_NAME_PREFIX + sagaType.value();
    this.loop =
        new BackgroundLoop(
            "SagaTimeoutRunner",
            threadName,
            "SagaTimeoutRunner poll thread did not stop",
            this::stopTimeout,
            // A failed poll is retried after a capped exponential backoff, never immediately: a
            // store that is down costs a handful of attempts a minute instead of a core.
            goesOn ->
                new ResilientPollLoop(
                    threadName, goesOn, () -> pollInterval, pollInterval, maxBackoff),
            new Polling());
  }

  /** What the poll thread does: poll cycles, whose claims run on threads of their own. */
  private final class Polling implements BackgroundLoop.Work {

    @Override
    public void round(BackgroundLoop.Run run) {
      poll(new Poll(run, () -> false, claimThreads));
    }

    @Override
    public Map<Thread, InterruptDeferral> helpers() {
      return claimThreads;
    }
  }

  /**
   * One poll, handed to every thread that works for it.
   *
   * @param run what tells the poll to stop: the run of the poll thread, or that of a caller of
   *     {@link #pollOnce()}, which only the caller's interrupt stops
   * @param closed whether a {@link #close()} has come since a caller's poll began, which that run
   *     does not know; the poll thread's own run knows its stop
   * @param claimThreads where a thread is registered while it acts on a saga for the poll
   */
  private record Poll(
      BackgroundLoop.Run run, BooleanSupplier closed, Map<Thread, InterruptDeferral> claimThreads) {

    /**
     * Whether the poll is to stop, or the calling thread, which may be a worker, is interrupted.
     */
    boolean stopRequested() {
      return run.stopRequested() || closed.getAsBoolean() || Thread.currentThread().isInterrupted();
    }
  }

  /**
   * What tells the thread that acts on one saga to stop, and holds its interrupt back meanwhile.
   *
   * @param poll the poll the thread works for
   * @param interrupts what a {@link #close()} interrupts the thread through
   */
  private record ClaimStop(Poll poll, InterruptDeferral interrupts) {

    /** Whether to stop, also while the interrupt is held back. */
    boolean requested() {
      return interrupts.stopRequested() || poll.stopRequested();
    }
  }

  /**
   * Starts polling on a virtual thread. Not idempotent — call exactly once, or after a preceding
   * {@link #close()}.
   *
   * <p>After a close() from inside a compensation command, the new thread begins its first poll
   * once the old one has ended. A start() that meets a close() from another thread which waits for
   * that command waits for that close() first.
   *
   * @throws IllegalStateException if already started, also while a close() waits for the poll
   *     thread, or if called from inside a compensation command of the runner while another thread
   *     closes it
   */
  public void start() {
    loop.refuseIfStarted();
    closeWhileLeadingLogged.set(false);
    follower.started();
    loop.start();
  }

  /**
   * Stops polling: the poll thread starts no further saga, query or batch, and the call waits for
   * it and for the threads acting on a saga to end. A saga that is being claimed or compensated is
   * finished: the interrupt of the stop is held back until its outcome is stored. A thread that
   * still waits for a slot or for a step in flight is interrupted, and claims nothing. {@link
   * #start()} may be called again afterwards — the restartable lifecycle contract (actuator
   * restart, context refresh) of the other background components. Idempotent: a runner that is not
   * started has no poll thread to stop. A DI container's destroy callback, a try-with-resources
   * block or a lifecycle that closes its {@link AutoCloseable} components stops it like them.
   *
   * <p>The wait ends after the {@linkplain Builder#stopTimeout(Duration) stop timeout} (30 seconds
   * by default), or by an interrupt of the closing thread. Both log a WARN: a compensation may
   * still be running, and the runner stays started, alive and not restartable until a later close()
   * finds the poll thread ended. A compensation command that hangs is not broken. The timeout
   * counts from the first close(); a later one waits for what is left of it, but for one second at
   * least.
   *
   * <p>Called from inside a compensation command of the runner, it asks for the stop and returns at
   * once. The runner then reads as stopped, and a close() from another thread waits for that
   * command to return.
   *
   * <p>A {@link #pollOnce()} in progress on another thread is stopped in the same way, before the
   * wait for the poll thread begins; that call is not waited for.
   *
   * <p>A started runner that follows a lease this process holds logs an INFO: while its
   * subscription keeps the lease, no replica claims the deadlines of the saga type.
   */
  @Override
  public void close() {
    // INFO, not WARN: the integration closes the runner in an order, relative to the application's
    // saga subscription, that the application does not control, so on a normal shutdown it usually
    // closes while the subscription still anchors the lease.
    if (loop.isStarted()
        && lease.isGated()
        && lease.isLeadingHere()
        && closeWhileLeadingLogged.compareAndSet(false, true)) {
      LOG.info(
          "The timeout runner of saga type {} stops while this process leads that saga type: no"
              + " replica claims its deadlines until the runner is started again or this process"
              + " stops leading the saga type (its subscription paused or closed)",
          sagaType.value());
    }
    // Before the interrupts, as for the poll thread: a claim that begins now finds the stop, and so
    // does one whose command swallows its interrupt.
    closes.incrementAndGet();
    Thread self = Thread.currentThread();
    claimThreadsOfCallers.forEach(
        (thread, interrupts) -> {
          if (thread != self) {
            // Under the map's lock on the entry, which the claim's end waits for: an interrupt that
            // came later would reach whatever the caller's thread does after its poll.
            claimThreadsOfCallers.computeIfPresent(
                thread,
                (_, registered) -> {
                  if (registered == interrupts) {
                    interrupts.interrupt(thread);
                  }
                  return registered;
                });
          }
        });
    loop.close();
    InterruptDeferral own = claimThreadsOfCallers.get(self);
    if (own != null) {
      own.interrupt(self); // last: where nothing holds it back, it would end the wait
    }
  }

  /**
   * Takes a deployment's stop timeout, unless the builder named one.
   *
   * @return whether the runner took it
   */
  boolean applyStopTimeoutDefault(Duration configured) {
    if (stopTimeoutNamed) {
      return false;
    }
    stopTimeout = configured;
    return true;
  }

  /** How long a close waits for the work in flight. */
  Duration stopTimeout() {
    return stopTimeout;
  }

  /** Lowers the bound on the wait of {@link #close()}; for the tests of this package. */
  void stopJoinTimeoutMs(long millis) {
    this.stopTimeout = Duration.ofMillis(millis);
  }

  /**
   * Whether {@link #start()} has been called and no {@link #close()} has seen the poll thread end
   * since. A close() from inside a compensation command ends this at once. Combined with {@link
   * #isAlive()} this distinguishes a runner that was never started (or was cleanly stopped) from
   * one whose poll thread <em>died</em> — {@code isStarted() && !isAlive()} is the dead-driver
   * signal the saga health check reports DOWN. Mirrors the outbox/DLQ relay liveness surface.
   *
   * @return {@code true} if the runner was started and has not been closed, also when its poll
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
   * Whether the runner's poll thread is alive, also after a {@link #close()} that gave up waiting
   * for it. A started runner whose thread is not alive died unexpectedly: an {@link Error} escaped
   * the poll loop, or something other than close() interrupted it — see {@link #isStarted()}.
   *
   * @return {@code true} if the poll thread is alive
   */
  public boolean isAlive() {
    return loop.isAlive();
  }

  /**
   * Consecutive poll-cycle failures; {@code 0} when the last cycle succeeded, rising while {@code
   * findTimedOut}/processing keeps throwing. A nonzero value means the runner is DEGRADED but still
   * alive. Mirrors {@code OutboxPoller.consecutiveFailures()}.
   *
   * @return the number of poll cycles that failed in a row
   */
  public int consecutiveFailures() {
    return loop.pollLoop().consecutiveFailures();
  }

  /**
   * How many sagas past their deadline the latest poll waited for and still did not claim, because
   * a step of each was in flight in this process for the whole wait. {@code 0} when the latest poll
   * claimed every saga it waited for, or waited for none — always, for a runner built from a {@link
   * SagaRunner} whose forward fence is on: once the wait has passed its poll claims underneath the
   * step. A nonzero value is a deadline that is not being enforced in this process: a forward
   * command of that saga has not returned (or its attempts follow each other without a gap), the
   * claim is not made underneath it, and it is made by the first poll that finds the step ended — a
   * restart of the process ends such a step and frees its lock. The health check reports the runner
   * {@code DEGRADED} while this is nonzero.
   *
   * @return the number of sagas past their deadline that the latest poll waited for and still did
   *     not claim
   */
  public int claimsDeferredPastTheWait() {
    return claimsDeferredPastTheWait;
  }

  /**
   * How many sagas past their deadline this release cannot read, as the latest poll left it: their
   * deadlines are not enforced, and the health check reports the runner {@code DEGRADED}.
   */
  int unreadableSagas() {
    return unreadable.count();
  }

  /**
   * The saga type this runner polls: the name its decider declares, as every saga driver reports it
   * ({@link SagaRunner#sagaType()}, {@link SagaCompensationRetrySweeper#sagaType()}). Its {@link
   * SagaType#value() value} is the value the saga store persists in {@code saga_type}, keys the
   * runner's health component ({@code saga-timeout:<saga type>}) and is the {@code saga.type} tag
   * of its metrics.
   *
   * @return the saga type this runner polls
   */
  public SagaType sagaType() {
    return sagaType;
  }

  /**
   * The state class of the saga this runner claims: its decider's {@code stateType()}.
   * Package-private; read through {@link SagaTypeOwnership}, which refuses two drivers of one saga
   * type name over two state classes.
   */
  Class<S> stateType() {
    return decider.stateType();
  }

  /** The store this runner claims sagas in. Package-private; read by {@link SagaTypeOwnership}. */
  SagaStore sagaStore() {
    return sagaStore;
  }

  /** The class name of this runner's decider, for the refusals of {@link SagaTypeOwnership}. */
  String deciderName() {
    return decider.getClass().getName();
  }

  /**
   * Whether this runner was built with {@code stepLock(...)} rather than {@code sagaRunner(...)}:
   * in a process without a {@link SagaRunner}, such a runner is what drives its saga type ({@link
   * SagaTypeOwnership#requireNoUnclaimedRows}).
   */
  boolean builtWithStepLock() {
    return boundRunner == null;
  }

  /**
   * Runs one poll cycle on the calling thread — what the poll thread of a started runner runs every
   * poll interval: batch after batch of timed-out sagas while each comes back full and made
   * progress ({@link #pollCycle(Instant)}). Each batch computes its timeout cutoff from the
   * injected {@link Clock}: the cutoff is {@code now - timeout}; a {@code STARTED}/{@code RUNNING}
   * saga whose <em>deadline start</em> is before the cutoff has exceeded its timeout — the creation
   * instant, or the instant a replay took the saga out of {@code FAULTED} ({@link
   * org.streamrune.core.saga.LoadedSaga#deadlineFrom()}), so time spent quarantined does not count
   * — while a {@code COMPENSATING} crash-resume episode is re-picked on last-write inactivity — see
   * {@link org.streamrune.core.saga.SagaStore#findTimedOut}. A failure propagates to the caller.
   *
   * <p>A runner built with {@link Builder#sagaRunner} follows that runner's lease: while this
   * process does not lead it — a standby, or a saga subscription that has not taken the lease yet —
   * the call reads nothing and writes nothing, as the poll thread's poll does.
   *
   * <p>For a test that drives the runner on a clock of its own and asserts what one poll claims
   * ({@code SagaFixture.runTimeouts()} in {@code streamrune-test} calls it). A started runner polls
   * on its own thread; a call made beside it is one more poll.
   */
  public void pollOnce() {
    poll(pollOfTheCaller());
  }

  /** A poll on the calling thread, beside the poll thread or without one. */
  private Poll pollOfTheCaller() {
    int closesBefore = closes.get();
    return new Poll(loop.detached(), () -> closes.get() != closesBefore, claimThreadsOfCallers);
  }

  private void poll(Poll poll) {
    if (!follower.mayAct()) {
      // Not leading here: read nothing, write nothing. A new leadership period counts deferrals
      // from zero.
      deferredClaims.clear();
      claimsDeferredPastTheWait = 0;
      unreadable.clear();
      return;
    }
    Duration timeout =
        decider.timeout().orElseThrow(() -> new IllegalStateException("No timeout configured"));
    pollCycle(poll, () -> clock.instant().minus(timeout));
  }

  /**
   * Whether this runner follows a saga runner's lease that no subscription of this process has
   * anchored since its start, past the anchor grace: it claims no deadline here, and the health
   * check reports it {@code DEGRADED}.
   *
   * @return {@code true} if the runner follows a lease that no subscription of this process has
   *     anchored, past the anchor grace
   */
  public boolean leaseUnanchored() {
    return follower.unanchoredPastGrace();
  }

  /**
   * Runs one poll cycle with {@code cutoff} for every batch. Its first batch runs whatever the
   * lease; like every cycle, it goes on to a further query, batch or the page of sagas it waits for
   * only while the process may act. Package-private for testing.
   */
  void pollCycle(Instant cutoff) {
    Objects.requireNonNull(cutoff, "cutoff is required");
    pollCycle(pollOfTheCaller(), () -> cutoff);
  }

  /**
   * One poll cycle: batch after batch ({@link #processBatch}) while the last one came back full —
   * its last query returned as many ids as it asked for — and made progress: it acted on at least
   * one saga it had not seen earlier in the cycle, neither deferred, failed nor postponed for want
   * of a slot. A partial or empty batch ends the cycle, and so does a batch whose sagas were all
   * deferred, failed, postponed for want of a slot or seen already, a {@link #close()} or an
   * interrupt, a poll that has lost the lease (checked before every further query, batch and the
   * waited page), and the {@linkplain #DRAIN_BUDGET_POLL_INTERVALS drain budget}.
   *
   * <p>Each batch asks the clock for its cutoff, because deadlines keep passing while a backlog
   * drains: a saga whose deadline passes during the cycle is claimed in the cycle, as the next poll
   * would claim it. The sagas the cycle has read stay seen for the rest of it: a saga deferred,
   * failed or resumed in one batch is read past in the next instead of being tried twice in one
   * cycle. The sagas the cycle has to wait for are tried last, after its last batch, as one page.
   */
  private void pollCycle(Poll poll, Supplier<Instant> cutoffs) {
    long cycleStart = drainTicker.getAsLong();
    unreadable.beginCycle();
    Set<SagaId> seen = new HashSet<>();
    List<SagaId> toWaitFor = new ArrayList<>();
    // The sagas the previous poll passed over are read past from the first query on.
    int readPast = Math.min(deferredClaims.size(), batchSize);
    int batches = 1;
    // The cutoff of the cycle's latest query: the sagas to wait for are claimed against it.
    Instant lastCutoff = null;
    int postponed = 0;
    boolean budgetReached = false;
    boolean goesOn = true;
    try {
      while (true) {
        lastCutoff = cutoffs.get();
        Batch batch =
            processBatch(poll, lastCutoff, seen, toWaitFor, readPast, batches == 1, cycleStart);
        postponed += batch.postponed();
        if (!batch.full() || batch.acted() == 0) {
          break;
        }
        if (poll.stopRequested() || !follower.mayAct()) {
          goesOn = false;
          break;
        }
        if (drainTicker.getAsLong() - cycleStart >= drainBudgetNanos) {
          budgetReached = true;
          reportDrainBudgetReached(batches);
          break;
        }
        readPast = Math.min(batch.passedOver(), batchSize);
        batches++;
      }
    } finally {
      if (!budgetReached) {
        budgetYieldStreak.set(0);
      }
    }
    // A saga this cycle did not read is not a forward saga past its deadline within the poll's
    // reach: forget how often its claim was passed over.
    deferredClaims.keySet().retainAll(seen);
    if (goesOn && !poll.stopRequested()) {
      unreadable.endCycle();
    }
    if (!goesOn || toWaitFor.isEmpty() || poll.stopRequested() || !follower.mayAct()) {
      claimsDeferredPastTheWait = 0;
      reportPostponed(postponed);
      return;
    }
    // The sagas to wait for run as one page: at a limit above 1 their bounded waits overlap
    // instead of adding up.
    PageCounts waited = claimPage(poll, toWaitFor, new AtomicBoolean(), lastCutoff);
    claimsDeferredPastTheWait = waited.deferred();
    reportPostponed(postponed + waited.postponed());
  }

  /**
   * Logs the claims a cycle postponed because no slot of the runner freed within their claim wait:
   * at INFO on the first cycle of a streak of such cycles and on every {@value
   * #POSTPONED_LOG_EVERY}th, DEBUG otherwise, so a runner whose every slot stays held — at a limit
   * of 1, a single step that does not return — is visible in the logs before its sagas are waited
   * for. A cycle that postponed nothing ends the streak.
   */
  private void reportPostponed(int postponed) {
    if (postponed == 0) {
      postponedStreak.set(0);
      return;
    }
    int streak = postponedStreak.incrementAndGet();
    if (streak == 1 || streak % POSTPONED_LOG_EVERY == 0) {
      LOG.info(
          "{} deadline claim(s) of saga type {} were postponed to the next poll: every slot of the"
              + " runner stayed held for the claim wait of {} ({} consecutive poll cycle(s)). Steps"
              + " that do not return hold the slots; look at the command bus and the aggregates"
              + " the sagas dispatch to",
          postponed,
          sagaType.value(),
          claimWait,
          streak);
    } else {
      LOG.debug(
          "{} deadline claim(s) of saga type {} were postponed to the next poll ({} consecutive"
              + " poll cycles)",
          postponed,
          sagaType.value(),
          streak);
    }
  }

  /**
   * Logs a cycle that drained full batches until its budget: at INFO on the first of a streak of
   * such cycles and on every {@value #BUDGET_YIELD_LOG_EVERY}th, so a runner that cannot keep up
   * with the deadlines passing is visible in the logs as well as in {@code
   * streamrune.saga.timed_out_backlog}.
   */
  private void reportDrainBudgetReached(int batches) {
    int streak = budgetYieldStreak.incrementAndGet();
    if (streak == 1 || streak % BUDGET_YIELD_LOG_EVERY == 0) {
      LOG.info(
          "The timeout runner of saga type {} is draining a backlog at its full rate: {}"
              + " consecutive poll cycle(s) reached the drain budget of {} poll intervals ({} full"
              + " batches this cycle); the timed-out backlog gauge is sampled once per cycle",
          sagaType.value(),
          streak,
          DRAIN_BUDGET_POLL_INTERVALS,
          batches);
    } else {
      LOG.debug(
          "The timeout runner of saga type {} drained {} full batches and reached its drain budget"
              + " ({} consecutive cycles); yielding to the schedule",
          sagaType.value(),
          batches,
          streak);
    }
  }

  /**
   * What one batch came to.
   *
   * @param full whether the batch's last query returned as many ids as it asked for
   * @param acted the sagas of the batch the runner acted on: not seen earlier in the cycle, and
   *     neither deferred, failed nor postponed
   * @param passedOver the sagas the batch read and did not count against {@code batchSize}: those
   *     whose claim was deferred, those to wait for, and those seen earlier in the cycle
   * @param postponed the claims of the batch postponed to the next poll because no slot freed
   *     within their claim wait
   */
  private record Batch(boolean full, int acted, int passedOver, int postponed) {}

  /**
   * Processes one batch of timed-out sagas.
   *
   * <p>A saga whose claim is deferred ({@link #claimAtTheDeadline}) takes no slot of the batch, and
   * nor does a saga the cycle has seen in an earlier batch. The batch asks {@link
   * SagaStore#findTimedOut} for {@code batchSize} ids and two more for each saga it expects to read
   * past — for the first batch of a cycle the sagas the previous poll passed over, for a later one
   * the sagas the batch before it passed over. Such a saga is a forward row (or a re-pick a resume
   * left as it was), and the store gives each population half of what is asked for when both are
   * backlogged, so two more ids per saga give its population the slot that saga holds and leave
   * both populations the share {@code batchSize} gives them. Every id read is handled. When a query
   * comes back full and the batch has passed over more sagas than it counted, it asks again with
   * the larger number and handles the ids it has not seen; each further query needs sagas newly
   * passed over, and the number counted stops at {@code batchSize}, so no query asks for more than
   * three times {@code batchSize} ids and two more for each unreadable saga.
   *
   * <p>A saga whose state this release cannot read takes no slot either ({@link UnreadableSagas}):
   * the batch reads past the ones it knows, and asks again, for two ids more each, when it found
   * new ones. Such a query can return more readable sagas than a batch holds; they run page by
   * page, and between two pages the batch ends as a cycle does between two batches.
   *
   * <p>The new sagas of each query run as one page ({@link #claimPage}): in parallel, up to the
   * {@link SagaRunner}'s budgeted steps, each holding one of its slots. The read-past accounting is
   * made once the page has ended.
   *
   * <p>A saga the poll has to wait for ({@value #DEFERRALS_BEFORE_WAITING} polls in a row passed it
   * over) is counted as passed over when it is read and tried after every other saga of the cycle,
   * so its wait delays no other claim. Nothing here starves it: it stays selected, by its deadline
   * start, and is tried on every poll.
   *
   * @param poll the poll the batch belongs to
   * @param seen the sagas read earlier in the cycle; this batch adds the ones it reads
   * @param toWaitFor the sagas to wait for; this batch adds the ones it finds
   * @param readPast how many sagas the first query expects to read past
   * @param firstOfCycle whether the batch samples the timed-out backlog gauge
   * @param cycleStart when the cycle started, on the drain ticker
   */
  private Batch processBatch(
      Poll poll,
      Instant cutoff,
      Set<SagaId> seen,
      List<SagaId> toWaitFor,
      int readPast,
      boolean firstOfCycle,
      long cycleStart) {
    Set<SagaId> readThisBatch = new HashSet<>();
    int passedOver = 0;
    int acted = 0;
    int postponed = 0;
    // Set once a claim of the batch has waited its whole claim wait for a slot: every slot stayed
    // held meanwhile, so the batch's later claims ask once instead of each waiting as long.
    AtomicBoolean slotsStayedHeld = new AtomicBoolean();
    boolean sample = firstOfCycle;
    while (true) {
      int pageSize = batchSize + 2 * readPast;
      int limit = pageSize + 2 * unreadable.count();
      int unreadableFound = unreadable.foundThisCycle();
      List<SagaId> timedOut = sagaStore.findTimedOut(sagaType, cutoff, limit);
      if (sample) {
        sample = false;
        // Sample the timed-out backlog gauge once per cycle so a stalled-but-alive runner (or a
        // growing timeout backlog) is visible on the metrics endpoint, not only in logs. This is
        // the number of sagas the cycle's first query picked up — forward timeouts plus
        // COMPENSATING re-picks. Decoupled from processing: a metric failure never aborts the
        // batch.
        if (metrics != StreamRuneMetrics.NOOP) {
          metrics.recordSagaTimedOutBacklog(sagaType.value(), timedOut.size());
        }
      }
      List<SagaId> toClaim = new ArrayList<>();
      for (SagaId sagaId : timedOut) {
        if (!readThisBatch.add(sagaId)) {
          continue; // read by an earlier query of this batch, and counted there
        }
        if (unreadable.readPast(sagaId)) {
          continue; // the query asked for one row more because of it
        }
        if (!seen.add(sagaId)) {
          passedOver++; // read in an earlier batch of the cycle
        } else if (deferredClaims.getOrDefault(sagaId, 0) >= DEFERRALS_BEFORE_WAITING) {
          toWaitFor.add(sagaId);
          passedOver++;
        } else {
          toClaim.add(sagaId);
        }
      }
      PageCounts page = PageCounts.NONE;
      for (int from = 0; from < toClaim.size(); from += pageSize) {
        if (from > 0) {
          // Only a query that asked for more because of unreadable sagas returns a second page.
          if (poll.stopRequested() || !follower.mayAct() || !unreadable.maySearchOn()) {
            return new Batch(false, acted, passedOver, postponed);
          }
          // A page of which every claim failed or found no slot ends the batch: the store, the key
          // store or the slots are the reason, and the next page would meet it too.
          if (page.acted() + page.deferred() + page.unreadable() == 0
              || drainTicker.getAsLong() - cycleStart >= drainBudgetNanos) {
            return new Batch(true, acted, passedOver, postponed);
          }
        }
        page =
            claimPage(
                poll,
                toClaim.subList(from, Math.min(from + pageSize, toClaim.size())),
                slotsStayedHeld,
                cutoff);
        passedOver += page.deferred();
        acted += page.acted();
        postponed += page.postponed();
      }
      boolean behindUnreadable =
          unreadable.foundThisCycle() > unreadableFound && unreadable.maySearchOn();
      if (timedOut.size() < limit
          || (!behindUnreadable && (passedOver <= readPast || readPast == batchSize))) {
        // nothing more is selected, or every saga passed over was read past, or the bound
        return new Batch(timedOut.size() >= limit, acted, passedOver, postponed);
      }
      if (poll.stopRequested() || !follower.mayAct()) {
        return new Batch(false, acted, passedOver, postponed);
      }
      readPast = Math.max(readPast, Math.min(passedOver, batchSize));
    }
  }

  /**
   * What a page of sagas came to: how many the runner acted on, how many it deferred, how many it
   * postponed to the next poll for want of a slot, and how many this release cannot read.
   */
  private record PageCounts(int acted, int deferred, int postponed, int unreadable) {
    static final PageCounts NONE = new PageCounts(0, 0, 0, 0);
  }

  /**
   * Runs {@code sagaIds}, which are distinct, as one page: in parallel up to the bound runner's
   * budgeted steps, each saga on a worker that holds one of the runner's slots while it acts on the
   * saga ({@link #actInASlot}); serially on the calling thread for a runner built with {@link
   * Builder#stepLock}, or when the limit is 1. A saga that fails is logged and does not stop the
   * others; an {@link Error} ends the page and is thrown. A page cut short by an interrupt of the
   * calling thread returns what ran and leaves the thread's interrupt status set.
   *
   * @param poll the poll the page belongs to, which every worker asks whether to stop
   * @param slotsStayedHeld set by the first claim that waited its whole claim wait for a slot and
   *     got none; read by the later claims of a saga not waited for, which then ask once
   * @param cutoff the cutoff of the query that selected the page's sagas: a forward row whose
   *     deadline start is not before it is left alone ({@link #deadlineRestartedSinceSelection})
   */
  private PageCounts claimPage(
      Poll poll, List<SagaId> sagaIds, AtomicBoolean slotsStayedHeld, Instant cutoff) {
    if (sagaIds.isEmpty()) {
      return PageCounts.NONE;
    }
    Map<SagaId, ClaimOutcome> outcomes = new ConcurrentHashMap<>();
    int parallelism = slots == null ? 1 : slots.currentLimit();
    PageResult result =
        claimPages.run(
            sagaIds,
            Function.identity(),
            parallelism,
            sagaId -> outcomes.put(sagaId, actInASlot(poll, sagaId, slotsStayedHeld, cutoff)),
            NEVER_STOPS,
            PageObserver.NONE);
    if (result.failure() instanceof Error error) {
      throw error;
    }
    if (result.failure() != null && !result.interrupted()) {
      result.rethrow(); // a worker that ended without running its sagas: the poll fails
    }
    int acted = 0;
    int deferred = 0;
    int postponed = 0;
    int cannotBeRead = 0;
    for (ClaimOutcome outcome : outcomes.values()) {
      switch (outcome) {
        case ACTED -> acted++;
        case DEFERRED -> deferred++;
        case POSTPONED -> postponed++; // neither progress nor a saga passed over
        case UNREADABLE -> cannotBeRead++;
        case FAILED, NOT_RUN -> {
          // neither progress nor a saga passed over
        }
      }
    }
    return new PageCounts(acted, deferred, postponed, cannotBeRead);
  }

  /** A page never stops on the failure of a saga: each saga's failure is its own. */
  private static final PageStopRule NEVER_STOPS = (failure, failuresInPage) -> false;

  /** What acting on one saga came to. */
  enum ClaimOutcome {
    /** The runner claimed, resumed or skipped the saga (its row was halted or gone). */
    ACTED,
    /** The claim was deferred: a step of the saga is in flight in this process. */
    DEFERRED,
    /** Processing the saga failed; logged. */
    FAILED,
    /** This release cannot read the saga's state; nothing was written ({@link UnreadableSagas}). */
    UNREADABLE,
    /**
     * The claim had no slot and was not made: no slot freed within its wait (or, once a claim of
     * the batch had waited in vain, at its single ask), or, for a saga the poll waited for, its
     * step had ended by then. Nothing was written; the next poll tries again.
     */
    POSTPONED,
    /** The runner stopped before it acted on the saga. */
    NOT_RUN
  }

  /**
   * Acts on one saga while holding one of the bound runner's slots: the slot first, then, inside,
   * the saga's step lock — never the other way round, so a claim never waits for a slot while it
   * holds a step lock. A runner built with {@link Builder#stepLock} has no slots and acts at once.
   * The thread is registered for {@link #close()} to interrupt while it runs; the interrupt ends
   * its wait for the slot and for the step lock and the first read of the saga, and is held back
   * over the rest ({@link #timeOutOne}).
   *
   * <p>A claim whose saga has a step in flight at that moment, and that would ask for the step lock
   * once, is passed over at once, without a slot, and nothing is read for it.
   *
   * <p>Every other claim of a saga not waited for waits for its slot in arrival order for at most
   * the claim wait. When none frees it is postponed to the next poll, with nothing read and nothing
   * written, and it marks {@code slotsStayedHeld}: every slot stayed held for a whole claim wait,
   * so the later claims of the batch ask for a slot once, without waiting, and are postponed at
   * once when none is free. While every slot stays held a batch therefore costs about one claim
   * wait, not one per saga. A claim of a saga not waited for is never made without a slot.
   *
   * <p>A saga the poll has to wait for ({@value #DEFERRALS_BEFORE_WAITING} polls in a row passed it
   * over) has one claim wait for its slot and its step lock together: it waits for a slot for at
   * most the claim wait, whatever {@code slotsStayedHeld} says, and for the step lock for what is
   * left of it. When no slot frees within the claim wait the claim goes on without a slot only if a
   * step of that saga is still in flight ({@link #claimAtTheDeadline}, {@link #timeOut}): then it
   * is claimed underneath the step (forward fence on) or deferred past the wait (fence off), or, as
   * a compensating re-pick, resumed, and a step that does not return delays its saga's deadline by
   * a bounded time even while every slot is held. A claim that acts without a slot exceeds the
   * runner's budgeted steps by one while it runs. If the saga's step has ended by then, the claim
   * is postponed like any other: nothing is left to wait for, and the saga competes for a slot from
   * the next poll on.
   */
  private ClaimOutcome actInASlot(
      Poll poll, SagaId sagaId, AtomicBoolean slotsStayedHeld, Instant cutoff) {
    Thread self = Thread.currentThread();
    var stop = new ClaimStop(poll, poll.run().interruptsOfTheCaller());
    poll.claimThreads().put(self, stop.interrupts());
    try {
      // After the registration: a close() that set the stop before it interrupted the registered
      // threads is seen here, and one that set it later interrupts this thread.
      if (poll.stopRequested()) {
        return ClaimOutcome.NOT_RUN;
      }
      long claimDeadline = System.nanoTime() + claimWait.toNanos();
      if (slots == null) {
        return timeOutOne(stop, sagaId, claimDeadline, false, cutoff);
      }
      boolean waitsForTheStep = deferredClaims.getOrDefault(sagaId, 0) >= DEFERRALS_BEFORE_WAITING;
      if (!waitsForTheStep && stepLock.heldNow(sagaType, sagaId)) {
        // A step of the saga holds its lock: the claim, which would ask for the lock once, is
        // passed over now, before it takes a slot that a step could use — and without waiting for
        // a slot that the step in flight may hold itself.
        claimDeferred(sagaId, Duration.ZERO);
        return ClaimOutcome.DEFERRED;
      }
      Duration slotWait = waitsForTheStep || !slotsStayedHeld.get() ? claimWait : Duration.ZERO;
      SagaSlots.Slot slot;
      try {
        slot = slots.tryAcquire(slotWait);
      } catch (InterruptedException _) {
        self.interrupt();
        return ClaimOutcome.NOT_RUN;
      }
      if (slot == null && !waitsForTheStep) {
        // Every slot stayed held — for the whole claim wait, or at the single ask of a batch in
        // which a claim already waited that long in vain. The claim is not made without a slot:
        // the next poll tries again.
        slotsStayedHeld.set(true);
        LOG.debug(
            "No slot of the runner was free within {} for the timeout claim of saga {}; it is tried"
                + " again on the next poll",
            slotWait,
            LogSanitizer.sanitizeForLog(sagaId.value()));
        return ClaimOutcome.POSTPONED;
      }
      if (slot == null) {
        if (!stepLock.heldNow(sagaType, sagaId)) {
          // The step this claim waited for has ended: nothing justifies a claim without a slot,
          // and the row is not read outside the slots.
          deferredClaims.remove(sagaId);
          LOG.debug(
              "The step of saga {} has ended, and no slot of the runner freed within the claim"
                  + " wait; its timeout claim is tried again on the next poll",
              LogSanitizer.sanitizeForLog(sagaId.value()));
          return ClaimOutcome.POSTPONED;
        }
        return timeOutOne(stop, sagaId, claimDeadline, true, cutoff);
      }
      try (slot) {
        return timeOutOne(stop, sagaId, claimDeadline, false, cutoff);
      }
    } finally {
      poll.claimThreads().remove(self);
    }
  }

  /**
   * Loads and processes a single timed-out saga; {@code true} when its claim was deferred. See
   * {@link #timeOutOne}. Package-private for testing — tests call this directly to exercise the
   * halted-guard branch without relying on store filtering.
   *
   * @return {@code true} when the saga's claim was deferred because a step of it is in flight in
   *     this process: nothing was written, and the saga holds no slot of the batch
   */
  boolean processTimedOutSaga(SagaId sagaId) {
    Poll poll = pollOfTheCaller();
    var stop = new ClaimStop(poll, poll.run().interruptsOfTheCaller());
    return timeOutOne(stop, sagaId, System.nanoTime() + claimWait.toNanos(), false, null)
        == ClaimOutcome.DEFERRED;
  }

  /**
   * Loads and processes a single timed-out saga as a thin load+route adapter over {@link
   * SagaStepExecutor#execute}. Short-circuits if the saga is already halted (= terminal or {@link
   * SagaStatus#FAULTED}) — a defensive guard the executor's {@code ClaimTimeout} case relies on:
   * that case checks only {@code loaded.isEmpty()}, and {@code SagaStore#update} does NOT
   * terminal-guard {@code FAULTED}, so routing a halted row would CAS it back to {@code
   * COMPENSATING} and dispatch compensation for a quarantined/terminal saga. Otherwise routes by
   * status:
   *
   * <ul>
   *   <li>An already-{@link SagaStatus#COMPENSATING} row → {@link SagaTrigger.ResumeCompensation}:
   *       re-drives the claimed episode at its current version (no re-claim). {@code
   *       catchPoison=true} inside the executor is correct here — the timeout path has no
   *       triggering event, so a throwing {@code compensate()} is CAS-FAULTed, never dead-lettered.
   *       After the resume, this adapter keeps the path-specific {@code maxCompensatingDwell}
   *       force-FAULT via {@link #faultPastDwell}.
   *   <li>A not-yet-{@code COMPENSATING} row → {@link #claimAtTheDeadline}: with the saga's step
   *       lock held, the row is read again and {@link SagaTrigger.ClaimTimeout} CAS-claims it to
   *       {@code COMPENSATING} at that version before any dispatch, then compensates from the claim
   *       version. A lost claim dispatches nothing (no orphaned compensation); while a step of the
   *       saga is in flight in this process the claim is not made, until a poll's bounded wait has
   *       passed with the forward fence on.
   * </ul>
   *
   * <p>A failure is caught and logged here, so one failing saga never stops the others of its page.
   *
   * <p>The interrupt of a stop is held back after the first read until the last write, the wait for
   * the step lock excepted: it would break the compensation command it meets, on a virtual thread
   * the database call as well, and leave the saga {@code COMPENSATING}. A stop that comes before
   * the saga is claimed or resumed leaves it as it is.
   *
   * @param stop what tells this thread to stop
   * @param claimDeadline the {@link System#nanoTime()} at which the claim wait of a saga the poll
   *     has to wait for ends; what is left of it bounds the wait for the step lock
   * @param slotless whether the claim holds no slot: a saga the poll waited for, for which no slot
   *     freed within the claim wait; it acts only while a step of the saga is in flight
   */
  private ClaimOutcome timeOutOne(
      ClaimStop stop, SagaId sagaId, long claimDeadline, boolean slotless, Instant cutoff) {
    if (stop.requested()) {
      return ClaimOutcome.NOT_RUN;
    }
    try {
      // Type-scoped load so a row owned by a different saga type (a cross-type SagaId collision)
      // reads as "no saga for this type" — never deserialized, routed, or compensated from —
      // rather than relying on the downstream CAS to 0-row after dispatch.
      Optional<LoadedSaga<S>> selected;
      try {
        selected = sagaStore.load(sagaId, sagaType, decider.stateType());
      } catch (SagaStateSerializationException failure) {
        if (unreadable.remember(sagaId, failure)) {
          return ClaimOutcome.UNREADABLE;
        }
        throw failure;
      } catch (RuntimeException e) {
        if (stop.requested()) {
          return ClaimOutcome.NOT_RUN; // the stop cut the read short; nothing is claimed
        }
        throw e;
      }
      stop.interrupts().defer();
      if (stop.requested()) {
        return ClaimOutcome.NOT_RUN;
      }
      unreadable.forget(sagaId);
      // HALTED GUARD: skip terminal | FAULTED before routing. The executor's ClaimTimeout case
      // guards only isEmpty(), and update() does not terminal-guard FAULTED, so a halted row
      // routed there would be CAS'd back to COMPENSATING and re-compensated.
      if (selected.isEmpty()
          || selected.get().status().isHalted()
          || deadlineRestartedSinceSelection(sagaId, selected.get(), cutoff)) {
        return ClaimOutcome.ACTED;
      }
      return timeOut(stop, sagaId, selected.get(), claimDeadline, slotless, cutoff);
    } catch (Exception e) {
      LOG.warn(
          "Failed to process timed-out saga: {}", LogSanitizer.sanitizeForLog(sagaId.value()), e);
      return ClaimOutcome.FAILED;
    } finally {
      stop.interrupts().resume();
    }
  }

  /**
   * Times out {@code sagaId}, which {@code selected} shows to be live: resumes its episode when it
   * is compensating, claims it at its deadline otherwise.
   *
   * <p>A compensating row is a re-pick: it has no forward claim to wait for, so the polls that
   * passed it over (while a step of it held its lock) are forgotten here, and it competes for a
   * slot like any claim from the next poll on. Without a slot it is resumed only while a step of
   * the saga holds the saga's lock at that moment — a resume step that does not return — and is
   * postponed otherwise.
   */
  private ClaimOutcome timeOut(
      ClaimStop stop,
      SagaId sagaId,
      LoadedSaga<S> selected,
      long claimDeadline,
      boolean slotless,
      Instant cutoff) {
    SagaTimeoutException cause =
        new SagaTimeoutException(sagaId, decider.timeout().orElse(Duration.ZERO));
    if (selected.status() == SagaStatus.COMPENSATING) {
      if (stop.requested()) {
        return ClaimOutcome.NOT_RUN;
      }
      int passedOver = deferredClaims.getOrDefault(sagaId, 0);
      deferredClaims.remove(sagaId);
      if (slotless) {
        if (!stepLock.heldNow(sagaType, sagaId)) {
          LOG.debug(
              "No slot of the runner freed within the claim wait for the resume of saga {}, and no"
                  + " step of it is in flight; it is tried again on the next poll",
              LogSanitizer.sanitizeForLog(sagaId.value()));
          return ClaimOutcome.POSTPONED;
        }
        logWithoutASlot(sagaId, passedOver, "its compensation is resumed");
      }
      TraceScope scope = startTimeoutSpan(sagaId);
      try {
        resumeClaimedEpisode(sagaId, selected, cause);
        scope.recordSuccess();
      } catch (Throwable t) {
        scope.recordError(t);
        throw t;
      } finally {
        scope.close();
      }
      return ClaimOutcome.ACTED;
    }
    return claimAtTheDeadline(stop, sagaId, cause, claimDeadline, slotless, cutoff);
  }

  /**
   * Logs at INFO a claim of a saga the poll waited for that acts without a slot: no slot freed
   * within its claim wait, and a step of the saga is in flight at this moment.
   */
  private void logWithoutASlot(SagaId sagaId, int passedOver, String what) {
    LOG.info(
        "Saga {} is past its deadline and a step of it is in flight in this process, as on the {}"
            + " polls that passed it over; no slot of its runner freed within the claim wait of {},"
            + " so its claim goes on without a slot ({}) and exceeds the runner's budgeted steps by"
            + " one while it runs",
        LogSanitizer.sanitizeForLog(sagaId.value()),
        passedOver,
        claimWait,
        what);
  }

  /**
   * Starts the span {@code saga/{SagaType}/timeout} of the saga this runner acts on, when the saga
   * area is traced. It starts only once the runner acts: a claim deferred because a step of the
   * saga is in flight writes nothing and starts no span.
   */
  private TraceScope startTimeoutSpan(SagaId sagaId) {
    if (!traced) {
      return TraceScope.NOOP;
    }
    return tracing.start(
        TracingArea.SAGA,
        TraceAttributes.sagaTimeoutSpanName(sagaType),
        SpanKind.INTERNAL,
        SpanAttributes.builder()
            .put(TraceAttributes.SAGA_TYPE, sagaType.value())
            .put(TraceAttributes.SAGA_ID, LogSanitizer.sanitizeForTrace(sagaId.value()))
            .build());
  }

  /**
   * The fresh claim of a saga past its deadline, made with the saga's step lock held around the
   * read of the row and the claim ({@link SagaStepLock}).
   *
   * <p>The lock is asked for once. While a step of the saga is in flight in this process the claim
   * is not made: nothing is read under the lock, nothing is written, and {@link #claimDeferred}
   * counts the poll. Nothing marks the saga as handled — it is selected by its deadline start,
   * which no write here touches — so the next poll comes back to it. From the poll after {@value
   * #DEFERRALS_BEFORE_WAITING} such polls in a row the claim waits for the step, for at most the
   * claim wait and in arrival order: a delivery that arrives while the claim waits goes after it. A
   * step that lasts longer than the wait is not waited out: the claim is made by a poll that finds
   * the lock free, or that sees the step end within its wait — or, when the runner this one was
   * built from fences its forward commands, by the poll whose wait passed, underneath the step
   * ({@link #claimUnderneathTheStep}).
   *
   * <p>With the lock held the row is read again, because the read that routed the saga here is
   * older than the lock: a step may have written since. What the claim then finds:
   *
   * <ul>
   *   <li>a forward row: no step is in flight and none can start before the claim is written, so
   *       the executor's claim at that row's version is refused only by a writer outside this
   *       process. The executor releases the lock right after the claim write and dispatches the
   *       compensation with the lock free;
   *   <li>a row a step has since completed or faulted, or no row: nothing to time out;
   *   <li>a {@code COMPENSATING} row — a step's own claim, or its event write, opened the episode
   *       since the first read: the lock is released and the episode is resumed like a re-pick.
   * </ul>
   *
   * <p>The wait for the step is what is left of the claim wait once the claim had its slot: the
   * slot and the step lock share one claim wait ({@link #actInASlot}). A claim that got no slot
   * within that wait ({@code slotless}) goes on only while the saga's step is in flight: when it
   * gets the lock, the step has ended, so it releases the lock at once, writes nothing, forgets the
   * polls that passed the saga over, and is postponed to the next poll, where it takes a slot like
   * any other claim.
   *
   * @param claimDeadline the {@link System#nanoTime()} at which the claim wait ends
   * @param slotless whether the claim holds no slot
   */
  private ClaimOutcome claimAtTheDeadline(
      ClaimStop stop,
      SagaId sagaId,
      SagaTimeoutException cause,
      long claimDeadline,
      boolean slotless,
      Instant cutoff) {
    int passedOver = deferredClaims.getOrDefault(sagaId, 0);
    boolean waits = passedOver >= DEFERRALS_BEFORE_WAITING;
    Duration wait =
        waits ? Duration.ofNanos(Math.max(0L, claimDeadline - System.nanoTime())) : Duration.ZERO;
    SagaStepLock.Hold claimHold;
    stop.interrupts().resume(); // a stop ends the wait for the step
    try {
      claimHold = stepLock.tryEnterClaim(sagaType, sagaId, wait);
    } catch (SagaStepLockException _) {
      // close() interrupts this thread; its interrupt status is set and the loop ends on it.
      LOG.debug(
          "The timeout claim of saga {} was interrupted while it waited for a step in flight",
          LogSanitizer.sanitizeForLog(sagaId.value()));
      return ClaimOutcome.NOT_RUN;
    }
    stop.interrupts().defer();
    if (stop.requested()) {
      if (claimHold != null) {
        claimHold.close();
      }
      return ClaimOutcome.NOT_RUN;
    }
    if (claimHold == null) {
      if (!waits || boundRunner == null || !boundRunner.forwardFence()) {
        claimDeferred(sagaId, waits ? claimWait : Duration.ZERO);
        return ClaimOutcome.DEFERRED;
      }
      TraceScope scope = startTimeoutSpan(sagaId);
      try {
        claimUnderneathTheStep(sagaId, passedOver, cause, slotless, cutoff);
        scope.recordSuccess();
      } catch (Throwable t) {
        scope.recordError(t);
        throw t;
      } finally {
        scope.close();
      }
      return ClaimOutcome.ACTED;
    }
    if (slotless) {
      // The step this claim waited for has ended: nothing justifies a claim without a slot.
      claimHold.close();
      deferredClaims.remove(sagaId);
      LOG.debug(
          "The step of saga {} has ended, and no slot of the runner freed within the claim wait;"
              + " its timeout claim is tried again on the next poll",
          LogSanitizer.sanitizeForLog(sagaId.value()));
      return ClaimOutcome.POSTPONED;
    }
    // The claim hold is taken: everything from here to its release runs inside the try whose
    // finally releases it, the start of the span included. A hold that outlived this method would
    // keep the saga's step lock with the poll thread for as long as the runner lives.
    TraceScope scope = TraceScope.NOOP;
    try {
      LoadedSaga<S> claimedByAStep;
      try {
        scope = startTimeoutSpan(sagaId);
        deferredClaims.remove(sagaId);
        Optional<LoadedSaga<S>> current = sagaStore.load(sagaId, sagaType, decider.stateType());
        if (current.isEmpty()
            || current.get().status().isHalted()
            || deadlineRestartedSinceSelection(sagaId, current.get(), cutoff)) {
          scope.recordSuccess();
          return ClaimOutcome.ACTED;
        }
        if (current.get().status() != SagaStatus.COMPENSATING) {
          executor.execute(sagaId, current, new SagaTrigger.ClaimTimeout(cause, claimHold));
          scope.recordSuccess();
          return ClaimOutcome.ACTED;
        }
        claimedByAStep = current.get();
      } finally {
        claimHold.close(); // every exit on which the executor did not reach its claim
      }
      resumeClaimedEpisode(sagaId, claimedByAStep, cause);
      scope.recordSuccess();
      return ClaimOutcome.ACTED;
    } catch (Throwable t) {
      scope.recordError(t);
      throw t;
    } finally {
      scope.close();
    }
  }

  /**
   * The claim of a saga whose step is still in flight in this process after the poll waited its
   * bound for it, made when the {@link SagaRunner} this runner was built from fences its forward
   * commands. Each forward command of the step either commits before the claim, and the
   * compensation covers it, or reaches its commit after the claim and is refused there; the step
   * then reads the row the claim wrote and resumes the episode (or stops at a saga that has already
   * finished). Nothing waits for the step after this, so a step that does not return delays the
   * saga's deadline by a bounded time (see the class documentation).
   *
   * <p>No step lock is held: the row is read again — a step may have written since the read that
   * routed the saga here — and routed as a re-pick would be: no row, or a halted row, is left
   * alone; a {@code COMPENSATING} row resumes its episode; a forward row is claimed by the
   * executor's compare-and-swap at the version read, which a write in between makes it lose. The
   * INFO line is written only for that claim, and for a resume made without a slot.
   *
   * @param slotless whether the claim holds no slot: no slot freed within its claim wait
   */
  private void claimUnderneathTheStep(
      SagaId sagaId, int passedOver, SagaTimeoutException cause, boolean slotless, Instant cutoff) {
    deferredClaims.remove(sagaId);
    Optional<LoadedSaga<S>> current = sagaStore.load(sagaId, sagaType, decider.stateType());
    if (current.isEmpty()
        || current.get().status().isHalted()
        || deadlineRestartedSinceSelection(sagaId, current.get(), cutoff)) {
      return;
    }
    if (current.get().status() == SagaStatus.COMPENSATING) {
      if (slotless) {
        logWithoutASlot(sagaId, passedOver, "its compensation is resumed");
      }
      resumeClaimedEpisode(sagaId, current.get(), cause);
      return;
    }
    if (slotless) {
      logWithoutASlot(sagaId, passedOver, "the claim is made underneath the step");
    }
    LOG.info(
        "Saga {} is past its deadline, and a step of it has been in flight in this process for {}"
            + " polls and the bounded wait of {}; the claim is made underneath it: the forward"
            + " fence refuses the step's later forward commands, and the step resumes the"
            + " episode.",
        LogSanitizer.sanitizeForLog(sagaId.value()),
        passedOver,
        claimWait);
    executor.execute(sagaId, current, new SagaTrigger.ClaimTimeout(cause));
  }

  /**
   * Whether {@code row} is a forward row whose deadline start is not before {@code cutoff}, the
   * cutoff of the query that selected it: the poll selected the saga past its deadline, and since
   * then the saga was faulted and a replay took it back to a forward status, which restarts its
   * deadline ({@link LoadedSaga#deadlineFrom()}). Such a row is left alone; the claim
   * compare-and-swap at the version read covers a replay that comes after this read. Each poll
   * cycle hands its own cutoff down with its pages, so cycles that overlap do not share it. Outside
   * a poll cycle ({@link #processTimedOutSaga}) there is no cutoff and nothing is left.
   */
  private boolean deadlineRestartedSinceSelection(
      SagaId sagaId, LoadedSaga<S> row, Instant cutoff) {
    if (cutoff == null
        || row.status() == SagaStatus.COMPENSATING
        || row.deadlineFrom() == null
        || row.deadlineFrom().isBefore(cutoff)) {
      return false;
    }
    LOG.debug(
        "Saga {} was selected past its deadline and its deadline restarted since ({}); it is not"
            + " claimed",
        LogSanitizer.sanitizeForLog(sagaId.value()),
        row.deadlineFrom());
    return true;
  }

  /**
   * A poll passed the saga over: a step of it is in flight in this process, so its claim is not
   * made. Every such poll counts one {@link StreamRuneMetrics#recordSagaTimeoutClaimDeferred}
   * sample. The first polls are expected — a delivery at the deadline, an outage ending in a
   * redelivery — and logged at DEBUG. A poll that waited for the step and still found one in flight
   * — with the forward fence off, or for a runner built with a step lock alone — is logged at WARN
   * on every occurrence: until a poll finds the saga free, its deadline is not enforced in this
   * process. The poll cannot tell one forward command that does not return from attempts that
   * follow each other without a gap long enough for the claim, and says so.
   */
  private void claimDeferred(SagaId sagaId, Duration waited) {
    int passedOver = deferredClaims.merge(sagaId, 1, Integer::sum);
    metrics.recordSagaTimeoutClaimDeferred(sagaType.value());
    if (waited.isZero()) {
      LOG.debug(
          "Saga {} is past its deadline and a step of it is in flight; its timeout claim waits for"
              + " the next poll ({} in a row)",
          LogSanitizer.sanitizeForLog(sagaId.value()),
          passedOver);
      return;
    }
    LOG.warn(
        "Saga {} is past its deadline, and a step of it has been in flight in this process on {}"
            + " polls in a row; this poll waited {} for it. The timeout claim is not made"
            + " underneath a step: it is made by the first poll that finds the saga free. Either"
            + " one forward command of the saga does not return, or its attempts follow each other"
            + " without a gap — look at the command bus and the aggregate the saga is dispatching"
            + " to. A restart of the process ends a step that does not return and frees its lock.",
        LogSanitizer.sanitizeForLog(sagaId.value()),
        passedOver,
        waited);
  }

  /** How many polls in a row have passed the saga over; for tests of the starvation bound. */
  int deferralsOf(SagaId sagaId) {
    return deferredClaims.getOrDefault(sagaId, 0);
  }

  /**
   * Resumes an already-claimed episode at its current version (no re-claim: routing a COMPENSATING
   * row to ClaimTimeout would re-claim at a NEW version, shifting the episode key → double-dispatch
   * / lost dedup). Then applies the path-specific dwell bound, measured from the DURABLE claim
   * instant (episode_claimed_at, fault-cycle-immutable) and from nothing else. updatedAt is
   * refreshed by EVERY CAS write (markFaulted, the replayed step's write that clears the fault,
   * replay activity), so anchoring on it would let a fault->replay cycle reset the dwell clock —
   * the episode could outlive the command-inbox retention window and a re-drive would re-execute an
   * already-succeeded compensation whose dedup key was pruned (double refund). Every write that
   * enters COMPENSATING stamps the episode, so a COMPENSATING row without the stamp violates the
   * SagaStore contract and is REFUSED — thrown here so the per-saga catch of {@link
   * #processTimedOutSaga} logs it and the row is left for the next cycle; nothing is dispatched and
   * nothing is written.
   *
   * <p>A resume takes no step lock: the row is stamped, and a stamped row is never the row of a
   * forward step.
   */
  private void resumeClaimedEpisode(
      SagaId sagaId, LoadedSaga<S> loaded, SagaTimeoutException cause) {
    if (loaded.episodeVersion() == null || loaded.episodeClaimedAt() == null) {
      throw SagaUnstampedCompensationEpisodeException.ofRow(sagaId, loaded);
    }
    Instant claimInstant = loaded.episodeClaimedAt();
    // Key-age pre-check BEFORE the resume dispatch. The dwell force-FAULT below runs only AFTER
    // the resume (on COMPENSATING_LEFT), so the first post-outage resume of an episode that
    // dwelled past the command-inbox retention window would re-dispatch under possibly-pruned
    // dedup keys — MISSING the inbox and RE-EXECUTING an already-succeeded compensation (double
    // refund) — before any bound applies. Same anchor as the dwell bound and the replayer's stale
    // guard (episode_claimed_at — no third clock, no updatedAt fallback); same remedy as
    // STALE_COMPENSATION_BLOCKED: quarantine FAULTED, dispatch nothing.
    if (inboxRetentionMaxAge != null
        && Duration.between(claimInstant, clock.instant()).compareTo(inboxRetentionMaxAge) > 0) {
      faultStaleEpisode(sagaId, loaded.version(), claimInstant);
      return;
    }
    StepOutcome outcome =
        executor.execute(sagaId, Optional.of(loaded), new SagaTrigger.ResumeCompensation(cause));
    // The dwell bound is TIME-based (from the claim), not attempt-based, so a refused-admission
    // resume keeps the pre-existing dwell semantics here.
    if ((outcome == StepOutcome.COMPENSATING_LEFT || outcome == StepOutcome.COMPENSATING_REFUSED)
        && maxCompensatingDwell != null
        && Duration.between(claimInstant, clock.instant()).compareTo(maxCompensatingDwell) > 0) {
      faultPastDwell(sagaId, loaded.version());
    }
  }

  /**
   * A resumed episode still {@code COMPENSATING} past the dwell bound (measured from the claim
   * instant) is force-FAULTed (halted → not re-driven forever) instead of being re-picked
   * indefinitely. Path-specific to the timeout runner, for sweeper-disabled deployments where this
   * runner is the sole re-drive path — a poison compensation would otherwise outlive the
   * command-inbox retention window and break effectively-once dedup (a pruned
   * succeeded-compensation key would re-execute → double refund). Only applied after a {@link
   * SagaTrigger.ResumeCompensation} that left the episode {@code COMPENSATING} ({@link
   * StepOutcome#COMPENSATING_LEFT}); the resume leaves the row untouched, so the loaded version is
   * still the CAS token.
   */
  private void faultPastDwell(SagaId sagaId, long version) {
    LOG.warn(
        "Timed-out saga {} stuck COMPENSATING past the max dwell bound ({}); marking FAULTED — its"
            + " compensation never durably completed. Once the cause is fixed, resume it with"
            + " SagaDeadLetterReplayer.resumeFaulted(sagaId)",
        LogSanitizer.sanitizeForLog(sagaId.value()),
        maxCompensatingDwell);
    casFault(sagaId, version);
  }

  /**
   * A {@code COMPENSATING} episode whose age (from the durable claim instant) exceeds the
   * command-inbox retention window is quarantined {@code FAULTED} <em>without any dispatch</em> —
   * its succeeded-compensation dedup keys are unprovably fresh (possibly pruned by the {@code
   * InboxRetentionSweeper} during an outage), so a re-dispatch could re-execute an
   * already-succeeded compensation (double refund). Same anchor and remedy as the replayer's {@code
   * STALE_COMPENSATION_BLOCKED}; evaluated BEFORE the resume, unlike {@link #faultPastDwell} which
   * bounds dwell only after a resume attempt.
   */
  private void faultStaleEpisode(SagaId sagaId, long version, Instant claimInstant) {
    LOG.warn(
        "Timed-out saga {} dwelled COMPENSATING for {} — past the command-inbox retention window"
            + " ({}) — so its episode's succeeded-compensation dedup keys may already be pruned; a"
            + " re-dispatch could RE-EXECUTE an already-succeeded compensation (double refund)."
            + " Marked FAULTED WITHOUT re-dispatching — reconcile the partial"
            + " compensation manually, treating the episode's dedup keys as expired, then resume"
            + " it with SagaDeadLetterReplayer.resumeFaulted(sagaId, true)",
        LogSanitizer.sanitizeForLog(sagaId.value()),
        Duration.between(claimInstant, clock.instant()),
        inboxRetentionMaxAge);
    casFault(sagaId, version);
  }

  /**
   * Shared CAS-FAULT tail of {@link #faultPastDwell} and {@link #faultStaleEpisode}: {@code
   * markFaulted}-writes the saga to {@link SagaStatus#FAULTED} at {@code version} — no state write;
   * records {@code pre_fault_status} as the status being replaced. The fault metric is recorded
   * only when the write reports the transition (a still-poison refresh of an already-FAULTED row
   * does not double count).
   */
  private void casFault(SagaId sagaId, long version) {
    try {
      if (sagaStore.markFaulted(sagaId, sagaType, version)) {
        metrics.recordSagaFaulted(sagaType.value());
      }
    } catch (OptimisticLockException _) {
      LOG.debug("Saga {} advanced concurrently; skip", LogSanitizer.sanitizeForLog(sagaId.value()));
    }
  }

  /**
   * Returns a new builder for {@link SagaTimeoutRunner}.
   *
   * @param <S> the type of the saga state
   * @return a new builder
   */
  public static <S extends SagaState> Builder<S> builder() {
    return new Builder<>();
  }

  /**
   * Builder for {@link SagaTimeoutRunner}.
   *
   * @param <S> the type of the saga state
   */
  public static final class Builder<S extends SagaState> {
    private SagaDecider<S> decider;
    private SagaStore sagaStore;
    private CommandBus commandBus;
    private Duration pollInterval = Duration.ofSeconds(30);
    private int batchSize = 50;
    private Clock clock = Clock.systemUTC();
    private StreamRuneMetrics metrics = StreamRuneMetrics.NOOP;
    private Duration maxCompensatingDwell;
    private Duration inboxRetentionMaxAge;
    private SagaRunner<?> sagaRunner;
    private SagaStepLock stepLock;
    private StreamRuneTracing tracing = StreamRuneTracing.NOOP;
    private Duration claimWait = DEFAULT_CLAIM_WAIT;
    private Duration anchorGrace = LeaseFollower.DEFAULT_ANCHOR_GRACE;
    private Duration stopTimeout = StopTimeouts.DEFAULT;
    private boolean stopTimeoutNamed;
    private LongSupplier drainTicker = System::nanoTime;

    /** Creates an empty builder. */
    public Builder() {}

    /**
     * Sets the decider of the saga type.
     *
     * @param decider the decider of the saga type
     * @return this builder
     */
    public Builder<S> decider(SagaDecider<S> decider) {
      this.decider = decider;
      return this;
    }

    /**
     * Sets the saga store to poll.
     *
     * @param sagaStore the saga store
     * @return this builder
     */
    public Builder<S> sagaStore(SagaStore sagaStore) {
      this.sagaStore = sagaStore;
      return this;
    }

    /**
     * Sets the command bus the runner dispatches its commands through.
     *
     * @param commandBus the command bus
     * @return this builder
     */
    public Builder<S> commandBus(CommandBus commandBus) {
      this.commandBus = commandBus;
      return this;
    }

    /**
     * Sets the pause between two polls, and the first wait after a failed one. Optional; defaults
     * to 30 seconds. Must be positive. A poll that fails (the saga store is down, a statement is
     * refused) is retried after this long, then twice as long for each further consecutive failure,
     * jittered and capped at one minute (or at this interval when it is longer), so an outage never
     * turns the runner into a tight loop; {@link SagaTimeoutRunner#consecutiveFailures()} reports
     * how many polls in a row have failed.
     *
     * @param pollInterval the pause between two polls
     * @return this builder
     */
    public Builder<S> pollInterval(Duration pollInterval) {
      this.pollInterval = pollInterval;
      return this;
    }

    /**
     * Sets the most sagas one batch handles; a poll cycle drains batch after batch while they come
     * back full. Optional; defaults to 50. {@link SagaStore#findTimedOut} splits the batch between
     * forward timeouts and {@code COMPENSATING} re-picks (half each when both are backlogged), so
     * keep it at 2 or more for both to be served in every batch. Must be positive.
     *
     * @param batchSize the most sagas one batch handles
     * @return this builder
     */
    public Builder<S> batchSize(int batchSize) {
      this.batchSize = batchSize;
      return this;
    }

    /**
     * Sets the clock the runner reads "now" from when computing the timeout cutoff in its poll
     * loop. Defaults to {@link Clock#systemUTC()}; inject a fixed clock to assert the cutoff
     * deterministically. Mirrors {@code DeadLetterRetryRunner.Builder.clock}.
     *
     * @param clock the clock that reads the current time
     * @return this builder
     */
    public Builder<S> clock(Clock clock) {
      this.clock = clock;
      return this;
    }

    /**
     * The tracing the runner starts its spans through when its {@link TracingArea#SAGA} area is on:
     * {@code saga/{SagaType}/timeout} for each saga it acts on past its deadline (a poll that finds
     * none starts no span), and under it {@code saga/{SagaType}/compensate} for each compensation
     * command it dispatches. Optional; defaults to {@link StreamRuneTracing#NOOP}, which traces
     * nothing.
     *
     * @param tracing the tracing; not {@code null}
     * @return this builder
     */
    public Builder<S> tracing(StreamRuneTracing tracing) {
      this.tracing = Objects.requireNonNull(tracing, "tracing is required");
      return this;
    }

    /**
     * Sets the metrics collector. Optional; defaults to {@link StreamRuneMetrics#NOOP}. Records
     * saga faults, compensation outcomes, and CAS conflicts encountered during timeout processing.
     *
     * @param metrics the metrics collector
     * @return this builder
     */
    public Builder<S> metrics(StreamRuneMetrics metrics) {
      this.metrics = Objects.requireNonNull(metrics, "metrics is required");
      return this;
    }

    /**
     * Independent max-COMPENSATING dwell bound. When set, a {@code COMPENSATING} episode this
     * runner resumes whose compensation is still failing transiently is terminalized {@code
     * FAULTED} once it has been stuck compensating for longer than this duration — measured {@code
     * now - episode_claimed_at}, the durable, fault-cycle-immutable claim instant (every write that
     * enters {@code COMPENSATING} stamps it, and a row without it is refused — {@link
     * SagaUnstampedCompensationEpisodeException}, logged per cycle, nothing dispatched), mirroring
     * {@code SagaCompensationRetrySweeper.giveUpAfter} — instead of being re-driven forever. Never
     * the refreshable {@code updatedAt}: a fault→replay cycle rewrites the row and would reset the
     * dwell clock. This bounds dwell even when the compensation-retry sweeper is disabled, so a
     * poison compensation cannot outlive the command-inbox retention window and break
     * effectively-once dedup (a pruned succeeded-compensation key would otherwise re-execute →
     * double refund). Optional; defaults to unset (no independent bound — the sweeper's give-up
     * horizon is the only bound, which is why operators who disable the sweeper should set this).
     * Must be positive when present, and should stay strictly below the inbox retention window.
     *
     * @param maxCompensatingDwell the longest a compensating saga may stay before it is faulted
     * @return this builder
     */
    public Builder<S> maxCompensatingDwell(Duration maxCompensatingDwell) {
      this.maxCompensatingDwell = maxCompensatingDwell;
      return this;
    }

    /**
     * Sets the command-inbox retention window (i.e. {@code streamrune.inbox.retention-max-age}) so
     * a {@code COMPENSATING} resume can refuse to re-dispatch an episode whose dedup keys may
     * already be pruned. The {@code maxCompensatingDwell} force-FAULT above runs only
     * <em>after</em> a resume, so the first post-outage resume of an episode that dwelled past the
     * inbox window would re-dispatch under possibly-pruned keys — MISSING the inbox and
     * RE-EXECUTING an already-succeeded compensation (double refund) — before any bound applies.
     * With this window set, the resume pre-checks the episode's age — measured from the same
     * durable anchor as {@code maxCompensatingDwell} and the replayer's stale guard: {@code
     * episode_claimed_at}, which every row in a compensation episode carries — and when it exceeds
     * the window, CAS-FAULTs the saga <em>without dispatching anything</em> (the operator-visible
     * quarantine remedy of {@code STALE_COMPENSATION_BLOCKED}). A fresh timeout claim is
     * unaffected: it mints a brand-new episode with fresh keys.
     *
     * <p>Optional; {@code null} (the default) disables the guard, and zero/negative also disables
     * it — that value means inbox pruning itself is disabled, so keys are never swept. Because
     * timeout runners are application-declared (never framework-built), operators must wire their
     * deployment's {@code streamrune.inbox.retention-max-age} here themselves — the same way {@code
     * maxCompensatingDwell} is an application responsibility.
     *
     * @param inboxRetentionMaxAge the command-inbox retention window
     * @return this builder
     */
    public Builder<S> inboxRetentionMaxAge(Duration inboxRetentionMaxAge) {
      this.inboxRetentionMaxAge = inboxRetentionMaxAge;
      return this;
    }

    /**
     * Names the {@link SagaRunner} that delivers this saga type's events in this process, so that
     * this runner's claim at a saga's deadline waits for a delivery that is dispatching that saga's
     * forward commands ({@link SagaStepLock}). Without it the claim compensates underneath such a
     * delivery from a state that does not include the step; the delivery's next forward command is
     * then refused at its commit by a runner that fences its forward commands, and stored after the
     * compensation by one that does not.
     *
     * <p>When the runner fences its forward commands, a claim that waited its bound for a step
     * still in flight is made underneath it (the step's later forward commands are refused at their
     * commit); when it does not, the claim is never made underneath a step.
     *
     * <p>The timeout runner takes the runner's step lock, its lease and its slots from it; the
     * decider, the store, the bus and the saga type are still this builder's. Its claims share the
     * runner's slots with the runner's steps: steps and claims of the saga type together stay
     * within the runner's budgeted steps ({@link SagaRunner#parallelism()} per bound subscription),
     * except the claim of a saga whose own step is in flight, made without a slot when none frees
     * within its claim wait (see the class documentation), and the claims of one query run in
     * parallel up to that limit. {@link #build()} refuses a runner of another saga type or over a
     * store that keeps other rows: its steps are not the ones this runner's claims race with. The
     * parameter is a {@code SagaRunner<?>} because that check is made on the runner's saga type at
     * {@code build()}, and an application often holds its runner as a {@code SagaRunner<?>} bean.
     *
     * <p>This or {@link #stepLock} is required: {@link #build()} refuses a builder that names
     * neither. This is the wiring to use wherever a {@code SagaRunner} of the saga type runs in the
     * same process. The guarantee is that process's: a timeout runner on another node shares
     * nothing with this node's deliveries. An application that hand-wires two {@code SagaRunner}s
     * of one saga type has two locks; the claims of a timeout runner built from one of them do not
     * wait for the other's steps (a saga type has one runner — {@link SagaTypeOwnership}).
     *
     * <p>The timeout runner also follows the runner's lease ({@link SagaRunner#lease()}): built
     * from a runner that carries one, it claims only while a subscription of this process built
     * with {@code sagaRunner(runner)} leads; in a process that runs no such subscription it claims
     * nothing. A process meant to claim deadlines without the saga's subscription builds the
     * timeout runner with {@code stepLock(new SagaStepLock())} instead.
     *
     * @param sagaRunner the saga runner that delivers the events of this saga type in this process
     * @return this builder
     */
    public Builder<S> sagaRunner(SagaRunner<?> sagaRunner) {
      this.sagaRunner = Objects.requireNonNull(sagaRunner, "sagaRunner is required");
      return this;
    }

    /**
     * Names the step lock this runner's claims take, for an application that arranges the sharing
     * itself: the same instance goes to {@link SagaRunner.Builder#stepLock}. Prefer {@link
     * #sagaRunner}, which cannot end with two instances. Not both this and {@link #sagaRunner}.
     *
     * <p>A lock of the timeout runner's own, {@code stepLock(new SagaStepLock())}, is the explicit
     * way to say that nothing shares it: for a process that runs timeout runners and no {@code
     * SagaRunner} of the saga type, and for an application that wants the deadline to win over a
     * step in flight. A runner built this way has no slots to share and acts on one saga at a time,
     * on its poll thread. Such a runner claims underneath a delivery that is dispatching, as a
     * timeout runner on another node does. The delivery's next forward command is refused when its
     * {@code SagaRunner} fences its forward commands ({@link SagaRunner.Builder#forwardFence}), and
     * is stored after the compensation when it does not.
     *
     * @param stepLock the step lock that the claims take
     * @return this builder
     */
    public Builder<S> stepLock(SagaStepLock stepLock) {
      this.stepLock = Objects.requireNonNull(stepLock, "stepLock is required");
      return this;
    }

    /**
     * How long after {@link SagaTimeoutRunner#start()} a lease no subscription of this process has
     * anchored is still expected to be; for tests.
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

    /** How long a claim waits for a step in flight once it waits; for tests of the bound. */
    Builder<S> claimWait(Duration claimWait) {
      this.claimWait = Objects.requireNonNull(claimWait, "claimWait is required");
      return this;
    }

    /**
     * How long {@link SagaTimeoutRunner#close()} waits for the claims and compensations in progress
     * before it gives up with a WARN. It counts from the first close(); a later one waits for what
     * is left of it, but for one second at least, or for a shorter timeout as a whole. Defaults to
     * 30 seconds. {@link #build()} refuses {@code null} and less than one millisecond. A
     * compensation command that takes longer is not broken: it goes on after the close.
     *
     * <p>The Spring, Quarkus and Micronaut integrations apply {@code
     * streamrune.background.stop-timeout} to a runner whose builder does not call this method.
     *
     * @param timeout the longest wait of a close
     * @return this builder
     */
    public Builder<S> stopTimeout(Duration timeout) {
      this.stopTimeout = timeout;
      this.stopTimeoutNamed = true;
      return this;
    }

    /**
     * Builds the runner. All required fields must be set.
     *
     * @return the runner
     * @throws NullPointerException if a required dependency is missing
     * @throws IllegalArgumentException if a setting is out of its range
     */
    public SagaTimeoutRunner<S> build() {
      Objects.requireNonNull(decider, "decider is required");
      Objects.requireNonNull(sagaStore, "sagaStore is required");
      Objects.requireNonNull(commandBus, "commandBus is required");
      Objects.requireNonNull(clock, "clock is required");
      // The saga's name is read once, here: the rows this runner claims are the decider's.
      SagaType sagaType = SagaNames.declaredBy(decider);
      // Timeout compensation dispatches through the keyed execute(command, key) with no unkeyed
      // fallback, so a bus without a CommandInbox fails every compensation. Detectable here — fail
      // fast rather than silently at runtime.
      SagaRunner.Builder.requireIdempotentDispatch(commandBus);
      if (batchSize < 1) {
        throw new IllegalArgumentException("batchSize must be positive, was " + batchSize);
      }
      if (maxCompensatingDwell != null
          && (maxCompensatingDwell.isZero() || maxCompensatingDwell.isNegative())) {
        throw new IllegalArgumentException("maxCompensatingDwell must be positive when set");
      }
      if (pollInterval == null || pollInterval.isZero() || pollInterval.isNegative()) {
        throw new IllegalArgumentException("pollInterval must be positive, was " + pollInterval);
      }
      StopTimeouts.require(stopTimeout);
      // A runner measures a saga's age against decider.timeout(); with none, every poll could only
      // fail. Fail at wiring time, naming what recovers a saga that has no deadline.
      if (decider.timeout().isEmpty()) {
        throw new IllegalArgumentException(
            decider.getClass().getName()
                + " declares no timeout() — a SagaTimeoutRunner has no deadline to compare a saga"
                + " against. Do not build one for it: a saga without a timeout is recovered by the"
                + " SagaCompensationRetrySweeper, or give the decider a timeout().");
      }
      if (sagaRunner != null && stepLock != null) {
        throw new IllegalArgumentException(
            "sagaRunner and stepLock are both set — name one: sagaRunner(...) takes that runner's"
                + " step lock, stepLock(...) is for an application that shares one instance"
                + " itself");
      }
      // The lock is shared with the runner whose steps this runner's claims race with: the
      // same saga type over the same rows. Any other runner's steps are other sagas' steps.
      if (sagaRunner != null
          && (!sagaRunner.sagaType().equals(sagaType)
              || !SagaTypeOwnership.keepTheSameRows(sagaRunner.sagaStore(), sagaStore))) {
        throw new IllegalArgumentException(
            "sagaRunner drives the saga type '"
                + sagaRunner.sagaType().value()
                + "' over its own SagaStore, and this timeout runner claims sagas of type '"
                + sagaType.value()
                + "' (the sagaType() of "
                + decider.getClass().getName()
                + ") in the store given to this builder — they must be the same saga type and"
                + " the same store, or the runner's steps are not the ones these claims wait"
                + " for. Return the same sagaType() from the decider and the runner's saga, and"
                + " pass the SagaRunner of this saga type, built over this store; when the two"
                + " stores are different objects that keep the same rows, share one"
                + " SagaStepLock through stepLock(...) on both builders instead.");
      }
      // One name is one saga: a decider of another saga that declares the runner's name would
      // claim the runner's rows and apply its own timeout() and compensate() to them.
      if (sagaRunner != null && !sagaRunner.stateType().equals(decider.stateType())) {
        throw new IllegalArgumentException(
            "sagaRunner drives the saga type '"
                + sagaType.value()
                + "' over the state class "
                + sagaRunner.stateType().getName()
                + ", and the decider of this timeout runner, "
                + decider.getClass().getName()
                + ", declares the same name over the state class "
                + decider.stateType().getName()
                + ". A saga type name belongs to one saga: its timeout runner claims that saga's"
                + " rows. Build the timeout runner from the decider of the saga the runner drives,"
                + " or give the other saga a name of its own in sagaType().");
      }
      if (sagaRunner == null && stepLock == null) {
        throw new IllegalStateException(
            "The SagaTimeoutRunner for '"
                + sagaType.value()
                + "' names neither sagaRunner(...) nor stepLock(...). Pass sagaRunner(theSagaRunner)"
                + " — the SagaRunner that delivers this saga type's events in this process — so that"
                + " a claim at a saga's deadline waits for a delivery that is dispatching that"
                + " saga's forward commands. A timeout runner bound to nothing claims underneath"
                + " such a delivery: the compensation is computed from a state that does not"
                + " include that step, and the step's next forward command is refused at its"
                + " commit when the SagaRunner fences its forward commands, or stored after its"
                + " compensation with nothing to undo it when it does not. A process that runs no"
                + " SagaRunner of"
                + " this saga type, or an application that wants the deadline to win over a step"
                + " in flight, says so with stepLock(new SagaStepLock()).");
      }
      SagaStepLock claimLock = sagaRunner != null ? sagaRunner.stepLock() : stepLock;
      return new SagaTimeoutRunner<>(
          decider,
          sagaStore,
          commandBus,
          sagaType,
          pollInterval,
          batchSize,
          clock,
          metrics,
          maxCompensatingDwell,
          inboxRetentionMaxAge,
          claimLock,
          sagaRunner,
          claimWait,
          anchorGrace,
          tracing,
          stopTimeout,
          stopTimeoutNamed,
          drainTicker);
    }
  }

  /**
   * {@link #DRAIN_BUDGET_POLL_INTERVALS} times {@code pollInterval} in nanoseconds, or {@link
   * Long#MAX_VALUE} for an interval so long that the product does not fit.
   */
  private static long drainBudgetNanos(Duration pollInterval) {
    try {
      return pollInterval.multipliedBy(DRAIN_BUDGET_POLL_INTERVALS).toNanos();
    } catch (ArithmeticException _) {
      return Long.MAX_VALUE;
    }
  }
}
