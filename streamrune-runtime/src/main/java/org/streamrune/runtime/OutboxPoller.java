package org.streamrune.runtime;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.LongSupplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.streamrune.core.RetryPolicy;
import org.streamrune.core.StreamRuneMetrics;
import org.streamrune.core.outbox.OutboxEntry;
import org.streamrune.core.outbox.OutboxEntryId;
import org.streamrune.core.outbox.OutboxEntrySpans;
import org.streamrune.core.outbox.OutboxOrderingMode;
import org.streamrune.core.outbox.OutboxPublisher;
import org.streamrune.core.outbox.OutboxStatus;
import org.streamrune.core.outbox.OutboxStore;
import org.streamrune.core.subscription.AppendSignal;
import org.streamrune.core.tracing.SpanAttributes;
import org.streamrune.core.tracing.SpanBaggage;
import org.streamrune.core.tracing.SpanKind;
import org.streamrune.core.tracing.SpanLink;
import org.streamrune.core.tracing.StreamRuneTracing;
import org.streamrune.core.tracing.TraceAttributes;
import org.streamrune.core.tracing.TraceScope;
import org.streamrune.core.tracing.TracingArea;
import org.streamrune.core.types.LogSanitizer;
import org.streamrune.core.types.StreamId;

/**
 * Background poller that delivers {@link OutboxEntry outbox entries} to an {@link OutboxPublisher}.
 *
 * <p>Runs on a virtual thread ({@link Thread#ofVirtual()}). Call {@link #start()} to begin polling
 * and {@link #close()} to stop the thread.
 *
 * <p><b>Retry semantics:</b> On delivery failure, the entry's {@code attempts}, {@code last_error},
 * and {@code next_retry_at} are persisted via {@link OutboxStore#markRetry}. The backoff delay is
 * computed by the configured {@link RetryPolicy} (exponential backoff with optional jitter).
 * Entries whose {@code next_retry_at} is in the future are skipped by {@link
 * OutboxStore#loadPending}. When {@code attempts} reaches {@link RetryPolicy#maxAttempts()}, the
 * entry is marked {@code FAILED} (terminal).
 *
 * <p>The <b>terminal ladder</b> and the <b>retry cadence</b> are two separate mechanisms. A {@link
 * OutboxPublisher.FailureKind#TRANSPORT TRANSPORT} failure never advances the persisted ladder (an
 * outage must not terminal-{@code FAILED} the backlog), yet its retry cadence still escalates while
 * the failures last: the backoff is computed from the entry's attempts <i>plus</i> the stronger of
 * two relay-local streaks — the {@linkplain #transportStreak relay-wide
 * consecutive-all-transport-cycle streak} (a broker-wide outage) and the entry's own {@linkplain
 * #entryTransportStreaks consecutive-transport-failure rung} (a poisoned entry amid healthy
 * traffic) — clamped to {@link #MAX_RETRY_BACKOFF}.
 *
 * <p><b>Resilience:</b> a failure of the whole poll cycle (e.g. the outbox store being temporarily
 * unreachable) is logged and retried with capped exponential backoff — it never silently kills the
 * relay thread. Per-entry delivery failures are handled by the retry semantics above.
 *
 * <p><b>Stopping:</b> {@link #close()} interrupts the poll thread to cut an idle sleep or a publish
 * short, but never the claim of a batch nor the store writes that record its outcome: those run
 * with the interrupt held back (on a virtual thread an interrupted JDBC call fails at the socket,
 * while the database may still commit the statement), so a batch claimed as the stop arrived is
 * released at once, deliveries the transport confirmed before the stop are marked delivered, an
 * entry whose publish was cut short is held as in flight until its claim lease expires, and the
 * entries the batch never reached are released at once.
 *
 * <p><b>Draining:</b> one poll cycle claims and publishes batch after batch while each batch
 * delivered at least one entry and every one of its entries resolved — confirmed by the transport
 * or rejected for that entry alone — and either came back full ({@code batchSize} entries) or
 * delivered an entry of a stream, whose successor the next claim can take. An empty batch ends the
 * cycle, and so does a partial batch that delivered no entry of a stream (entries without one: the
 * claimable backlog is exhausted), a partial batch that shares no stream with a partial batch just
 * before it (it found only entries written since), a batch that delivered nothing, a batch that
 * claimed again an entry the batch just before it failed (a retry due at once, as with a zero
 * initial delay, so such an entry is attempted at most twice per cycle), and any batch that ended
 * abnormally: a stop, a publish cut short by the deadline, a transport failure or an in-flight
 * hand-off. After the cycle the relay waits {@code pollInterval}. One cycle drains for at most
 * {@link #DRAIN_BUDGET_POLL_INTERVALS} poll intervals plus the batch in progress, then yields to
 * the schedule. Each batch keeps its own claim, its own publish deadline and its own {@code
 * outbox/relay} span, and no claim is held from one batch to the next; the gauges are sampled once
 * per cycle. A cycle that claimed something logs at DEBUG how many batches and entries it claimed
 * and why it ended.
 *
 * <p><b>Woken by an append.</b> Built with an {@link Builder#appendSignal}, a relay that delivered
 * everything it could claim starts its next cycle when the event store signals a committed append
 * instead of at the end of {@code pollInterval}, at least the signal's {@link
 * AppendSignal#minWakeInterval()} (10 ms unless it names another) after the last one ended and on
 * its own thread: the appending thread only wakes it. The interval stays as the safety net. A
 * signal ends nothing but that idle wait: it does not shorten the backoff after a failed cycle, a
 * retry delay of an entry, or the pause after a cycle that used its drain budget. After a cycle
 * that ended on a failure (a transport failure, an in-flight or interrupted hand-off, a publish cut
 * short by its deadline, a batch that delivered nothing, a retry due at once, a batch whose publish
 * or outcome threw) the relay waits whole intervals until a cycle delivers again, so appends never
 * drive it against a failing transport. A claim that threw is followed by the poll loop's backoff;
 * it says nothing about the transport, so the first cycle after it that ends empty lets appends
 * wake the relay again unless a failure of delivery came before it. The gauges of a woken relay are
 * sampled at most once per {@code pollInterval}.
 *
 * <p><b>Testing:</b> {@link #pollCycle()} is package-private to allow tests to invoke one poll
 * cycle synchronously without starting a background thread.
 */
public final class OutboxPoller implements AutoCloseable {

  private static final Logger LOG = LoggerFactory.getLogger(OutboxPoller.class);

  /**
   * Default outbox retry policy: 10 attempts, 1s initial delay, 2x backoff, jitter — raised from 5
   * (~15-25s) so the per-ENTRY ladder survives a realistic broker restart even for a publisher
   * whose {@code classifyFailure} override bins some transport-ish failures as counting {@code
   * ENTRY}. (A publisher that does not override {@code classifyFailure} at all is non-counting for
   * every failure — the SPI default is {@code TRANSPORT} — so this ladder then governs nothing
   * until a real classification is supplied.) With the {@link #MAX_RETRY_BACKOFF 60s backoff cap}
   * the ladder spans several minutes before an entry is marked terminal {@code FAILED}. TRANSPORT
   * failures are additionally non-counting (see {@link #recordFailure}), so an outage never
   * terminal-fails the backlog regardless of this ladder — and every transport-failing entry is
   * retried on an <b>escalating</b> cadence (1s, 2s, 4s … 60s by these defaults, driven by {@link
   * #transportStreak} for a broker-wide outage and by {@link #entryTransportStreaks} for a
   * persistently failing single entry), not repeatedly at {@code initialDelay}.
   */
  public static final RetryPolicy DEFAULT_RETRY_POLICY =
      new RetryPolicy(10, Duration.ofSeconds(1), 2.0, true);

  /**
   * The interval between two polls of a relay whose builder is given none: 1 second. The Spring,
   * Quarkus and Micronaut integrations use the same value for {@code
   * streamrune.outbox.flush-interval}.
   */
  public static final Duration DEFAULT_POLL_INTERVAL = Duration.ofSeconds(1);

  private static final Duration MAX_FAILURE_BACKOFF = Duration.ofSeconds(60);

  /**
   * Cap on the per-entry retry backoff. {@link RetryPolicy#delayForAttempt} grows without an
   * explicit bound; clamping it here keeps a long outage from stamping {@code next_retry_at}
   * arbitrarily far out (which would delay recovery for many minutes after the broker returns) and
   * bounds the retry cadence of a non-counting TRANSPORT retry that never terminal-fails.
   *
   * <p>It is a ceiling, not a floor: the escalation that actually walks a sustained transport
   * failure <em>up to</em> this ceiling is the pair of transport streaks — the relay-wide {@link
   * #transportStreak} and the per-entry rungs in {@link #entryTransportStreaks}. A saturated outage
   * therefore costs at most this much extra recovery latency once the broker returns — the
   * deliberate trade-off for not hammering a down broker (and the reason the cap is a minute, not
   * an hour).
   */
  private static final Duration MAX_RETRY_BACKOFF = Duration.ofSeconds(60);

  /**
   * Clamp on both transport streaks — the relay-wide {@link #transportStreak} and each per-entry
   * rung in {@link #entryTransportStreaks}. Escalation only has to run until the backoff saturates
   * {@link #MAX_RETRY_BACKOFF}; 32 rungs overshoot that for every realistic initial
   * delay/multiplier, and clamping keeps a multi-day outage from overflowing the counter or feeding
   * {@link RetryPolicy#delayForAttempt} a pathological exponent.
   */
  private static final int MAX_TRANSPORT_STREAK = 32;

  /**
   * Size cap on {@link #entryTransportStreaks}. The memory bound it buys: at most this many map
   * nodes of (entry-id string, boxed streak) — on the order of ~150 bytes each for typical ids, so
   * worst case roughly 150 KB of relay-local soft state, regardless of how many distinct entries
   * fail transport over the relay's lifetime. Eviction is least-recently-FAILED (access-order LRU):
   * under a mass-transport scenario wide enough to overflow the cap, the evicted entries are the
   * ones not currently failing — and a genuinely failing entry that is evicted anyway merely
   * restarts its escalation from the {@link #transportStreak relay-wide streak} floor, which in
   * exactly that broker-wide scenario is itself escalated. Sized above any realistic poisoned-entry
   * population (poisoned entries are per-message defects, not fleets) while staying far below the
   * backlog sizes a broker-wide outage produces.
   */
  private static final int MAX_TRACKED_TRANSPORT_ENTRIES = 1024;

  /**
   * Upper bound, as a fraction of the store's claim lease, on the budget within which one publish
   * cycle must finish. The poller stops publishing once the deadline passes and leaves the
   * remaining claimed entries for the lease-reclaim path — so a live-but-slow relay can never keep
   * delivering entries past the point where a second relay reclaims and re-delivers them (a
   * duplicate + out-of-order same-aggregate delivery the ordering contract forbids). Strictly
   * {@code < 1} leaves margin for relay/store clock skew before the lease actually expires.
   *
   * <p>This fraction alone bounds only the common/zero-horizon case. Where a wired publisher may
   * leave work in flight past its own {@code publish} call returning, {@link #publishDeadlineFor}
   * further caps the budget at {@code lease - maxInFlightHorizon}, so the actual per-batch deadline
   * is {@code min} of this fraction and that cap — never this fraction alone.
   */
  private static final double PUBLISH_DEADLINE_LEASE_FRACTION = 0.8;

  /**
   * Head-room added to a publisher's {@link OutboxPublisher#inFlightHorizon() in-flight horizon}
   * when the in-flight wiring guard reports the recommended claim lease. The hard guard requires
   * only {@link #MIN_PUBLISH_BUDGET} above the horizon; this margin is added to the horizon in the
   * recommended-lease hint so that a lease configured at the recommendation still clears the
   * transport's horizon after allowing for relay-vs-store clock skew (the horizon is measured on
   * the relay/producer clock, the reclaim cutoff on the store clock) and the scheduling latency
   * between a claim being stamped and its first {@link OutboxPublisher#publish}. It is deliberately
   * NOT sized to cover multi-entry batch accumulation — that head-room is provided
   * <em>structurally</em> by the publish deadline, which {@link #publishDeadlineFor} caps at {@code
   * lease - maxInFlightHorizon}: any entry a batch is allowed to START before the deadline still
   * has at least the publisher's in-flight horizon of lease remaining, enough for its worst-case
   * in-flight duration to resolve before the lease could expire and a reclaim fire. Sizing {@code
   * batchSize} so a batch confirms well inside the deadline keeps throughput up (see
   * docs/guide/advanced/outbox.md "Sizing the claim lease").
   */
  private static final Duration CLAIM_LEASE_INFLIGHT_MARGIN = Duration.ofSeconds(30);

  /**
   * The least the claim lease must exceed the publisher's in-flight horizon by. What is left of the
   * lease after the horizon is the time a batch has to start its publishes (see {@link
   * #publishDeadlineFor}), and the claim statement runs inside it: with a few milliseconds the
   * deadline has passed before the first publish, and the relay claims and releases the same
   * entries for ever.
   */
  private static final Duration MIN_PUBLISH_BUDGET = Duration.ofSeconds(1);

  /**
   * Upper bound {@link #close()} waits to join the poll thread before proceeding. The interrupted
   * thread exits promptly in practice; this only caps a pathologically stuck poll.
   */
  private static final long CLOSE_JOIN_TIMEOUT_MS = 30_000L;

  /**
   * How many poll intervals one poll cycle may keep draining batches before it yields to the
   * schedule (see {@link #pollCycle}). After a cycle the relay waits one {@code pollInterval}, so
   * under a sustained backlog it spends at least 10 of every 11 intervals delivering, whatever the
   * interval; and the gauges and the other once-per-cycle work run at least every 11 intervals plus
   * one batch. The budget is checked between batches, never inside one: each batch is bounded by
   * its own publish deadline, so a cycle can overrun the budget by the batch in progress. Measured
   * on {@link System#nanoTime()}, whatever clock the builder was given, so a fixed or stepping test
   * clock cannot stretch it. A constant rather than a builder option: the pause it buys is one poll
   * interval, which {@code pollInterval} already tunes.
   */
  static final int DRAIN_BUDGET_POLL_INTERVALS = 10;

  /**
   * How often, in consecutive poll cycles that reach their drain budget, the relay logs the
   * saturation at INFO: on the first such cycle and on every tenth after it; DEBUG otherwise.
   */
  private static final int BUDGET_YIELD_LOG_EVERY = 10;

  /**
   * From how many consecutive transport failures of one entry on {@link #waitingEntries()} counts
   * it: about half a minute at the default retry policy, so a nack or two do not.
   */
  private static final int WAITING_ENTRY_FAILURES = 5;

  /** Keeps the sums of {@link #isAwaited} inside a {@code long} for any configuration. */
  private static final long YEAR_NANOS = TimeUnit.DAYS.toNanos(365);

  /** The outcome of a batch the relay stopped before handing anything off. */
  private static final OutboxPublisher.BatchResult NOTHING_ATTEMPTED =
      new OutboxPublisher.BatchResult(Set.of(), Map.of());

  private final long closeJoinTimeoutMs;
  private final OutboxStore store;
  private final OutboxPublisher publisher;
  // The maximum in-flight horizon across this poller's wired publisher(s), retained
  // from construction so publishDeadlineFor can cap the per-batch publish deadline against the SAME
  // horizon the build() guard enforces (lease must strictly exceed it), rather than a second,
  // independently-computed number. Normalized: a null/negative publisher horizon becomes ZERO.
  private final Duration maxInFlightHorizon;
  private final RetryPolicy retryPolicy;
  private final int batchSize;
  private final Duration pollInterval;
  // pollInterval in nanoseconds, saturated at Long.MAX_VALUE.
  private final long pollIntervalNanos;
  // DRAIN_BUDGET_POLL_INTERVALS poll intervals in nanoseconds, saturated at Long.MAX_VALUE.
  private final long drainBudgetNanos;
  // The monotonic time the drain budget is measured on: System::nanoTime, or a test's ticker.
  private final LongSupplier drainTicker;
  // Consecutive poll cycles that ended on the drain budget; reset by a cycle that ended otherwise.
  // Atomic for the same self-close race as transportStreak.
  private final AtomicInteger budgetYieldStreak = new AtomicInteger();
  private final StreamRuneMetrics metrics;
  // What ends the idle wait early; NOOP when the event store signals nothing.
  private final AppendSignal appendSignal;
  // The signal's value before the claim that found the backlog delivered: an append that claim did
  // not see changes the value later, so the idle wait ends at once. This state of the idle wait is
  // written and read on the poll thread; volatile for the same self-close race as transportStreak,
  // where a lost update costs one empty claim or one poll interval.
  private volatile long servedSignal;
  // Whether an append may end the next idle wait (see settle).
  private volatile boolean wakeable = true;
  // Whether the last cycle that claimed something, or failed with a batch in hand, ended on a
  // failure.
  private volatile boolean deliveryTroubled;
  // When the publish that is running began, on the drain ticker; null while none runs.
  private volatile Long publishStartedNanos;
  // The last batch that delivered nothing because of the transport; null once a batch delivers.
  private volatile DeliveryTrouble deliveryTrouble;
  // Whether an append ended the last idle wait.
  private volatile boolean wokenByAppend;
  // When the gauges were last sampled, on the drain ticker.
  private volatile long sampledAtNanos;
  private final ResilientPollLoop pollLoop;
  // The identity this relay claims and marks entries under. Read once from the store; every mark*
  // is guarded on claimed_by = this value, so a stolen lease cannot clobber another relay's
  // outcome.
  private final String claimedBy;
  // The running poll thread and the interrupt deferral it shares with close(); null when stopped.
  private volatile PollThread pollThread;

  /** Serializes {@link #start()} and {@link #close()}. */
  private final ReentrantLock closeLock = new ReentrantLock();

  private final AtomicBoolean started = new AtomicBoolean(false);
  // Set false the first time countByStatus throws UnsupportedOperationException (a custom store
  // that does not support counting), so the backlog gauge degrades gracefully without retrying
  // every cycle. Delivery is never affected.
  private volatile boolean backlogSamplingSupported = true;

  /** The mode the store enforces; read once at build() (fails loudly if the store has none). */
  private final OutboxOrderingMode orderingMode;

  /**
   * The store's claim lease, read once at build() so the lease the wiring guard validated is the
   * one every publish deadline is bounded by. Never {@code null}; a non-positive value is the
   * store's explicit opt-out of deadline-bounding.
   */
  private final Duration claimLease;

  // Set false the first time sampleBlockage throws UnsupportedOperationException. Unlike the
  // backlog degrade (DEBUG), this one is logged ONCE at WARN: blockage_age_seconds is the primary
  // alert series, so a store that cannot feed it must be visible.
  private volatile boolean blockageSamplingSupported = true;

  // Armed after the first SUCCESSFUL sampleBlockage read on a strict channel; a read that
  // throws leaves it unarmed so the next cycle retries ("once", not "once attempted").
  private volatile boolean legacyNullAggregateChecked;

  /**
   * Number of consecutive poll cycles whose publishes ALL failed with a broker-wide TRANSPORT
   * failure — the <b>relay-wide half</b> of the escalation input for the transport retry
   * <b>cadence</b> (the per-entry half is {@link #entryTransportStreaks}), deliberately separate
   * from the persisted per-entry ladder counter that is frozen for transport failures. Without it
   * the two guards shared one variable and the frozen counter pinned the backoff at {@code
   * initialDelay} for the entire outage (re-claiming and re-failing the whole backlog every poll
   * interval: log storm, sustained DB write load, lock-step reconnects).
   *
   * <p>Soft, <b>relay-local</b> state on purpose — no schema column: the streak describes this
   * relay's current view of the transport, and losing it on restart merely costs one fast retry
   * cycle before it re-escalates. Maintained in {@link #recordOutcome} (see there for the exact
   * evidence rules) and read by {@link #recordFailure}. An {@link AtomicInteger} rather than a
   * {@code volatile int}: normally only the single thread running a cycle mutates it, but when
   * {@link #close()} is invoked from within the poll thread itself (see {@link
   * #entryTransportStreaks}) a new poll thread can start its own cycle while the closing one is
   * still unwinding, and a plain read-modify-write would then lose the other thread's update (an
   * old {@code +1} overwriting a new reset). The atomic keeps each reset and each increment whole;
   * which of two racing threads lands last can still leave the streak one rung off, which this soft
   * pacing state tolerates.
   */
  private final AtomicInteger transportStreak = new AtomicInteger();

  /**
   * per-ENTRY consecutive-transport-failure streaks, the second (and per-entry) half of the cadence
   * escalation. The relay-wide {@link #transportStreak} resets whenever ANY delivery confirms in a
   * cycle, and the persisted attempt counter stays frozen for TRANSPORT — so with the relay-wide
   * streak alone, a single entry that keeps failing TRANSPORT amid healthy confirming traffic
   * computed {@code backoffAttempt = 1} every time and re-published at {@code initialDelay} (~1s)
   * FOREVER. Under the SPI's default-TRANSPORT classification that was the fate of every
   * unclassified custom-publisher failure. This map gives each entry its own streak: {@link
   * #recordFailure} reads the entry's rung for the backoff input (the STRONGER of the two streaks
   * wins) and advances it one rung per transport failure of that entry, clamped to {@link
   * #MAX_TRANSPORT_STREAK}; a confirmed delivery clears the confirmed entry's rung (see {@link
   * #recordOutcome}) and a terminal {@code FAILED} drops the entry's rung with the entry.
   *
   * <p>Bounded, access-order LRU — {@link #MAX_TRACKED_TRANSPORT_ENTRIES} caps it and documents the
   * memory bound. Like the relay-wide streak it is soft, <b>relay-local</b> state on purpose — no
   * schema column: losing a rung (restart, eviction) merely costs one fast retry cycle before the
   * entry re-escalates. Normally mutated only by the single thread running a cycle, with the
   * happens-before chain join-then-{@code started.set(false)} / {@code started.compareAndSet} in
   * {@link #start()} ordering one cycle's mutations before the next poll thread's — <b>except</b>
   * when {@link #close()} is invoked FROM WITHIN the poll thread itself (its self-join guard: a
   * thread cannot join itself), in which case {@code started} is reset immediately with no join, so
   * a new poll thread from a subsequent {@code start()} can begin its own cycle while the closing
   * thread is still unwinding the tail of its current one. That path has no happens-before edge
   * between the two threads' mutations, so the map is wrapped in {@link
   * Collections#synchronizedMap} to keep the underlying {@link LinkedHashMap} (including its
   * access-order relinking and {@code removeEldestEntry} eviction) from corrupting under genuinely
   * concurrent access; individual per-entry read-then-write sequences (e.g. in {@link
   * #recordFailure}) are still only atomic within one synchronized call, which is sufficient here
   * since the self-close race is rare and merely risks one entry's rung being off by a step, never
   * map corruption.
   */
  private final Map<OutboxEntryId, TransportRung> entryTransportStreaks =
      Collections.synchronizedMap(
          new LinkedHashMap<>(16, 0.75f, true) {
            @Override
            protected boolean removeEldestEntry(Map.Entry<OutboxEntryId, TransportRung> eldest) {
              return size() > MAX_TRACKED_TRANSPORT_ENTRIES;
            }
          });

  /**
   * Number of entries currently tracked in {@link #entryTransportStreaks}. Package-private test
   * seam pinning the memory bound and the confirm-clears-streak rule; production code never reads
   * it.
   */
  int trackedTransportStreakEntries() {
    return entryTransportStreaks.size();
  }

  /**
   * Whether the zero-horizon contract violation — an {@code IN_FLIGHT} classification from a
   * publisher whose {@link OutboxPublisher#inFlightHorizon()} is still the {@code ZERO} default —
   * has already been logged at ERROR by this relay. The violation is a property of the WIRING, not
   * of one entry, so the full explanation is logged once per relay: a post-hand-off outage
   * classifies the whole claimed batch {@code IN_FLIGHT} every cycle, and one ERROR per entry per
   * cycle would be a log storm. The {@code streamrune.outbox.in_flight_horizon_violation} metric
   * still fires per held entry, so the RATE stays observable after the one-time log. {@code
   * volatile} because a {@code close()}/{@code start()} pair hands the poll body to a different
   * thread. Normally mutated only by the thread running a cycle; on the self-close path two threads
   * may both set it, which is harmless for a flag that is only ever set to {@code true}.
   */
  private volatile boolean zeroHorizonViolationLogged;

  // Reads "now" for the age of the oldest FAILED entry (streamrune.outbox.blockage_age_seconds),
  // compared with the instant the store stamped it with. The builder's clock, or the system's.
  private final TimeSource time;

  private final StreamRuneTracing tracing;

  /** Whether {@link #tracing} records the outbox area, read once. */
  private final boolean traced;

  /**
   * Starts the span {@value TraceAttributes#OUTBOX_PUBLISH} of each entry's hand-off, which the
   * publisher calls; {@link OutboxEntrySpans#NONE} when the outbox area is not traced.
   */
  private final OutboxEntrySpans entrySpans;

  private OutboxPoller(Builder builder) {
    this.closeJoinTimeoutMs = builder.closeJoinTimeoutMs;
    this.store = builder.store;
    this.publisher = builder.publisher;
    this.tracing = GuardedTracing.of(builder.tracing, builder.metrics);
    this.traced = tracing.enabled(TracingArea.OUTBOX);
    this.entrySpans = traced ? this::startPublishSpan : OutboxEntrySpans.NONE;
    this.maxInFlightHorizon = normalizeHorizon(builder.publisher.inFlightHorizon());
    this.retryPolicy = builder.retryPolicy;
    this.batchSize = builder.batchSize;
    this.pollInterval = builder.pollInterval;
    this.pollIntervalNanos = TimeUnit.NANOSECONDS.convert(builder.pollInterval);
    this.drainBudgetNanos = drainBudgetNanos(builder.pollInterval);
    this.drainTicker = builder.drainTicker;
    this.metrics = GuardedMetrics.of(builder.metrics, "OutboxPoller");
    this.appendSignal = builder.appendSignal;
    this.orderingMode = builder.orderingMode;
    this.claimLease = builder.claimLease;
    this.time = TimeSource.of(builder.clock);
    this.claimedBy = builder.store.claimedBy();
    Duration maxBackoff =
        pollInterval.compareTo(MAX_FAILURE_BACKOFF) > 0 ? pollInterval : MAX_FAILURE_BACKOFF;
    // The degradation gauge hears every change of the failure count at once: a failure after a
    // stored batch shows on it before the next cycle samples it.
    this.pollLoop =
        new ResilientPollLoop(
            "outbox-poller",
            () -> !Thread.currentThread().isInterrupted(),
            () -> pollInterval,
            this::awaitNextCycle,
            pollInterval,
            maxBackoff,
            this::reportRelayDegradation);
  }

  /**
   * The wait after a cycle that returned: {@code interval}, cut short by an append only when the
   * cycle left the relay {@linkplain #settle wakeable}.
   */
  private void awaitNextCycle(Duration interval) throws InterruptedException {
    wokenByAppend =
        AppendWait.await(wakeable ? appendSignal : AppendSignal.NOOP, servedSignal, interval);
  }

  /** Writes the degradation gauge with the poll loop's new failure count. */
  private void reportRelayDegradation(int consecutiveFailures) {
    if (metrics == StreamRuneMetrics.NOOP) {
      return;
    }
    metrics.recordOutboxRelayDegradation(consecutiveFailures);
  }

  /**
   * Starts the background virtual thread. start()/close() pairs are repeatable; may be restarted
   * after close(). A start() that runs while a close() waits for the poll thread waits for that
   * close() first, so a close() never finds a relay that is started and has no thread yet.
   *
   * @throws IllegalStateException if already started
   */
  public void start() {
    closeLock.lock();
    try {
      startSerially();
    } finally {
      closeLock.unlock();
    }
  }

  private void startSerially() {
    if (!started.compareAndSet(false, true)) {
      throw new IllegalStateException("OutboxPoller already started — call start() exactly once");
    }
    LOG.info(
        "Outbox relay started: orderingMode={}, batchSize={}, pollInterval={}, claimLease={}",
        orderingMode,
        batchSize,
        pollInterval,
        claimLease);
    deliveryTrouble = null;
    var interrupts = new InterruptDeferral();
    Thread t = Thread.ofVirtual().name("outbox-poller").unstarted(() -> loop(interrupts));
    pollThread = new PollThread(t, interrupts);
    t.start();
  }

  private void loop(InterruptDeferral interrupts) {
    // ResilientPollLoop logs cycle failures (e.g. EventStoreException from loadPending) and
    // retries with capped exponential backoff. The relay only stops on close()/interrupt.
    pollLoop.run(() -> pollCycle(interrupts));
  }

  /** A started poll thread and the interrupt deferral {@link #close()} stops it through. */
  private record PollThread(Thread thread, InterruptDeferral interrupts) {}

  /**
   * Number of poll cycles that failed in a row; {@code 0} once a cycle completes, and from the
   * moment the running cycle stores the outcome of a batch until the next failure. A cycle that
   * stores a batch and then fails still counts as one more failure in a row; a cycle that the stop
   * ends before its claim clears nothing. A non-zero value means the relay is degraded — still
   * running, retrying with backoff.
   */
  public int consecutiveFailures() {
    return pollLoop.consecutiveFailures();
  }

  /**
   * Runs one poll cycle synchronously. Package-private for testing; production code uses {@link
   * #start()}.
   */
  void pollCycle() {
    pollCycle(new InterruptDeferral());
  }

  /**
   * One poll cycle: the once-per-cycle checks and gauges, then batch after batch while the last one
   * lets the cycle claim again (see {@link #processBatch}), the thread was not interrupted and the
   * cycle is inside its {@linkplain #DRAIN_BUDGET_POLL_INTERVALS drain budget}. Without the drain
   * the relay waited a full poll interval after every batch, capping its throughput at {@code
   * batchSize / pollInterval} however deep the backlog, and a stream at one entry per poll
   * interval. A failure of any batch ends the cycle as a failed one; the outcomes of the batches
   * before it are already stored.
   */
  private void pollCycle(InterruptDeferral interrupts) {
    // The first-cycle legacy-data check runs before the gauges and independently
    // of them (a WARN must not depend on metrics wiring); it never aborts the cycle either.
    checkLegacyNullAggregateFailedOnce();
    // Sample the observability gauges at the top of the cycle, before loadPending claims anything,
    // so the backlog reflects the true PENDING count (undelivered events awaiting a broker) even on
    // an idle cycle. Decoupled from delivery: a backlog-count failure never aborts the cycle. Once
    // per cycle, not per batch: three counts per batch would add load exactly while a backlog
    // drains. A cycle an append woke samples only when a poll interval has passed, so a steady
    // stream of appends does not multiply the counts.
    long cycleStart = drainTicker.getAsLong();
    if (!wokenByAppend || cycleStart - sampledAtNanos >= pollIntervalNanos) {
      sampledAtNanos = cycleStart;
      sampleObservability();
    }
    wokenByAppend = false;
    var drain = new Drain();
    CycleEnd end = CycleEnd.FAILED;
    try {
      end = drainBatches(interrupts, drain, cycleStart);
    } finally {
      // Any cycle that did not reach the budget — a normal ending or a failure — ends a streak.
      if (end != CycleEnd.BUDGET) {
        budgetYieldStreak.set(0);
      }
      settle(end, drain);
      if (drain.claimedEntries > 0) {
        LOG.debug(
            "Outbox relay cycle ended after {} batch(es) and {} claimed entries; reason {}",
            drain.batches,
            drain.claimedEntries,
            end);
      }
    }
  }

  /**
   * Decides whether an append may end the wait after the cycle, and from which value of the signal
   * on. It may after a cycle that delivered everything it claimed and stopped for want of more;
   * never after one that ended on a failure, nor while the cycles since such a one claimed nothing
   * (an idle cycle says nothing about the transport: during an outage the entries sit in their
   * backoff), nor after one that used its drain budget, whose pause is the point. A cycle whose
   * claim threw is followed by the poll loop's backoff and leaves the state of delivery as it was:
   * a failing claim is the store's, not the transport's, so the next cycle that ends empty is
   * wakeable again unless delivery was failing before. A batch in hand whose publish or outcome
   * threw counts as a failure of delivery.
   */
  private void settle(CycleEnd end, Drain drain) {
    switch (end) {
      case EMPTY, PARTIAL_NO_STREAM -> {
        deliveryTroubled = deliveryTroubled && drain.batches == 0;
        servedSignal = drain.signalBeforeClaim;
        wakeable = !deliveryTroubled;
      }
      case PARTIAL_NEW_ARRIVALS -> {
        // The last claim took the heads of streams that were written since the claim before it and
        // may have left their successors. Their appends changed the signal since that claim, so
        // from there on the wait is the minimum idle time.
        deliveryTroubled = false;
        servedSignal = drain.signalBeforePreviousClaim;
        wakeable = true;
      }
      case BUDGET -> {
        deliveryTroubled = false;
        wakeable = false;
      }
      // The relay stops; what the next start finds decides.
      case STOP -> wakeable = false;
      case FAILED -> {
        deliveryTroubled = deliveryTroubled || drain.batchInHand;
        wakeable = false;
      }
      default -> {
        deliveryTroubled = true;
        wakeable = false;
      }
    }
  }

  /** Claims and publishes batches until one ends the cycle; returns why it ended. */
  private CycleEnd drainBatches(InterruptDeferral interrupts, Drain drain, long cycleStart) {
    while (true) {
      CycleEnd end = processBatch(interrupts, drain);
      if (end != null) {
        return end;
      }
      // A stop delivered by the batch's resume() ends the cycle before the next claim.
      if (Thread.currentThread().isInterrupted()) {
        return CycleEnd.STOP;
      }
      if (drainTicker.getAsLong() - cycleStart >= drainBudgetNanos) {
        reportDrainBudgetReached(drain.batches);
        return CycleEnd.BUDGET;
      }
    }
  }

  /**
   * Why a poll cycle stopped claiming, named in the DEBUG line of each cycle that claimed
   * something.
   */
  private enum CycleEnd {
    /** The last claim found nothing. */
    EMPTY,
    /** A partial batch shared no stream with the partial batch before it: only new arrivals. */
    PARTIAL_NEW_ARRIVALS,
    /** A partial batch delivered no entry of a stream: the claimable backlog is exhausted. */
    PARTIAL_NO_STREAM,
    /** The cycle used its drain budget. */
    BUDGET,
    /** An entry of the batch failed TRANSPORT. */
    TRANSPORT,
    /** An entry of the batch was handed off and its outcome is unknown. */
    IN_FLIGHT,
    /** A publish of the batch was interrupted after it started. */
    INTERRUPTED,
    /** A stop was requested. */
    STOP,
    /** The publish deadline left entries of the batch unattempted. */
    DEADLINE,
    /** The batch claimed again an entry the batch before it failed. */
    RETRY_AT_ONCE,
    /** The batch delivered nothing. */
    NOTHING_DELIVERED,
    /** A store call failed; the poll loop logs it and backs off. */
    FAILED
  }

  /**
   * What one poll cycle carries from one batch to the next: counts for its DEBUG line, and what the
   * previous batch failed and delivered. Relay-local and discarded with the cycle; never a claim.
   */
  private static final class Drain {

    private int batches;

    private int claimedEntries;

    /**
     * The entries the previous batch failed: a batch that claims one of them again (its retry was
     * due at once, as with a zero or near-zero initial delay) ends the cycle, so the drain attempts
     * such an entry at most twice per cycle instead of walking its ladder batch after batch. A
     * retry that comes due later in the cycle is claimed and attempted like any other entry, paced
     * by its own backoff.
     */
    private final Set<OutboxEntryId> failedInPreviousBatch = new HashSet<>();

    /** The streams the previous batch delivered. */
    private Set<StreamId> deliveredByPreviousBatch = Set.of();

    /** Whether the previous batch came back partial; {@code false} before the first batch. */
    private boolean previousBatchPartial;

    /** The append signal's value before the last claim. */
    private long signalBeforeClaim;

    /** The append signal's value before the claim before that. */
    private long signalBeforePreviousClaim;

    /** Whether a claimed batch is being published or its outcome stored. */
    private boolean batchInHand;
  }

  /**
   * Logs a cycle that drained batches until its budget: at INFO on the first of a streak of such
   * cycles and on every {@value #BUDGET_YIELD_LOG_EVERY}th, so a relay that cannot catch up is
   * visible in the logs as well as in {@code streamrune.outbox.pending}.
   */
  private void reportDrainBudgetReached(int batches) {
    int streak = budgetYieldStreak.incrementAndGet();
    if (streak == 1 || streak % BUDGET_YIELD_LOG_EVERY == 0) {
      LOG.info(
          "Outbox relay is draining a backlog at its full rate: {} consecutive poll cycle(s)"
              + " reached the drain budget of {} poll intervals ({} batches this cycle); the"
              + " gauges are sampled once per cycle",
          streak,
          DRAIN_BUDGET_POLL_INTERVALS,
          batches);
    } else {
      LOG.debug(
          "Outbox relay drained {} batches and reached its drain budget ({} consecutive"
              + " cycles); yielding to the schedule",
          batches,
          streak);
    }
  }

  /**
   * Claims, publishes and records one batch, and decides whether the cycle may claim the next one
   * at once. It may when the batch resolved (see {@link BatchOutcome}), claimed no entry the
   * previous batch failed, and either came back full or delivered an entry of a stream — unless the
   * batch is partial and so was the batch before it, and the two share no stream: then it found
   * only entries written since, and there is no queue to drain. A partial batch on a
   * stream-carrying channel does not mean the backlog is exhausted: a claim takes one head per
   * stream, so a batch is partial whenever fewer streams than {@code batchSize} have a claimable
   * head, however deep their queues; once it delivered their heads, the next claim finds their
   * successors. Entries without a stream have no such successor: a partial batch of them ends the
   * cycle.
   *
   * <p>No claim crosses from one batch to the next: every entry of a batch that lets the cycle go
   * on was delivered, re-armed for a retry, failed, or lost to another relay's lease before the
   * next claim; a batch that keeps a claim (an in-flight or interrupted hand-off) or released one
   * (an unattempted tail) ends the cycle.
   *
   * @param drain the state of the cycle; updated with this batch
   * @return {@code null} to claim the next batch at once, otherwise why the cycle ends
   */
  private CycleEnd processBatch(InterruptDeferral interrupts, Drain drain) {
    // Anchor the publish deadline BEFORE loadPending claims anything. loadPending stamps
    // claimed_at (the DB clock) as it runs; capturing the base here — rather than after it returns
    // — charges the claim-query latency (RECLAIM_EXPIRED + claim CTE on a large backlog, or a GC
    // pause) AGAINST the publish budget instead of silently extending the window past claimed_at +
    // fraction*lease and eroding the margin below the lease-reclaim horizon. Wall-clock time, not
    // the poller's clock: the publisher compares the deadline with Instant.now(). Taken again for
    // every batch of a drain, so each batch has its own full budget.
    Instant claimBase = Instant.now();
    Duration lease = claimLease;
    drain.signalBeforePreviousClaim = drain.signalBeforeClaim;
    drain.signalBeforeClaim = appendSignal.current();
    List<OutboxEntry> pending = claim(interrupts);
    if (pending == null) {
      return CycleEnd.STOP;
    }
    if (pending.isEmpty()) {
      return CycleEnd.EMPTY;
    }
    drain.batches++;
    drain.claimedEntries += pending.size();
    boolean claimedARetryDueAtOnce = false;
    for (OutboxEntry entry : pending) {
      if (drain.failedInPreviousBatch.contains(entry.id())) {
        claimedARetryDueAtOnce = true;
        break;
      }
    }
    drain.batchInHand = true;
    BatchOutcome outcome =
        traced
            ? publishTraced(pending, claimBase, lease, interrupts)
            : publishAndRecord(pending, claimBase, lease, interrupts);
    drain.batchInHand = false;
    // The batch's outcome is stored: the relay works, whatever the outcome was. Clearing the
    // failure count now, rather than when the cycle returns, keeps health and the degradation
    // gauge (which the poll loop updates on every change) from reading degraded through a whole
    // drain after one failed cycle.
    pollLoop.recordProgress();
    drain.failedInPreviousBatch.clear();
    drain.failedInPreviousBatch.addAll(outcome.failed());
    if (outcome.end() != null) {
      return outcome.end();
    }
    if (claimedARetryDueAtOnce) {
      return CycleEnd.RETRY_AT_ONCE;
    }
    boolean partial = pending.size() < batchSize;
    CycleEnd end = null;
    if (partial && outcome.deliveredStreams().isEmpty()) {
      end = CycleEnd.PARTIAL_NO_STREAM;
    } else if (partial
        && drain.previousBatchPartial
        && !containsAStreamOf(pending, drain.deliveredByPreviousBatch)) {
      end = CycleEnd.PARTIAL_NEW_ARRIVALS;
    }
    drain.deliveredByPreviousBatch = outcome.deliveredStreams();
    drain.previousBatchPartial = partial;
    return end;
  }

  /** Whether one of {@code entries} belongs to one of {@code streams}. */
  private static boolean containsAStreamOf(List<OutboxEntry> entries, Set<StreamId> streams) {
    for (OutboxEntry entry : entries) {
      if (entry.streamId() != null && streams.contains(entry.streamId())) {
        return true;
      }
    }
    return false;
  }

  /**
   * Claims the next batch with {@link #close()}'s interrupt held back. On a virtual thread an
   * interrupt that reaches the claim statement fails the call at the socket, while the database may
   * still commit it: the claimed entries would stay {@code IN_PROGRESS} for a full lease with no
   * relay to deliver or release them. Held back, a stop that arrives during the claim is delivered
   * once it returns, and the batch is released whole before anything is handed off. The {@code
   * RECLAIM_EXPIRED} statement that precedes the claim inside {@code loadPending} is held the same
   * way.
   *
   * @return the claimed entries, or {@code null} when a stop was requested before the claim
   */
  private List<OutboxEntry> claim(InterruptDeferral interrupts) {
    if (interrupts.defer()) {
      interrupts.resume();
      return null;
    }
    try {
      return store.loadPending(batchSize);
    } finally {
      interrupts.resume();
    }
  }

  /** {@link #publishAndRecord} inside the batch's {@code outbox/relay} span. */
  private BatchOutcome publishTraced(
      List<OutboxEntry> pending, Instant claimBase, Duration lease, InterruptDeferral interrupts) {
    TraceScope scope =
        guardedStart(
            TraceAttributes.OUTBOX_RELAY,
            SpanKind.INTERNAL,
            SpanAttributes.builder().put(TraceAttributes.BATCH_SIZE, pending.size()).build(),
            SpanLink.NONE);
    try {
      BatchOutcome outcome = publishAndRecord(pending, claimBase, lease, interrupts);
      scope.setAttribute(TraceAttributes.OUTBOX_PUBLISHED, outcome.confirmed());
      scope.setAttribute(TraceAttributes.OUTBOX_FAILED, outcome.failed().size());
      scope.recordSuccess();
      return outcome;
    } catch (Throwable t) {
      scope.recordError(t);
      throw t;
    } finally {
      scope.close();
    }
  }

  /**
   * What one batch came to: how many entries the copy of the publisher's confirmed set held, which
   * every decision and the batch's span read; {@code end}, why the batch ends the cycle, or {@code
   * null} when it resolved; the entries it failed; and the streams it delivered. A batch resolved
   * when at least one entry was confirmed and marked delivered, every other claimed entry failed
   * for itself alone (an ENTRY rejection, a terminal {@code FAILED}, a lease lost to another
   * relay), and no stop was requested while it ran. A batch that delivered nothing has not
   * resolved: rejections with no delivery beside them are no evidence of a healthy transport (a
   * receiver answering 404 to everything after a deploy), and draining would walk the whole backlog
   * up its retry ladders. Nor has a batch with an entry the deadline or a stop left unattempted, a
   * TRANSPORT failure, an IN_FLIGHT hand-off or an interrupted publish: claiming the next batch at
   * once would hammer a degraded transport or outrun a stop, so the cycle ends and the relay waits
   * its poll interval.
   */
  private record BatchOutcome(
      int confirmed, CycleEnd end, Set<OutboxEntryId> failed, Set<StreamId> deliveredStreams) {}

  /** Publishes one claimed, non-empty batch and stores its outcome. */
  private BatchOutcome publishAndRecord(
      List<OutboxEntry> pending, Instant claimBase, Duration lease, InterruptDeferral interrupts) {
    // Bound this batch's publish to a deadline strictly below the claim lease. The publisher
    // stops attempting entries once the deadline passes; the never-attempted ones are released at
    // the end of the batch — never left for a second relay racing this one past the lease.
    Instant publishDeadline = publishDeadlineFor(claimBase, lease);
    // A stop that arrived while the batch was being claimed: hand nothing off, release it all.
    var result =
        Thread.currentThread().isInterrupted()
            ? NOTHING_ATTEMPTED
            : publish(pending, publishDeadline);
    // Record the outcome with close()'s interrupt held back: on a virtual thread every JDBC call
    // made with the flag set fails at the socket, which would lose the deliveries the transport
    // has already confirmed. A stop requested meanwhile is delivered once the outcome is stored.
    boolean stopping = interrupts.defer();
    try {
      return recordOutcome(pending, result, claimBase, publishDeadline, lease, stopping);
    } finally {
      interrupts.resume();
    }
  }

  /** Hands the batch to the publisher, and says since when for {@link #publishOverdue()}. */
  private OutboxPublisher.BatchResult publish(List<OutboxEntry> pending, Instant deadline) {
    publishStartedNanos = drainTicker.getAsLong();
    try {
      return publisher.publishBatch(pending, deadline, entrySpans);
    } finally {
      publishStartedNanos = null;
    }
  }

  /**
   * Starts the span {@value TraceAttributes#OUTBOX_PUBLISH} of {@code entry}'s hand-off, of kind
   * {@code PRODUCER}, so the spans of the broker client's own instrumentation nest under it. The
   * span links to the trace of the command that wrote the entry when the entry carries a {@link
   * OutboxEntry#traceLink() traceLink} with valid W3C ids; {@link SpanLink#NONE}, and a store of
   * another kind that hands back malformed ids, give a span without a link.
   */
  private TraceScope startPublishSpan(OutboxEntry entry) {
    SpanLink link = entry.traceLink();
    return guardedStart(
        TraceAttributes.OUTBOX_PUBLISH,
        SpanKind.PRODUCER,
        SpanAttributes.builder()
            .put(TraceAttributes.OUTBOX_ENTRY_ID, LogSanitizer.sanitizeForTrace(entry.id().value()))
            .put(TraceAttributes.OUTBOX_PAYLOAD_TYPE, entry.payloadType())
            .build(),
        link.isW3c() ? link : SpanLink.NONE);
  }

  /**
   * Starts an outbox span. The relay's tracing is guarded, so the tracing can never change a
   * delivery: a {@code start} that throws gives {@link TraceScope#NOOP}, the scope swallows what
   * its own methods throw, and the relay delivers every entry as it would untraced.
   */
  private TraceScope guardedStart(
      String spanName, SpanKind kind, SpanAttributes attributes, SpanLink link) {
    return tracing.start(TracingArea.OUTBOX, spanName, kind, attributes, link, SpanBaggage.KEEP);
  }

  /**
   * Stores the outcome of one batch: confirmed entries are marked delivered, failures go through
   * {@link #recordFailure}, and entries the batch never attempted are released. Runs with {@link
   * #close()}'s interrupt deferred. Copies the publisher's confirmed set once and decides every
   * entry against that copy, in one pass over the claimed entries: an id the publisher adds after
   * it returned, against its contract, was not marked delivered, so it is not counted as delivered
   * either; it is released with the never-attempted entries. Hands back what it found.
   *
   * @param stopping whether a stop was requested during the batch: it ends the cycle, and changes
   *     the log wording for the released entries
   * @return the outcome, with why the batch ends the cycle, or {@code null} when it delivered at
   *     least one entry and every entry resolved for itself: none was left unattempted, and none
   *     failed TRANSPORT, IN_FLIGHT or by an interrupt (see {@link BatchOutcome})
   */
  private BatchOutcome recordOutcome(
      List<OutboxEntry> pending,
      OutboxPublisher.BatchResult result,
      Instant claimBase,
      Instant publishDeadline,
      Duration lease,
      boolean stopping) {
    // One immutable snapshot of the confirmed ids for markDeliveredAll, the pass over the entries
    // and the streak bookkeeping below, so a late mutation of the live set cannot reach them: an
    // entry counted as delivered is always one that was marked delivered.
    Set<OutboxEntryId> confirmed = Set.copyOf(result.confirmed());
    int delivered = markDelivered(confirmed);
    BatchTally tally = resolveEntries(pending, result, confirmed);
    updateTransportStreak(confirmed, tally.transportFailures);
    if (!confirmed.isEmpty()) {
      deliveryTrouble = null;
    } else if (tally.transportFailures + tally.inFlightFailures > 0) {
      // An unconfirmed entry is due once its claim runs out, a refused one after its backoff.
      Duration dueIn = tally.inFlightFailures > 0 ? claimLease : Duration.ZERO;
      if (tally.maxTransportBackoff != null && tally.maxTransportBackoff.compareTo(dueIn) > 0) {
        dueIn = tally.maxTransportBackoff;
      }
      deliveryTrouble = new DeliveryTrouble(nanosFromNow(dueIn));
    }
    if (tally.transportFailures > 0) {
      warnTransportFailures(pending, confirmed, tally);
    }
    if (tally.inFlightFailures > 0) {
      // ONE aggregated WARN per batch, mirroring the transport WARN above:
      // a post-hand-off outage fails the WHOLE claimed batch the same way, so N identical per-entry
      // lines per batch were pure noise. Names the recovery mechanism and the gauge to watch,
      // because the pending backlog gauge deliberately does NOT move for these entries.
      LOG.warn(
          "Outbox delivery is IN-FLIGHT/unconfirmed for {} of {} claimed entries (result unknown,"
              + " they may still be delivered); leaving them claimed for lease-reclaim rather than"
              + " releasing them (avoids a duplicate + same-aggregate reorder). They stay"
              + " IN_PROGRESS, so watch streamrune.outbox.in_flight — streamrune.outbox.pending"
              + " does NOT count them: {}",
          tally.inFlightFailures,
          pending.size(),
          tally.lastInFlightError);
    }
    if (tally.interruptedPublishes > 0) {
      LOG.info(
          "Outbox relay interrupted while publishing {} of {} claimed entries; the transport may"
              + " still deliver them, so their claims are held until the {}s claim lease expires"
              + " and the next relay redelivers them",
          tally.interruptedPublishes,
          pending.size(),
          lease.toSeconds());
    }
    if (!tally.unattemptedEntries.isEmpty()) {
      releaseUnattempted(
          tally.unattemptedEntries,
          confirmed.size(),
          pending.size(),
          claimBase,
          publishDeadline,
          lease,
          stopping);
    }
    return new BatchOutcome(
        confirmed.size(),
        cycleEnd(stopping, tally, delivered),
        tally.failedIds,
        tally.deliveredStreams);
  }

  /**
   * What the pass over one batch's claimed entries found: the entries it left unattempted, failed
   * and delivered, and the per-batch failure tallies behind the batch's aggregated log lines and
   * the consecutive-transport streak.
   */
  private static final class BatchTally {

    /**
     * Entries the batch's publish never reached, collected so their claims can be released together
     * at the end of the batch (see releaseUnattempted).
     */
    private final List<OutboxEntry> unattemptedEntries = new ArrayList<>();

    /** The entries this batch failed, for the drain's decisions. */
    private final Set<OutboxEntryId> failedIds = new HashSet<>();

    /** The streams this batch delivered, for the drain's decisions. */
    private final Set<StreamId> deliveredStreams = new HashSet<>();

    // Per-batch transport tally: how many entries this batch deferred on a TRANSPORT
    // failure, the longest backoff stamped for them, and one representative entry + cause (the
    // entry with the most transport failures in a row, so one that waits while others are
    // delivered is named) — the inputs to the consecutive-transport streak and to the single
    // aggregated WARN.
    private int transportFailures;
    private Duration maxTransportBackoff;
    private String representativeError;
    private OutboxEntryId representativeEntryId;
    private int representativeStreak;

    /**
     * Count of resolved-but-non-transport, non-in-flight failures this batch (an ENTRY ladder
     * rejection, a terminal FAILED, or a lost-lease no-op — everything recordFailure bins as
     * FailureOutcome.OTHER). Needed to tell "every RESOLVED entry failed transport" apart from
     * "every claimed entry failed transport" — the latter also counts unattempted
     * (deadline-truncated) entries as if they were transport evidence, which they are not.
     */
    private int entryFailures;

    // The same per-batch aggregation for IN_FLIGHT hand-offs. A stalled
    // backend that accepts the request and then drops the connection produces one IN_FLIGHT per
    // claimed entry; one WARN per entry per batch would be the exact log flood the transport
    // path avoids.
    private int inFlightFailures;
    private String lastInFlightError;

    /** Entries whose publish was cut short by an interrupt: held like IN_FLIGHT, logged apart. */
    private int interruptedPublishes;

    /**
     * Counts the failure of {@code id}, which recordFailure binned as {@code outcome}; {@code
     * transportStreak} is how often the transport failed it in a row.
     */
    void countFailure(
        OutboxEntryId id, Exception failure, FailureOutcome outcome, int transportStreak) {
      if (outcome.interrupted()) {
        interruptedPublishes++;
      } else if (outcome.transportBackoff() != null) {
        transportFailures++;
        if (representativeEntryId == null || transportStreak >= representativeStreak) {
          // A null-error failure is binned TRANSPORT, so transport does not imply a
          // non-null exception — mirror recordFailure's placeholder message for the aggregation.
          representativeError = failure != null ? messageOf(failure) : "not confirmed by broker";
          representativeEntryId = id;
          representativeStreak = transportStreak;
        }
        if (maxTransportBackoff == null
            || outcome.transportBackoff().compareTo(maxTransportBackoff) > 0) {
          maxTransportBackoff = outcome.transportBackoff();
        }
      } else if (outcome.inFlight()) {
        inFlightFailures++;
        lastInFlightError = messageOf(failure); // in-flight implies a non-null exception
      } else {
        // An ENTRY-ladder rejection, a terminal FAILED, or a lost-lease no-op — this entry
        // RESOLVED this batch but not as transport evidence.
        entryFailures++;
      }
    }
  }

  /**
   * Marks the confirmed entries delivered.
   *
   * @return how many of them this relay transitioned
   */
  private int markDelivered(Set<OutboxEntryId> confirmed) {
    if (confirmed.isEmpty()) {
      return 0;
    }
    int transitioned = store.markDeliveredAll(confirmed, claimedBy);
    if (transitioned < confirmed.size()) {
      // Lost lease for the missing ids: another relay recorded their outcome (expected under
      // failover). This is a benign no-op — log and continue, never throw.
      LOG.warn(
          "Outbox markDeliveredAll transitioned {} of {} confirmed entries; {} lost their lease"
              + " (claimed by another relay) and were skipped",
          transitioned,
          confirmed.size(),
          confirmed.size() - transitioned);
    }
    return transitioned;
  }

  /**
   * Decides every claimed entry against the confirmed snapshot, in one pass: a confirmed entry's
   * stream is delivered, an entry the publisher neither confirmed nor failed was never attempted,
   * and a failed one goes through {@link #recordFailure}.
   */
  private BatchTally resolveEntries(
      List<OutboxEntry> pending, OutboxPublisher.BatchResult result, Set<OutboxEntryId> confirmed) {
    var tally = new BatchTally();
    for (OutboxEntry entry : pending) {
      if (confirmed.contains(entry.id())) {
        if (entry.streamId() != null) {
          tally.deliveredStreams.add(entry.streamId());
        }
        continue;
      }
      if (!result.failed().containsKey(entry.id())) {
        // The batch's publish hit its deadline (or a stop) before reaching this entry — it was
        // NEVER
        // attempted. It must NOT go through recordFailure: that would burn a retry attempt (and
        // could eventually terminal-FAIL) an entry no broker ever saw. Nor may it simply stay
        // claimed. Every truncation path breaks BEFORE the hand-off (the deadline and interrupt
        // checks OutboxPublisher.publishSequentially makes before each publish;
        // RabbitMqOutboxPublisher's stopPublishing latch, set before basicPublish; the stop check
        // in publishAndRecord), so nothing exists at the transport for it and there is nothing a
        // release could duplicate — the exact opposite of the IN_FLIGHT and interrupted cases,
        // where holding is required. Held, it would keep its aggregate un-claimable for a FULL
        // LEASE with no path for this live relay to release its own claim.
        tally.unattemptedEntries.add(entry);
        continue;
      }
      Exception failure = result.failed().get(entry.id());
      tally.failedIds.add(entry.id());
      FailureOutcome outcome = recordFailure(entry, failure);
      tally.countFailure(entry.id(), failure, outcome, transportStreakOf(entry.id()));
    }
    return tally;
  }

  /**
   * Maintains the relay-wide consecutive-TRANSPORT streak that paces transport retries (the
   * per-entry rungs — the other half of the cadence input — are advanced inside recordFailure, one
   * rung per transport failure of that entry, and cleared on confirm here).
   *
   * <p>Strictly evidence-based, and only from batches that actually resolved a publish: a confirmed
   * delivery PROVES the transport works (reset — the next failure re-probes fast), while a batch
   * whose resolved publishes all failed broker-wide means the outage is still on (escalate one
   * rung). Every other shape carries no evidence and must leave the streak alone: an idle cycle (it
   * claims nothing and never gets here — during an outage MOST cycles are idle because the backlog
   * sits inside its backoff window, so resetting on one would flatten the escalation back to
   * initialDelay forever), a deadline-truncated batch, and IN_FLIGHT-only or ENTRY-only outcomes
   * (different mechanisms — see recordFailure). A batch that failed transport ends its cycle, so
   * "consecutive all-transport batches" and "cycles" count the same thing.
   */
  private void updateTransportStreak(Set<OutboxEntryId> confirmed, int transportFailures) {
    if (!confirmed.isEmpty()) {
      transportStreak.set(0);
      // A confirm also proves the CONFIRMED entries' own delivery paths — clear their
      // per-entry streaks so the bounded map tracks only entries that are still failing. Entries
      // that KEEP failing transport keep their rungs; that is the point of the per-entry streak:
      // a poisoned head's escalation must survive healthy traffic confirming around it.
      for (OutboxEntryId id : confirmed) {
        entryTransportStreaks.remove(id);
      }
    } else if (transportFailures > 0) {
      transportStreak.updateAndGet(streak -> Math.min(streak + 1, MAX_TRANSPORT_STREAK));
    }
  }

  /**
   * ONE aggregated WARN per batch instead of one identical line per entry: a 100-entry backlog
   * against a down broker would emit 100 WARNs every poll interval. Names the outage streak and the
   * longest deferral stamped this batch, so the escalating cadence (and the fact that it is capped)
   * is visible to an operator watching the logs.
   */
  private void warnTransportFailures(
      List<OutboxEntry> pending, Set<OutboxEntryId> confirmed, BatchTally tally) {
    // With the SPI's default-TRANSPORT classification this WARN may describe ONE
    // poisoned entry rather than a broker-wide outage. key "broker-wide" on RESOLVED
    // outcomes only, mirroring the relay-streak's own evidence rule — an
    // unattempted (deadline-truncated) entry was never handed to the transport and an IN_FLIGHT
    // hand-off resolved differently, so neither is evidence either way. Counting them in the
    // denominator (transportFailures == pending.size()) undercounted "broker-wide" during a real
    // blocking-connect outage that also truncated the batch, sending the WARN's wording the
    // WRONG way — "NOT broker-wide … possibly a single poisoned entry" while the broker was in
    // fact fully down. even restricted to resolved outcomes, the predicate is vacuously
    // true with exactly one resolved entry (a lone poisoned entry then logs "broker-wide … 1 of
    // 1" every cycle) — hedge it off in that case, and also when the representative entry's own
    // per-entry streak has already outpaced the relay-wide streak (proof that some earlier cycle
    // confirmed other traffic while this entry kept failing: the signature of a single poisoned
    // entry escalating on its own cadence, not a broker-wide outage). Always name a
    // representative entry so the operator can find a poisoned head. The entry id can carry
    // user-derived content (aggregate-seeded ids), so it passes through the LogSanitizer sink
    // guard like every identifier the framework renders into a log record.
    int resolvedEntries = pending.size() - tally.unattemptedEntries.size();
    boolean everyResolvedEntryFailedTransport =
        confirmed.isEmpty()
            && tally.inFlightFailures == 0
            && tally.entryFailures == 0
            && tally.interruptedPublishes == 0;
    // Non-null here: set from entry.id() (never null) in the same branch that counts
    // transportFailures.
    int representativeEntryStreak = transportStreakOf(tally.representativeEntryId);
    int relayStreak = transportStreak.get();
    boolean brokerWide =
        everyResolvedEntryFailedTransport
            && resolvedEntries > 1
            && representativeEntryStreak <= relayStreak;
    LOG.warn(
        "Outbox delivery hit {} for {} of {} claimed entries (e.g. entry {}, failed {}"
            + " times in a row; consecutive all-transport cycles: {}; NOT counted against the {}-attempt per-entry ladder, so"
            + " these failures never terminal-FAIL entries); retry deferred by up to {} —"
            + " escalating toward the {}s cap while the failures last: {}",
        brokerWide
            ? "a broker-wide TRANSPORT failure"
            : "TRANSPORT-classified failures (NOT broker-wide this batch — other claimed entries"
                + " confirmed or resolved differently, too few entries resolved this batch to"
                + " tell, or this entry's own per-entry cadence has outpaced the relay-wide"
                + " streak; possibly a single poisoned entry escalating on its own per-entry"
                + " cadence)",
        tally.transportFailures,
        pending.size(),
        LogSanitizer.sanitizeForLog(tally.representativeEntryId.value()),
        representativeEntryStreak,
        relayStreak,
        retryPolicy.maxAttempts(),
        tally.maxTransportBackoff,
        MAX_RETRY_BACKOFF.toSeconds(),
        tally.representativeError);
  }

  /**
   * Why a batch ends the cycle, in order of precedence, or {@code null} when it delivered at least
   * one entry and every entry resolved for itself.
   */
  private static CycleEnd cycleEnd(boolean stopping, BatchTally tally, int delivered) {
    if (stopping) {
      return CycleEnd.STOP;
    }
    if (tally.transportFailures > 0) {
      return CycleEnd.TRANSPORT;
    }
    if (tally.inFlightFailures > 0) {
      return CycleEnd.IN_FLIGHT;
    }
    if (tally.interruptedPublishes > 0) {
      return CycleEnd.INTERRUPTED;
    }
    if (!tally.unattemptedEntries.isEmpty()) {
      return CycleEnd.DEADLINE;
    }
    if (delivered == 0) {
      return CycleEnd.NOTHING_DELIVERED;
    }
    return null;
  }

  /**
   * Returns the entries a batch's publish never attempted to {@code PENDING}, after every delivered
   * and failed outcome of the batch is stored.
   */
  private void releaseUnattempted(
      List<OutboxEntry> unattemptedEntries,
      int confirmedCount,
      int claimed,
      Instant claimBase,
      Instant publishDeadline,
      Duration lease,
      boolean stopping) {
    if (stopping) {
      LOG.info(
          "Outbox relay stopping after delivering {} of {} claimed entries; releasing the {}"
              + " never-attempted claims for the next relay",
          confirmedCount,
          claimed,
          unattemptedEntries.size());
    } else {
      // Loud, actionable WARN: the batch could not be fully published within the lease-bounded
      // deadline. The deadline is min(fraction*lease, lease - maxInFlightHorizon),
      // so with a Kafka-class in-flight horizon it can be tighter than the
      // fraction alone — report the ACTUAL budget rather than a fixed percentage. Recurrence means
      // the lease is too small for batchSize × worst-case per-entry publish time — raise the lease
      // or lower batchSize (see docs/guide/advanced/outbox.md "Sizing the claim lease").
      long budgetSeconds =
          publishDeadline != null
              ? Math.max(0L, Duration.between(claimBase, publishDeadline).toSeconds())
              : 0L;
      LOG.warn(
          "Outbox publish cycle reached its ~{}s per-batch deadline (of the {}s claim lease, capped "
              + "to keep each wired publisher's in-flight horizon inside the lease) after delivering "
              + "{} of {} claimed entries; releasing the {} never-attempted claims so the next cycle "
              + "can retry them immediately. If this recurs, raise the claim lease or lower "
              + "batchSize (see outbox.md \"Sizing the claim lease\").",
          budgetSeconds,
          lease.toSeconds(),
          confirmedCount,
          claimed,
          unattemptedEntries.size());
    }
    // Released LAST, after every delivered/failed outcome is durable, so an entry can never be
    // back in PENDING while this batch's accounting for it is still pending. Logged first so the
    // diagnostic lands even if the release itself throws — in which case the rows simply stay
    // IN_PROGRESS and lease-reclaim recovers them. releaseClaims is a per-entry CAS on IN_PROGRESS
    // + claimedBy, so entries this relay already lost (lease stolen while the batch ran) are
    // skipped, never stolen back.
    int released = store.releaseClaims(List.copyOf(unattemptedEntries), claimedBy);
    if (released < unattemptedEntries.size()) {
      LOG.warn(
          "Outbox releaseClaims returned {} of {} never-attempted entries to PENDING; {} lost"
              + " their lease (claimed by another relay) and were skipped",
          released,
          unattemptedEntries.size(),
          unattemptedEntries.size() - released);
    }
  }

  /**
   * The instant by which this batch's publish must stop attempting entries, measured from {@code
   * base} — the instant captured just before {@code loadPending} claimed the batch, so claim-query
   * latency is charged against the budget rather than added on top of it. The budget is the smaller
   * of {@link #PUBLISH_DEADLINE_LEASE_FRACTION} of the lease and {@code lease -
   * maxInFlightHorizon}: the fraction bounds the common case, and the {@code lease -
   * maxInFlightHorizon} cap guarantees any entry allowed to START before the deadline still has at
   * least the publisher's in-flight horizon of lease left for its worst-case in-flight duration to
   * resolve before the lease could expire and a second relay reclaim it — closing the batch-tail
   * duplicate/reorder residual. The cap reuses the SAME {@link #maxInFlightHorizon} the {@code
   * build()} guard enforces ({@code lease >= horizon + 1s}), so the two mechanisms uphold one
   * invariant. With a zero horizon it reduces to the fraction of the lease (the unchanged
   * common/no-Kafka case). Returns {@code null} (no deadline) when the store reports a non-positive
   * lease, opting that store out of deadline-bounding.
   *
   * <p>The {@code build()} guard ensures that a publisher with a horizon leaves at least {@link
   * #MIN_PUBLISH_BUDGET} of the lease, so the capped budget is positive. A claim that takes longer
   * than the budget defers the whole batch to the next cycle, surfaced by the deadline WARN.
   */
  private Instant publishDeadlineFor(Instant base, Duration lease) {
    if (lease.isZero() || lease.isNegative()) {
      return null;
    }
    long fractionBudgetMillis = (long) (lease.toMillis() * PUBLISH_DEADLINE_LEASE_FRACTION);
    long horizonCappedBudgetMillis = lease.toMillis() - maxInFlightHorizon.toMillis();
    long budgetMillis = Math.min(fractionBudgetMillis, horizonCappedBudgetMillis);
    return base.plusMillis(budgetMillis);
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

  /**
   * Normalizes a publisher's {@link OutboxPublisher#inFlightHorizon() in-flight horizon} for the
   * publish-deadline cap: a {@code null} or negative horizon (a publisher that leaves nothing in
   * flight, or a misbehaving one) becomes {@link Duration#ZERO}, so the cap degrades to the
   * uncapped {@link #PUBLISH_DEADLINE_LEASE_FRACTION} budget. Mirrors the {@code build()} guard,
   * which likewise treats a null/zero/negative horizon as no constraint.
   */
  private static Duration normalizeHorizon(Duration horizon) {
    return horizon == null || horizon.isNegative() ? Duration.ZERO : horizon;
  }

  /**
   * Reports the outbox observability gauges each poll cycle: the relay degradation gauge ({@code
   * streamrune.outbox.relay.consecutive_failures}) so a stalled-but-alive relay is visible on the
   * metrics endpoint (not only in the logs), the PENDING backlog gauge ({@code
   * streamrune.outbox.pending}), and the IN_PROGRESS backlog gauge ({@code
   * streamrune.outbox.in_flight}). Skipped entirely when no metrics are wired.
   *
   * <p>The in-flight gauge is not a nice-to-have — it is the ONLY backlog signal for a sustained
   * post-hand-off delivery outage. An {@link OutboxPublisher.FailureKind#IN_FLIGHT} failure
   * deliberately holds the claim (see {@link #recordFailure}) instead of releasing the entry back
   * to PENDING, so the whole backlog parks in IN_PROGRESS while {@code streamrune.outbox.pending}
   * reads ~0, {@code streamrune.outbox.delivery_failed} never fires (IN_FLIGHT burns no attempt)
   * and the transport streak stays at zero (IN_FLIGHT is not transport evidence). It is a SEPARATE
   * series rather than being counted into the pending gauge on purpose: folding the two would
   * silently redefine every existing alert written against {@code streamrune.outbox.pending}.
   *
   * <p>Both backlog samples run in their OWN try so an outbox-store outage does not abort the
   * delivery cycle: a transient count failure is logged and swallowed (the gauges hold their last
   * value), a store that does not support {@link OutboxStore#countByStatus} disables the samples
   * permanently, and the outage still surfaces distinctly through the degradation gauge
   * (loadPending failing below drives consecutiveFailures up) rather than as a silently-stale gauge
   * or a killed cycle. They share one try/flag because they share one store capability — a store
   * that can count one status can count the other.
   *
   * <p>The two blockage gauges ({@code streamrune.outbox.blocked_aggregates}, {@code
   * streamrune.outbox.blockage_age_seconds}) are sampled in a second try behind their own flag,
   * {@link #blockageSamplingSupported}, from one {@link OutboxStore#sampleBlockage()} read. The two
   * flags degrade at different levels on purpose: a store without {@code countByStatus} loses a
   * convenience backlog view (DEBUG, {@link #backlogSamplingSupported}), whereas a store without
   * {@code sampleBlockage} loses the <em>primary alert series</em> for a blocked strict aggregate
   * (or a stuck FAILED row on an availability-first channel), so that degrade is logged ONCE at
   * WARN, naming the consequence and the fix. A transient failure of either read is a per-cycle
   * WARN and the gauges hold their last value.
   */
  private void sampleObservability() {
    if (metrics == StreamRuneMetrics.NOOP) {
      return;
    }
    // The metrics are guarded (GuardedMetrics). This runs FIRST in every pollCycle(), before
    // loadPending claims anything: a throw here would abort the ENTIRE outbox poll cycle.
    metrics.recordOutboxRelayDegradation(consecutiveFailures());
    if (backlogSamplingSupported) {
      try {
        metrics.recordOutboxBacklog(store.countByStatus(OutboxStatus.PENDING));
        metrics.recordOutboxInFlight(store.countByStatus(OutboxStatus.IN_PROGRESS));
      } catch (UnsupportedOperationException _) {
        backlogSamplingSupported = false;
        LOG.debug(
            "OutboxStore {} does not support countByStatus; outbox backlog gauges disabled",
            store.getClass().getSimpleName());
      } catch (RuntimeException e) {
        LOG.warn("Failed to sample outbox backlog this cycle: {}", messageOf(e));
      }
    }
    if (!blockageSamplingSupported) {
      return;
    }
    try {
      OutboxStore.BlockageSample s = store.sampleBlockage();
      metrics.recordOutboxBlockedAggregates(s.failedAggregates());
      long age =
          s.oldestFailedAt() == null
              ? 0
              : Math.max(0, Duration.between(s.oldestFailedAt(), time.instant()).toSeconds());
      metrics.recordOutboxBlockageAge(age);
    } catch (UnsupportedOperationException _) {
      blockageSamplingSupported = false;
      LOG.warn(
          "OutboxStore {} does not support sampleBlockage; outbox blockage gauges disabled —"
              + " blockage alerts will NOT fire for this {} channel; implement sampleBlockage()",
          store.getClass().getSimpleName(),
          orderingMode);
    } catch (RuntimeException e) {
      LOG.warn("Failed to sample outbox blockage this cycle: {}", messageOf(e));
    }
  }

  /**
   * A strict channel that holds FAILED rows with no aggregate_id (legacy availability-first data)
   * WARNs once and keeps running — those rows are not heads, never block, and stay resolvable. Runs
   * before sampleObservability and independently of the metrics NOOP guard: a WARN must not depend
   * on metrics wiring.
   */
  private void checkLegacyNullAggregateFailedOnce() {
    if (legacyNullAggregateChecked || orderingMode != OutboxOrderingMode.STRICT_PER_AGGREGATE) {
      return;
    }
    try {
      OutboxStore.BlockageSample sample = store.sampleBlockage();
      legacyNullAggregateChecked = true;
      if (sample.nullAggregateFailed() > 0) {
        LOG.warn(
            "Strict outbox channel holds {} FAILED entries with no aggregate_id (written under"
                + " AVAILABILITY_FIRST): they are not heads, never block, and remain resolvable"
                + " through findByStatus(FAILED) / OutboxFailedReplayer.replay / .skip",
            sample.nullAggregateFailed());
      }
    } catch (UnsupportedOperationException _) {
      // sampleObservability's WARN-once names the missing sampleBlockage(); nothing to check with.
      legacyNullAggregateChecked = true;
      LOG.debug(
          "OutboxStore {} does not support sampleBlockage; legacy null-aggregate check skipped",
          store.getClass().getSimpleName());
    } catch (RuntimeException e) {
      LOG.warn(
          "Could not check for legacy null-aggregate FAILED outbox entries this cycle; retrying"
              + " next cycle: {}",
          messageOf(e));
    }
  }

  /**
   * Returns whether {@link #start()} has been called and {@link #close()} has not. Combined with
   * {@link #isAlive()} this distinguishes a relay that was never started (or was cleanly closed)
   * from one whose poll thread <em>died</em> — {@code isStarted() && !isAlive()} is the dead-relay
   * signal the health check reports DOWN.
   */
  public boolean isStarted() {
    return started.get();
  }

  /**
   * Returns whether the relay's poll thread is currently alive. A started relay whose thread is not
   * alive died unexpectedly (e.g. an {@link Error} escaped the poll loop) — see {@link
   * #isStarted()}.
   */
  public boolean isAlive() {
    PollThread running = pollThread;
    return running != null && running.thread().isAlive();
  }

  /**
   * A batch that delivered nothing and had at least one failure of the transport: a {@code
   * TRANSPORT} failure or an unconfirmed hand-off.
   *
   * @param dueNanos when the last of its entries is due again, on the drain ticker
   */
  private record DeliveryTrouble(long dueNanos) {}

  /**
   * One entry's transport failures in a row on this relay.
   *
   * @param failures how many
   * @param dueNanos when the entry is due again, on the drain ticker
   */
  private record TransportRung(int failures, long dueNanos) {}

  private int transportStreakOf(OutboxEntryId id) {
    TransportRung rung = entryTransportStreaks.get(id);
    return rung == null ? 0 : rung.failures();
  }

  private long nanosFromNow(Duration delay) {
    return drainTicker.getAsLong()
        + Math.clamp(TimeUnit.NANOSECONDS.convert(delay), 0L, YEAR_NANOS);
  }

  /**
   * Whether an entry due at {@code dueNanos} may still come back to this relay. It is claimed
   * within a poll interval or two of being due; without a word of it by then, another relay has it.
   * While a publish runs, the entry may be part of it, so the time stands still.
   */
  private boolean isAwaited(long dueNanos) {
    Long publishing = publishStartedNanos;
    long now = publishing != null ? publishing : drainTicker.getAsLong();
    return now - dueNanos <= 2 * Math.min(pollIntervalNanos, YEAR_NANOS);
  }

  /**
   * Whether the publish that is running has taken longer than the claim lease, so the publisher
   * broke its bound: the entries it holds may be claimed by another relay, and this one delivers
   * nothing until the publish returns. Always {@code false} for a store without a lease.
   */
  boolean publishOverdue() {
    Long since = publishStartedNanos;
    return since != null
        && claimLease.isPositive()
        && drainTicker.getAsLong() - since > TimeUnit.NANOSECONDS.convert(claimLease);
  }

  /**
   * Whether the last batch that says something about the transport delivered nothing because of it:
   * the broker is down, an exchange or a topic is missing, no queue is bound. A batch that delivers
   * an entry ends it. So does time: once the entries were due again and this relay did not get them
   * back, another relay took them.
   */
  boolean deliveriesFailing() {
    DeliveryTrouble trouble = deliveryTrouble;
    return trouble != null && isAwaited(trouble.dueNanos());
  }

  /**
   * How many entries the transport keeps refusing, each at least {@value #WAITING_ENTRY_FAILURES}
   * times in a row on this relay: with other entries delivered, a message the broker cannot route
   * while it routes the rest. Counts at most the entries this relay remembers. An entry leaves the
   * count when it is delivered, or when it was due again and another relay took it.
   */
  int waitingEntries() {
    synchronized (entryTransportStreaks) {
      return (int)
          entryTransportStreaks.values().stream()
              .filter(rung -> rung.failures() >= WAITING_ENTRY_FAILURES)
              .filter(rung -> isAwaited(rung.dueNanos()))
              .count();
    }
  }

  /**
   * Records a per-entry delivery failure. A broker-wide {@link
   * OutboxPublisher.FailureKind#TRANSPORT TRANSPORT} failure is <b>non-counting</b>: it is retried
   * forever with capped backoff ({@link OutboxStore#markRetry}) and never marked terminal, so a
   * routine broker restart cannot terminal-{@code FAILED} the backlog (nor silently un-gate a
   * {@code FAILED} head's successors). A per-{@link OutboxPublisher.FailureKind#ENTRY ENTRY}
   * rejection increments the attempt counter and is marked terminal ({@link
   * OutboxStore#markFailed}) once {@link RetryPolicy#maxAttempts()} is reached; otherwise it is
   * retried with capped backoff. A {@code null} error is <b>unclassifiable</b> — there is no
   * exception to hand to {@link OutboxPublisher#classifyFailure} — so it is binned with the
   * unclassifiable default: non-counting {@code TRANSPORT}. It is deliberately NOT binned {@code
   * IN_FLIGHT}: holding the claim on a shape the wiring never declared would trip the zero-horizon
   * violation guard by design, and nothing proves a hand-off happened. Binning it {@code ENTRY}
   * would walk the counting ladder to terminal {@code FAILED} for exactly the nack/timeout shapes
   * classified as non-counting — reproducing the mass-FAIL the TRANSPORT default avoids, from any
   * custom {@code publishBatch} that followed this method's own javadoc.
   *
   * <p><b>Cadence vs ladder.</b> Only the TRANSPORT path adds a streak — the stronger of the
   * relay-wide {@link #transportStreak} and the entry's own {@link #entryTransportStreaks rung} —
   * to the attempt number handed to {@link RetryPolicy#delayForAttempt}, so a sustained outage AND
   * a persistently transport-failing single entry both escalate their retry cadence (1s, 2s, 4s …
   * up to {@link #MAX_RETRY_BACKOFF}) while the persisted counter stays frozen. Escalating
   * <em>through</em> {@code delayForAttempt} keeps the policy's jitter on every rung, which is what
   * de-correlates several relays' retry instants. An ENTRY rejection is untouched by both streaks:
   * it keeps its own counted-ladder backoff. An {@link OutboxPublisher.FailureKind#IN_FLIGHT
   * IN_FLIGHT} hand-off is not released for retry at all, so it has no cadence to escalate — its
   * redelivery is paced by the claim lease.
   *
   * <p><b>Interrupted publishes.</b> A failure whose cause chain holds an {@link
   * InterruptedException} is a publish that was cut short after it started (a stop arrived while it
   * waited on the transport). It is held like an {@code IN_FLIGHT} hand-off — claim kept, no
   * attempt counted, nothing recorded — before {@link OutboxPublisher#classifyFailure} is
   * consulted: a publisher's classification describes broker outcomes, and for an interruption the
   * outcome is unknown whatever the publisher would answer. It is the relay's own decision, so it
   * is not reported as a zero-horizon contract violation.
   *
   * @param entry the entry that was not delivered
   * @param error the exception that caused the failure. A custom {@code publishBatch} MUST report a
   *     broker nack or a timeout as a TYPED exception describing it (so {@code classifyFailure} can
   *     bin the failure — see the shipped publishers' three-way splits); {@code null} is tolerated
   *     as "failed with no local exception" and is binned as unclassifiable — non-counting {@code
   *     TRANSPORT}, never the counting ladder and never {@code IN_FLIGHT}
   * @return what this failure was, for the caller's per-batch aggregation: {@link
   *     FailureOutcome#transportBackoff()} is the TRANSPORT retry backoff stamped for this entry
   *     (null for every other kind) and feeds the consecutive-transport streak and the aggregated
   *     transport WARN — a transport failure is outage evidence even if {@code markRetry} then lost
   *     its lease, and that case logs its own WARN; {@link FailureOutcome#inFlight()} feeds the
   *     aggregated IN_FLIGHT WARN; {@link FailureOutcome#interrupted()} feeds the
   *     interrupted-publish log line.
   */
  private FailureOutcome recordFailure(OutboxEntry entry, Exception error) {
    if (error != null && isInterruption(error)) {
      // The publish started and was then interrupted: the transport may still deliver it (a Kafka
      // record already in the producer buffer, an HTTP request already written, a RabbitMQ message
      // awaiting its confirm). Releasing it would let a peer relay re-publish it while that copy
      // is still on its way — a duplicate and a same-aggregate reorder. Hold the claim; only
      // lease-reclaim redelivers it.
      LOG.debug(
          "Outbox entry {} publish was interrupted after it started; leaving it claimed for"
              + " lease-reclaim: {}",
          LogSanitizer.sanitizeForLog(entry.id().value()),
          messageOf(error));
      return FailureOutcome.STOP_INTERRUPTED;
    }
    // A failure whose delivery outcome is genuinely UNKNOWN — the message was
    // handed off to the broker but not confirmed (a send/confirm/request timeout; it may still be
    // delivered) — must NOT be markRetry'd. markRetry releases the claim (status -> PENDING,
    // claimed_by cleared), so a second HA relay reclaims and RE-PUBLISHES while our publish is
    // still in-flight: a duplicate AND a same-aggregate reorder. Leave the entry IN_PROGRESS
    // (claimed) so ONLY the lease-reclaim path redelivers it, after the lease (which must exceed
    // the transport's max in-flight horizon) expires and the in-flight publish has resolved.
    if (error != null
        && publisher.classifyFailure(error) == OutboxPublisher.FailureKind.IN_FLIGHT) {
      if (maxInFlightHorizon.isZero()) {
        // Zero-horizon violation: classifyFailure just said "the hand-off may still
        // resolve at the transport" while inFlightHorizon() still reports the ZERO default —
        // "nothing is ever left in flight". The two defaults contradict each other, and the
        // contradiction is dangerous: the build() lease guard SKIPS a zero horizon, so the claim
        // lease was never validated against the transport's real in-flight window. A build-time
        // refusal is impossible in general (the classification is behavioral — a lambda cannot
        // override the default, and an anonymous class may override only classifyFailure), so it
        // is caught here, at the first classified IN_FLIGHT. Fail SAFE: hold the claim for the
        // full lease exactly as for a declared horizon (the code path below is unchanged — never
        // release early), and report LOUDLY so the operator learns the lease guard is not
        // protecting this wiring.
        reportZeroHorizonInFlight(entry, error);
      }
      // No per-entry WARN — a post-hand-off outage fails the whole claimed
      // batch, so recordOutcome logs ONE aggregated WARN per batch from this outcome, exactly as
      // the
      // TRANSPORT path already does. DEBUG keeps the per-entry detail available when needed.
      LOG.debug(
          "Outbox entry {} delivery is IN-FLIGHT/unconfirmed (result unknown, may still be"
              + " delivered); leaving it claimed for lease-reclaim rather than releasing it (avoids a"
              + " duplicate + same-aggregate reorder): {}",
          LogSanitizer.sanitizeForLog(entry.id().value()),
          messageOf(error));
      return FailureOutcome.IN_FLIGHT;
    }
    // The message is persisted (outbox_events.last_error), so it is sanitized at this sink.
    String message =
        LogSanitizer.sanitizeFreeText(
            error != null ? error.getMessage() : "not confirmed by broker");
    // A null error is unclassifiable — classifyFailure's contract takes a never-null
    // failure, so it must not even be called. Bin it with the unclassifiable default: non-counting
    // TRANSPORT (see the method javadoc for why not ENTRY and why not IN_FLIGHT).
    boolean transport =
        error == null || publisher.classifyFailure(error) == OutboxPublisher.FailureKind.TRANSPORT;
    int attempts = entry.attempts() + 1;
    // TRANSPORT never terminal-fails, however many attempts it accrues — that is the guard.
    boolean terminal = !transport && attempts >= retryPolicy.maxAttempts();
    boolean transitioned;
    Duration transportBackoff = null;
    if (terminal) {
      transitioned = store.markFailed(entry.id(), attempts, message, claimedBy);
    } else {
      // A TRANSPORT (non-counting) failure must NOT persist the incremented counter.
      // Persisting attempts+1 during a broker outage lets outage-accrued attempts retroactively
      // terminal-FAIL the entry on its FIRST later ENTRY-classified rejection — before its real
      // per-entry ladder is exhausted (permanent gap + silent same-aggregate reorder once a FAILED
      // head stops gating). Keep the persisted counter flat for transport; only an ENTRY rejection
      // advances the ladder. The backoff is still stamped so the entry keeps backing off.
      int persistedAttempts = transport ? entry.attempts() : attempts;
      // The backoff INPUT is the attempt number plus — for transport only —
      // the STRONGER of this relay's two transport streaks: the relay-wide
      // consecutive-all-transport-cycle streak (broker-wide outages, and the floor for entries the
      // bounded per-entry map evicted) and the entry's OWN consecutive-transport-failure rung (a
      // poisoned head amid healthy traffic — confirms reset the relay-wide streak every cycle, so
      // without the per-entry rung such an entry re-published at initialDelay forever). The
      // persisted counter above stays frozen for transport, so without a streak term
      // the input never grew. The relay-wide streak escalates one rung per all-transport cycle and
      // resets on the first confirmed publish (see recordOutcome); the per-entry rung advances one
      // rung per transport failure of that entry, below, and is cleared when the entry confirms.
      // ENTRY rejections keep their own counted ladder untouched. Composes with a real counted
      // history: an entry that already burned ENTRY attempts starts its transport escalation from
      // that rung, and the cap bounds the sum.
      int backoffAttempt = attempts;
      int entryStreak = 0;
      if (transport) {
        entryStreak = transportStreakOf(entry.id());
        backoffAttempt = attempts + Math.max(transportStreak.get(), entryStreak);
      }
      // Pass the backoff as a Duration; the store DB-stamps next_retry_at = storeNow + backoff on
      // the same clock the claim gate reads, so a skewed relay wall clock cannot collapse the
      // backoff. Cap it so a long outage cannot push next_retry_at arbitrarily far
      // out. Never compute an absolute instant off Instant.now() here.
      Duration backoff = cappedBackoff(retryPolicy.delayForAttempt(backoffAttempt));
      if (transport) {
        // Advance the entry's rung on the failure itself — transport evidence for THIS entry even
        // if markRetry below then loses its lease (matching the relay-wide streak's evidence
        // rule: a transport failure is outage evidence regardless of the lease outcome).
        entryTransportStreaks.put(
            entry.id(),
            new TransportRung(
                Math.min(entryStreak + 1, MAX_TRANSPORT_STREAK), nanosFromNow(backoff)));
      }
      transitioned = store.markRetry(entry.id(), persistedAttempts, message, backoff, claimedBy);
      if (transport) {
        // No per-entry WARN: transport failures are broker-wide, so the whole claimed batch fails
        // together and N identical lines per batch were pure noise. recordOutcome logs one
        // aggregated WARN for the batch from this returned backoff.
        transportBackoff = backoff;
      } else if (transitioned) {
        LOG.warn(
            "Outbox delivery failed for entry {} (attempt {}/{}), retrying in {}: {}",
            LogSanitizer.sanitizeForLog(entry.id().value()),
            attempts,
            retryPolicy.maxAttempts(),
            backoff,
            message);
      }
    }
    if (terminal && transitioned) {
      // Terminal FAILED: exhausted the retry ladder. Surface it loudly and emit the metric so a
      // broker outage that outlasts backoff is not silent (recovery is via OutboxFailedReplayer).
      // The line names the consequence the channel's mode implies: on a strict channel the
      // stream is BLOCKED until this row is replayed or skipped; on an availability-first
      // channel its later entries continue and the stream carries a gap until replay.
      String stream =
          entry.streamId() == null
              ? "<none>"
              : LogSanitizer.sanitizeForLog(entry.streamId().value());
      if (orderingMode == OutboxOrderingMode.STRICT_PER_AGGREGATE && entry.streamId() != null) {
        LOG.error(
            "Outbox entry {} of stream {} FAILED after {} attempts; stream BLOCKED — its later"
                + " entries will not be delivered until this entry is replayed or skipped"
                + " (OutboxFailedReplayer): {}",
            LogSanitizer.sanitizeForLog(entry.id().value()),
            stream,
            attempts,
            message);
      } else {
        LOG.error(
            "Outbox entry {} of stream {} FAILED after {} attempts; later entries of stream {}"
                + " continue — this stream now has a gap until replay: {}",
            LogSanitizer.sanitizeForLog(entry.id().value()),
            stream,
            attempts,
            stream,
            message);
      }
      // The metrics are guarded: a throw here would leave recordFailure() (past the
      // already-committed store.markFailed) and recordOutcome()'s per-entry loop, skipping every
      // remaining entry in the batch.
      metrics.recordOutboxDeliveryFailed();
      // Map hygiene: the entry left circulation — drop its per-entry transport rung. Only
      // a mixed transport-then-ENTRY history can reach here with a rung (pure TRANSPORT never
      // terminals), and the LRU eviction would reclaim it eventually anyway.
      entryTransportStreaks.remove(entry.id());
    }
    if (!transitioned) {
      // Lost lease: the entry is not IN_PROGRESS under this relay's claimedBy — another relay
      // already recorded its outcome (expected under failover). Benign no-op, never an error.
      LOG.warn(
          "Outbox entry {} failure not recorded: lease lost (claimed by another relay)",
          LogSanitizer.sanitizeForLog(entry.id().value()));
    }
    return transportBackoff == null ? FailureOutcome.OTHER : new FailureOutcome(transportBackoff);
  }

  /**
   * Reports one zero-horizon contract violation (see {@link #recordFailure}): the metric fires per
   * held entry so a persistent violation stays visible as a rate, while the ERROR — naming the
   * publisher class, the fail-safe behavior, and the fix — is logged once per relay (see {@link
   * #zeroHorizonViolationLogged}).
   */
  private void reportZeroHorizonInFlight(OutboxEntry entry, Exception error) {
    // The metrics are guarded: a throw here would leave recordFailure() and recordOutcome()'s
    // per-entry loop, aborting this entry's failure recording and every remaining entry in the
    // batch.
    metrics.recordOutboxInFlightHorizonViolation();
    if (!zeroHorizonViolationLogged) {
      zeroHorizonViolationLogged = true;
      LOG.error(
          "OutboxPublisher contract violation (zero in-flight horizon): {} classified a"
              + " failure IN_FLIGHT (the hand-off may still resolve at the transport) for entry {},"
              + " but its inFlightHorizon() reports Duration.ZERO ('nothing is ever left in"
              + " flight'), so OutboxPoller.build() never validated the claim lease against the"
              + " transport's real in-flight window — the lease may be too short to stop a second"
              + " relay from re-publishing a still-in-flight entry (a duplicate + a same-aggregate"
              + " reorder). Failing SAFE: the claim is held for the full lease, exactly as for a"
              + " declared horizon. FIX: override inFlightHorizon() with an honest upper bound on"
              + " how long a publish can keep resolving after publish() returns/throws (see the"
              + " OutboxPublisher javadoc); the build() guard will then size-check the lease."
              + " Further occurrences are counted on streamrune.outbox.in_flight_horizon_violation"
              + " without repeating this log. Failure was: {}",
          publisher.getClass().getName(),
          LogSanitizer.sanitizeForLog(entry.id().value()),
          messageOf(error));
    }
  }

  /**
   * What {@link #recordFailure} did with one entry, for {@link #recordOutcome}'s per-batch
   * aggregation. At most one of the three shapes carries information: a non-null {@code
   * transportBackoff} (the deferral stamped for a broker-wide TRANSPORT retry), {@code inFlight}
   * (the hand-off whose outcome is unknown and whose claim is deliberately held) or {@code
   * interrupted} (a publish cut short by an interrupt, held the same way). Everything else — an
   * ENTRY rejection, a terminal FAILED, a lost lease — is {@link #OTHER} and is reported per-entry
   * at the point it happens.
   */
  private record FailureOutcome(Duration transportBackoff, boolean inFlight, boolean interrupted) {

    private static final FailureOutcome OTHER = new FailureOutcome(null, false, false);
    private static final FailureOutcome IN_FLIGHT = new FailureOutcome(null, true, false);
    private static final FailureOutcome STOP_INTERRUPTED = new FailureOutcome(null, false, true);

    private FailureOutcome(Duration transportBackoff) {
      this(transportBackoff, false, false);
    }
  }

  /**
   * Whether {@code failure} is, or was caused by, an {@link InterruptedException}. The cause walk
   * is bounded (depth 50) and stops at a self-referencing cause, so a cyclic chain terminates.
   */
  private static boolean isInterruption(Throwable failure) {
    Throwable t = failure;
    for (int depth = 0; t != null && depth < 50; depth++) {
      if (t instanceof InterruptedException) {
        return true;
      }
      Throwable cause = t.getCause();
      if (cause == t) {
        return false;
      }
      t = cause;
    }
    return false;
  }

  /** The message of {@code failure} for a log line; a transport writes what it likes into it. */
  private static String messageOf(Throwable failure) {
    return LogSanitizer.sanitizeFreeText(failure.getMessage());
  }

  /** Clamps a retry backoff to {@link #MAX_RETRY_BACKOFF}. */
  private static Duration cappedBackoff(Duration backoff) {
    return backoff.compareTo(MAX_RETRY_BACKOFF) > 0 ? MAX_RETRY_BACKOFF : backoff;
  }

  /**
   * Stops the background thread and resets the started guard so start() may be called again.
   *
   * <p>The poll thread is interrupted, which cuts an idle sleep or a publish waiting on the
   * transport short. While the thread is claiming a batch or storing a batch's outcome the
   * interrupt is held back until that store call returns (so this call waits for the claim
   * statement or the store writes): a batch claimed meanwhile is released before anything is handed
   * off, and the thread stops right after. Waits up to 30s for the thread to end; a thread still
   * running after that stays the relay's poll thread, the relay stays started and not restartable
   * (logged), and a later close() interrupts and joins it again, resetting the guard once it has
   * stopped.
   */
  @Override
  public void close() {
    closeLock.lock();
    try {
      closeSerially();
    } finally {
      closeLock.unlock();
    }
  }

  /**
   * The body of {@link #close()}, run by one caller at a time: a close() that starts while another
   * waits on a stuck poll thread waits for that verdict, so it cannot find no thread and reset the
   * started guard underneath it.
   */
  private void closeSerially() {
    PollThread running = pollThread;
    boolean stuck = false;
    if (running != null) {
      Thread t = running.thread();
      running.interrupts().interrupt(t);
      // Join the poll thread before resetting `started`, so a stale poll thread cannot
      // still be running when a subsequent start() spawns a new one (a leaked duplicate relay).
      // Self-join guard: a thread cannot join itself (close() invoked from within the poll thread).
      if (t != Thread.currentThread()) {
        try {
          t.join(closeJoinTimeoutMs);
        } catch (InterruptedException _) {
          Thread.currentThread().interrupt();
        }
        // The join timed out and the poll thread is still alive (a black-holed poll
        // body). Do NOT reset `started` — refuse to become restartable, because a restart would run
        // a SECOND poll thread alongside the stuck one (silent duplicate relay). Leave it started
        // so start() throws until the stuck thread is dealt with, and log loudly so it is
        // observable.
        stuck = t.isAlive();
      }
    }
    if (stuck) {
      // The stuck thread stays the poll thread: isAlive() keeps reporting it, and a later close()
      // interrupts and joins it again instead of finding no thread and resetting the guard while
      // it still runs.
      LOG.warn(
          "OutboxPoller poll thread did not stop within {}ms; leaving the runner not-restartable so"
              + " a restart cannot spawn a duplicate relay. Investigate the stuck poll.",
          closeJoinTimeoutMs);
    } else {
      pollThread = null;
      started.set(false);
    }
  }

  public static Builder builder() {
    return new Builder();
  }

  /** Builder for {@link OutboxPoller}. */
  public static final class Builder {
    private OutboxStore store;
    private OutboxPublisher publisher;
    private RetryPolicy retryPolicy = DEFAULT_RETRY_POLICY;
    private int batchSize = 100;
    private Duration pollInterval = DEFAULT_POLL_INTERVAL;
    private StreamRuneMetrics metrics = StreamRuneMetrics.NOOP;
    private long closeJoinTimeoutMs = CLOSE_JOIN_TIMEOUT_MS;
    private Clock clock;
    private LongSupplier drainTicker = System::nanoTime;
    // Read from the store in build(): the poller logs and reasons about the mode, so a store that
    // does not state one (the throwing default, or null) fails at wiring, like claimLease.
    private OutboxOrderingMode orderingMode;
    // Read once from the store in build(), alongside the mode: the lease the guard validates is the
    // lease the poller bounds every publish deadline by.
    private Duration claimLease;
    private StreamRuneTracing tracing = StreamRuneTracing.NOOP;
    private AppendSignal appendSignal = AppendSignal.NOOP;

    public Builder outboxStore(OutboxStore store) {
      this.store = store;
      return this;
    }

    /**
     * Sets the metrics collector. Optional; defaults to {@link StreamRuneMetrics#NOOP}. It emits
     * {@link StreamRuneMetrics#recordOutboxDeliveryFailed()} when an entry reaches terminal {@code
     * FAILED}.
     */
    public Builder metrics(StreamRuneMetrics metrics) {
      this.metrics = Objects.requireNonNull(metrics, "metrics is required");
      return this;
    }

    public Builder publisher(OutboxPublisher publisher) {
      this.publisher = publisher;
      return this;
    }

    /**
     * The tracing the relay starts its spans through when its {@link TracingArea#OUTBOX} area is
     * on: {@value TraceAttributes#OUTBOX_RELAY} for each batch that claimed at least one entry (an
     * empty poll starts none), and under it {@value TraceAttributes#OUTBOX_PUBLISH}, of kind {@code
     * PRODUCER}, for each entry's hand-off, which the publisher starts through the {@link
     * OutboxEntrySpans} the poller passes to {@link OutboxPublisher#publishBatch}. An entry's span
     * links to the trace of the command that wrote it ({@link OutboxEntry#traceLink()}). Tracing
     * never changes how the publisher delivers. Optional; defaults to {@link
     * StreamRuneTracing#NOOP}, which traces nothing.
     *
     * @param tracing the tracing; not {@code null}
     * @return this builder
     */
    public Builder tracing(StreamRuneTracing tracing) {
      this.tracing = Objects.requireNonNull(tracing, "tracing is required");
      return this;
    }

    /**
     * The signal of the appends of the event store that writes this outbox: an idle relay then
     * starts its next cycle when an append is signalled (see the class javadoc). Pass {@code
     * BackendStores.appendSignal()} of the backend that built the outbox store. Optional; without
     * one, or with {@link AppendSignal#NOOP}, the relay waits {@link #pollInterval} after every
     * cycle. An entry written without an append ({@link OutboxStore#save}) or returned to {@code
     * PENDING} by a replay is not signalled and waits for the interval.
     *
     * @param appendSignal the signal; not {@code null}
     * @return this builder
     */
    public Builder appendSignal(AppendSignal appendSignal) {
      this.appendSignal = Objects.requireNonNull(appendSignal, "appendSignal is required");
      return this;
    }

    public Builder retryPolicy(RetryPolicy retryPolicy) {
      this.retryPolicy = retryPolicy;
      return this;
    }

    public Builder batchSize(int batchSize) {
      this.batchSize = batchSize;
      return this;
    }

    public Builder pollInterval(Duration pollInterval) {
      this.pollInterval = pollInterval;
      return this;
    }

    /**
     * The clock the poller reads "now" from for the age of the oldest {@code FAILED} entry ({@code
     * streamrune.outbox.blockage_age_seconds}), which it compares with the instant the store
     * stamped on that entry. Optional; without one the poller reads {@link Clock#systemUTC()}. A
     * test passes the {@code MutableClock} of its {@code InMemoryOutboxStore}. The publish deadline
     * the poller hands its publisher stays wall-clock time: the publishers compare it with {@link
     * Instant#now()}.
     *
     * @param clock the clock; not {@code null}
     * @return this builder
     */
    public Builder clock(Clock clock) {
      this.clock = Objects.requireNonNull(clock, "clock is required");
      return this;
    }

    /**
     * Overrides the monotonic time the drain budget is measured on. Package-private test seam:
     * production uses {@link System#nanoTime()}.
     */
    Builder drainTicker(LongSupplier drainTicker) {
      this.drainTicker = drainTicker;
      return this;
    }

    /**
     * Overrides the {@link #close()} join timeout. Package-private test seam: production uses the
     * 30s default; the stuck-poll test shrinks it so the join provably times out without a 30s
     * wait.
     */
    Builder closeJoinTimeoutMs(long closeJoinTimeoutMs) {
      this.closeJoinTimeoutMs = closeJoinTimeoutMs;
      return this;
    }

    public OutboxPoller build() {
      if (store == null) {
        throw new IllegalStateException("outboxStore is required");
      }
      if (publisher == null) {
        throw new IllegalStateException("publisher is required");
      }
      if (retryPolicy == null) {
        throw new IllegalStateException("retryPolicy is required");
      }
      if (batchSize < 1) {
        throw new IllegalStateException("batchSize must be >= 1");
      }
      if (pollInterval == null || pollInterval.isNegative() || pollInterval.isZero()) {
        throw new IllegalStateException(
            "pollInterval must be non-null and positive (Duration.ZERO causes a tight spin loop)");
      }
      orderingMode = store.orderingMode();
      if (orderingMode == null) {
        // Every mode-dependent branch tests for STRICT_PER_AGGREGATE, so a null mode would run the
        // relay availability-first without anyone having chosen it (an un-stubbed mock returns
        // exactly this). Refuse it at wiring, like a store that does not state a mode at all.
        throw new IllegalStateException(
            "OutboxStore "
                + store.getClass().getName()
                + " returned null from orderingMode(); it must return the OutboxOrderingMode it"
                + " enforces in loadPending and save (STRICT_PER_AGGREGATE or AVAILABILITY_FIRST).");
      }
      claimLease = store.claimLease();
      if (claimLease == null) {
        // A null lease would read as the opt-out below (no wiring guard, no publish deadline)
        // without anyone having chosen it. The deliberate opt-out is a non-positive Duration, so
        // refuse null at wiring, like a store that does not state a lease at all.
        throw new IllegalStateException(
            "OutboxStore "
                + store.getClass().getName()
                + " returned null from claimLease(); it must return the reclaim window after which a"
                + " claimed entry returns to PENDING, or a non-positive Duration to opt out of"
                + " deadline-bounding explicitly.");
      }
      validateLeaseExceedsInFlightHorizon();
      return new OutboxPoller(this);
    }

    /**
     * Refuse to build when the store's claim lease does not exceed the publisher's {@link
     * OutboxPublisher#inFlightHorizon() in-flight horizon} by at least {@link #MIN_PUBLISH_BUDGET}.
     *
     * <p>The claim lease is the point at which another relay may reclaim a still-{@code
     * IN_PROGRESS} entry (see {@link OutboxStore#claimLease()}) and re-publish it. The in-flight
     * horizon is the longest a single {@link OutboxPublisher#publish} attempt can still be
     * resolving at the transport, measured from the moment the attempt STARTS — e.g. Kafka's {@code
     * send()} first blocks up to {@code max.block.ms} on metadata/accumulator space and only then
     * enqueues the record, which stays buffered and retried internally until {@code
     * delivery.timeout.ms}, even after {@code send().get(sendTimeout)} throws a {@link
     * OutboxPublisher.FailureKind#IN_FLIGHT} {@code TimeoutException} — so its horizon is the SUM
     * of the two (180s at Kafka's defaults). If the lease did not exceed the horizon, a reclaim
     * could fire while that original publish is still being delivered, producing a duplicate AND a
     * same-aggregate reorder — the one thing the ordering contract forbids. Fail loudly at wiring
     * rather than run the unsafe combination ("Zero Magic, Full Control"), matching the framework's
     * other refuse-to- boot config validators.
     *
     * <p>A lease above the horizon by less than {@link #MIN_PUBLISH_BUDGET} duplicates nothing and
     * delivers nothing either: the publish deadline is over before the first publish starts.
     *
     * <p>A store that returns a non-positive lease has opted out of deadline-bounding (see {@link
     * OutboxStore#claimLease()}) — it has no reclaim window to protect — so it is skipped, as is a
     * publisher whose horizon is {@link Duration#ZERO} (nothing left in flight).
     */
    private void validateLeaseExceedsInFlightHorizon() {
      Duration lease = claimLease;
      if (lease.isZero() || lease.isNegative()) {
        return; // store opted out of deadline-bounding: no reclaim window to protect.
      }
      Duration horizon = publisher.inFlightHorizon();
      if (horizon == null || horizon.isZero() || horizon.isNegative()) {
        // Publisher declares that nothing is left in flight once publish() returns. This guard
        // must take the declaration at face value (an IN_FLIGHT classification is behavioral and
        // unobservable at build time), so a publisher that LIES here — classifying failures
        // IN_FLIGHT while keeping the ZERO horizon default — is caught at delivery time instead:
        // recordFailure reports the contract violation loudly and fail-safes the claim for the
        // full lease.
        return;
      }
      if (lease.minus(horizon).compareTo(MIN_PUBLISH_BUDGET) < 0) {
        Duration recommended = horizon.plus(CLAIM_LEASE_INFLIGHT_MARGIN);
        throw new IllegalStateException(
            "Outbox claim lease ("
                + lease.toMillis()
                + "ms) does not exceed by at least "
                + MIN_PUBLISH_BUDGET.toMillis()
                + "ms the in-flight horizon ("
                + horizon.toMillis()
                + "ms) of publisher "
                + publisher.getClass().getName()
                + ". A lease at or below the horizon lets a second relay reclaim and"
                + " re-publish an entry whose delivery is still in flight, causing a duplicate and a"
                + " same-aggregate reorder; a lease barely above it leaves no time to publish a batch."
                + " Configure the outbox claim lease to at least "
                + recommended.toMillis()
                + "ms (in-flight horizon + "
                + CLAIM_LEASE_INFLIGHT_MARGIN.toMillis()
                + "ms margin), or lower the publisher's transport timeouts so the horizon itself"
                + " shrinks below the lease (Kafka's horizon is max.block.ms + delivery.timeout.ms,"
                + " and an unset delivery.timeout.ms is at least linger.ms + request.timeout.ms;"
                + " max.block.ms is usually the cheapest lever; RabbitMQ's is"
                + " publishBlockBudget + confirmTimeout, HTTP's is 12s and fixed).");
      }
    }
  }
}
