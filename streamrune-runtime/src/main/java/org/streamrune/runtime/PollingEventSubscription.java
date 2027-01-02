package org.streamrune.runtime;

import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.EventStore;
import org.streamrune.core.Internal;
import org.streamrune.core.StreamRuneMetrics;
import org.streamrune.core.projection.OffsetStore;
import org.streamrune.core.subscription.AppendSignal;
import org.streamrune.core.subscription.EventListener;
import org.streamrune.core.subscription.LeaseRole;
import org.streamrune.core.subscription.StartPosition;
import org.streamrune.core.subscription.SubscriptionConfig;
import org.streamrune.core.subscription.SubscriptionLeadership;
import org.streamrune.core.subscription.SubscriptionLifecycle;
import org.streamrune.core.subscription.SubscriptionLifecycleState;
import org.streamrune.core.tracing.StreamRuneTracing;
import org.streamrune.core.tracing.TracingArea;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.ProjectionName;
import org.streamrune.core.types.SubscriptionName;

/**
 * Subscription that polls the global event stream on a virtual thread. Supports configurable
 * interval with jitter to avoid thundering herd. This is the reliable baseline — works without
 * LISTEN/NOTIFY and serves as fallback.
 *
 * <p><b>Woken by an append.</b> Built with an {@link Builder#appendSignal}, the subscription polls
 * when the event store signals a committed append instead of at the end of its interval, on its own
 * polling thread: the appending thread only wakes it. The interval stays as the safety net. A
 * signal ends nothing but the idle wait: it does not shorten the backoff after a failed poll, and a
 * subscription that is paused, closed or standing by for its lease is not woken. Two polls are at
 * least the signal's {@link AppendSignal#minWakeInterval()} apart however many appends are
 * signalled: 10 ms unless it names another, as PostgreSQL's {@code PostgresAppendSignal} does, so a
 * steady stream of appends is read, and its checkpoint saved, in batches. {@code
 * HybridEventSubscription} hands its LISTEN/NOTIFY notifications to the polling subscription inside
 * it the same way, as a signal whose minimum is zero (the notifications pace themselves); a
 * notification never delivers a failed page again before its backoff is over.
 *
 * <p><b>A read that fails.</b> A read of the event stream that fails is retried by the poll loop
 * with capped exponential backoff, like a page whose listener throws, and the subscription stays
 * {@code RUNNING}: a transient store failure passes, and an event this replica cannot read (a type
 * its registry does not register, a payload its class cannot bind) is read once a deployment makes
 * it readable. The page fails as a whole, so the events before that event in its page wait with it.
 * {@link #consecutiveReadFailures()} counts the reads that failed in a row, and the health entry of
 * a subscription built with {@link Builder#healthContributor} counts them as errors and reads
 * {@code DEGRADED} until a read succeeds ({@link ReadFailureAware}). The first failed read at a
 * checkpoint is logged at {@code WARN} with that checkpoint; every failed poll is logged at {@code
 * ERROR} by the poll loop. Only a {@link Builder#readPoisonBound} above {@code 0} stops the
 * subscription on such a read.
 *
 * <p><b>Where it starts.</b> A subscription without a checkpoint begins at the first event of the
 * store, or at its head with {@link Builder#startAt}. The first poll records that start in the
 * {@link OffsetStore} before anything is read.
 *
 * <p>Implements {@link SubscriptionLifecycle}: supports {@link #pause()} and {@link #resume()}.
 * Position is stored via {@link OffsetStore} on every batch, so resume continues from the last
 * committed offset automatically.
 *
 * <p><b>A leased subscription.</b> Built with {@link Builder#lease}, {@link Builder#leadership} or
 * {@link Builder#sagaRunner}, the subscription delivers only while this process holds its {@link
 * SubscriptionLease}: {@link #start()} opens the lease's anchor, every drain asks for the lease
 * before it reads the checkpoint (one acquisition attempt per polling interval at most, however
 * many wake-ups arrive), and a drain whose lease left during a page stops after that page. A
 * standby reads neither the checkpoint nor the stream and saves nothing; its poll loop sees an
 * ordinary empty cycle. The one exception is a start stated with {@link Builder#startAt}, which the
 * first instance that comes up records, leading or not. The gate sits here, in front of the shared
 * checkpoint, never in the listener: a listener that skipped events on a standby would let the
 * subscription save the checkpoint past events no replica processed. The anchor is closed — the
 * lease resigned — only after the poll thread has left the page in flight and after a wake-up drain
 * on another thread has saved its page: on {@link #pause()}, on {@link #close()} and on a terminal
 * exit of the poll thread. {@link #resume()} waits for the paused thread's page before it opens a
 * new anchor — except when it is called from inside the listener, which closes the paused anchor
 * before that page's checkpoint is saved. A subscription without a lease takes none of these steps.
 */
public final class PollingEventSubscription
    implements SubscriptionLifecycle, ReadPoisonAware, LeaseRoleAware, ReadFailureAware {

  private static final Logger logger = LoggerFactory.getLogger(PollingEventSubscription.class);
  private static final Duration MAX_FAILURE_BACKOFF = Duration.ofSeconds(60);
  private static final long CLOSE_JOIN_TIMEOUT_MS = 30_000;

  private final SubscriptionName subscriptionName;
  private final EventStore eventStore;
  private final OffsetStore offsetStore;
  private final EventListener listener;
  private final SubscriptionConfig config;
  private final int fetchSize;
  private final StreamRuneMetrics metrics;
  // The consecutive deterministic read-poison reads at one checkpoint, against the bound of reads
  // tolerated before this subscription stops itself terminally, so the owning projection runner can
  // HALT (health DOWN) instead of the resilient loop retrying an unreadable event forever. A bound
  // of 0 disables it (standalone subscriptions retain their unbounded-retry behavior); the
  // projection runner sets it to its own maxReadPoisonRetries to mirror the catch-up bound. The
  // streak is mutated only under pollLock, so its plain fields suffice.
  private final ReadPoisonStreak readPoisonStreak;
  // The reads of the event stream that failed in a row; written under pollLock, read by health.
  private final AtomicInteger readFailures = new AtomicInteger();
  // The checkpoint of the first read of the current run of failed reads; null when there is none.
  // Written and read under pollLock.
  private GlobalOffset failingReadCheckpoint;
  // The terminal read-poison error that stopped this subscription (null otherwise); read by the
  // owning runner to surface a distinct read-poison ERROR. Only the poll thread writes it.
  private final AtomicReference<ProjectionReadPoisonException> readPoison = new AtomicReference<>();
  private final AtomicReference<SubscriptionLifecycleState> lifecycleState =
      new AtomicReference<>(SubscriptionLifecycleState.CREATED);
  private final ResilientPollLoop pollLoop;
  // Serializes pollOnce() between the background poll loop and a caller of triggerImmediatePoll()
  // on another thread. Without it, two concurrent polls read the same
  // offset, deliver the same batch twice, and can save offsets backwards.
  private final ReentrantLock pollLock = new ReentrantLock();
  // A wake-up (triggerImmediatePoll) that may not have been served yet. Set before the wake-up
  // tries the lock, cleared when a drain starts; checked by every cycle after it releases the lock,
  // so a wake-up turned away by a cycle that was ending still gets a poll.
  private final AtomicBoolean pollRequested = new AtomicBoolean();
  private volatile PollThread pollThread;
  // The deferral of the calling polling thread. pollThread has the one of the latest thread, and a
  // thread that was paused may still be at work after a resume().
  private final ThreadLocal<InterruptDeferral> ownInterrupts = new ThreadLocal<>();

  /**
   * The lease this subscription delivers under; {@link SubscriptionLease#ungated()} for a
   * subscription that takes none.
   */
  private final SubscriptionLease lease;

  // The contributor this subscription registers with on start() and leaves on close(); null
  // registers nothing.
  private final SubscriptionHealthContributor healthContributor;

  /** The runner of {@link Builder#sagaRunner}, until close() releases its bind; else null. */
  private final AtomicReference<SagaRunner<?>> boundSagaRunner = new AtomicReference<>();

  // The signal the idle wait ends on: the builder's, else the one of its saga runner (read on
  // every use: an integration supplies it to the runner after this subscription may have started).
  private final Supplier<AppendSignal> appendSignal;

  // Where this subscription starts, decided at the top of the first polls.
  private final SubscriptionStart start;

  // The refusal that ended this subscription before its first event; null otherwise.
  private final AtomicReference<SubscriptionStartRefusedException> startRefusal =
      new AtomicReference<>();

  // The signal's value before the last read that found the stream's end; written under pollLock,
  // read by the poll thread when it goes idle. An append committed after that read was taken
  // changes the signal's value later than this, so the idle wait returns at once.
  private volatile long servedSignal;

  // Times each delivery for the latency metric: the builder's clock, or System.nanoTime().
  private final TimeSource time;

  /**
   * A started polling thread, the interrupt deferral pause() and close() stop it through, and the
   * anchor of the lease it delivers under ({@code null} when the subscription takes no lease). The
   * thread closes its anchor when it exits.
   */
  private record PollThread(
      Thread thread, InterruptDeferral interrupts, SubscriptionLease.Anchor anchor) {}

  /**
   * The one constructor, from {@link Builder#build()}: resolves the listener and the lease the
   * builder names, then checks every setting.
   */
  private PollingEventSubscription(Builder builder) {
    EventListener source =
        builder.sagaRunner != null ? builder.sagaRunner.asEventListener() : builder.listener;
    SubscriptionLease resolvedLease = builder.resolvedLease();
    StreamRuneTracing tracing = GuardedTracing.of(builder.tracing, builder.metrics);
    if (builder.subscriptionName == null) {
      throw new IllegalArgumentException("subscriptionName is required");
    }
    if (builder.eventStore == null) {
      throw new IllegalArgumentException("eventStore is required");
    }
    if (builder.offsetStore == null) {
      throw new IllegalArgumentException("offsetStore is required");
    }
    if (source == null) {
      throw new IllegalArgumentException("listener is required");
    }
    if (builder.config == null) {
      throw new IllegalArgumentException("config is required");
    }
    if (builder.fetchSize <= 0) {
      throw new IllegalArgumentException("fetchSize must be positive");
    }
    if (resolvedLease == null) {
      throw new IllegalArgumentException("lease is required");
    }
    this.lease = resolvedLease;
    this.healthContributor =
        Objects.requireNonNull(builder.healthContributor, "healthContributor is required");
    AppendSignal named = builder.appendSignal;
    SagaRunner<?> signalled = builder.sagaRunner;
    this.appendSignal =
        named == null && signalled != null
            ? signalled::appendSignal
            : () -> named == null ? AppendSignal.NOOP : named;
    this.time = TimeSource.of(builder.clock);
    this.subscriptionName = builder.subscriptionName;
    this.eventStore = builder.eventStore;
    this.offsetStore = builder.offsetStore;
    this.start =
        new SubscriptionStart(
            subscriptionName,
            builder.startAt,
            builder.startMustBeStated
                || builder.sagaRunner != null
                || SubscriptionStart.isSagaListener(builder.listener),
            eventStore,
            offsetStore,
            time.instant());
    // The span covers the health tracking, so a listener that already tracks health for this
    // contributor and name is still recognized by tracking() and counted once.
    this.listener =
        TracingEventListener.traced(
            HealthTrackingEventListener.tracking(
                source, this.healthContributor, this.subscriptionName),
            tracing,
            this.subscriptionName);
    this.config = builder.config;
    this.fetchSize = builder.fetchSize;
    this.metrics =
        GuardedMetrics.of(
            Objects.requireNonNull(builder.metrics, "metrics is required"),
            "PollingEventSubscription[" + subscriptionName.value() + "]");
    this.readPoisonStreak = new ReadPoisonStreak(builder.readPoisonBound);
    // Backoff starts at the polling interval and is capped at MAX_FAILURE_BACKOFF (or the
    // polling interval itself when that is already larger).
    Duration maxBackoff =
        this.config.pollingInterval().compareTo(MAX_FAILURE_BACKOFF) > 0
            ? this.config.pollingInterval()
            : MAX_FAILURE_BACKOFF;
    this.pollLoop =
        new ResilientPollLoop(
            "subscription '" + this.subscriptionName.value() + "'",
            // The thread's own stop too: a resume() may have set RUNNING again, for another thread.
            () -> lifecycleState.get() == SubscriptionLifecycleState.RUNNING && !toldToStop(),
            this::intervalWithJitter,
            this::awaitNextPoll,
            this.config.pollingInterval(),
            maxBackoff,
            failures -> {});
  }

  @Override
  public void start() {
    if (!lifecycleState.compareAndSet(
        SubscriptionLifecycleState.CREATED, SubscriptionLifecycleState.RUNNING)) {
      throw new IllegalStateException(
          "Cannot start subscription in state: " + lifecycleState.get());
    }
    SubscriptionLease.Anchor anchor;
    try {
      anchor = lease.isGated() ? lease.anchor() : null;
    } catch (IllegalStateException anotherAnchor) {
      lifecycleState.set(SubscriptionLifecycleState.CREATED); // never ran
      throw anotherAnchor;
    }
    // Registered before the poll thread starts: its first page may fail at once, and a failure
    // recorded for a name that is not registered yet is dropped.
    healthContributor.register(subscriptionName, this);
    startPollThread(anchor);
  }

  /** Publishes the new polling thread with its deferral and its anchor before starting it. */
  private void startPollThread(SubscriptionLease.Anchor anchor) {
    var interrupts = new InterruptDeferral();
    Thread t =
        Thread.ofVirtual()
            .name("streamrune-poll-" + subscriptionName.value())
            .unstarted(() -> runPollLoop(anchor, interrupts));
    pollThread = new PollThread(t, interrupts, anchor);
    t.start();
  }

  @Override
  public void pause() {
    if (!lifecycleState.compareAndSet(
        SubscriptionLifecycleState.RUNNING, SubscriptionLifecycleState.PAUSED)) {
      throw new IllegalStateException(
          "Cannot pause subscription in state: " + lifecycleState.get());
    }
    PollThread current = pollThread;
    if (current != null) {
      current.interrupts().interrupt(current.thread());
    }
    // Note: pause() returns as soon as the state CAS and interrupt are sent, but the polling
    // thread may still be inside pollOnce() (which has no interruptible blocking points). One
    // extra batch may be delivered after pause() returns. This is at-least-once semantics —
    // callers must tolerate duplicates. The thread will exit on the next Thread.sleep() call.
  }

  @Override
  public void resume() {
    if (!lifecycleState.compareAndSet(
        SubscriptionLifecycleState.PAUSED, SubscriptionLifecycleState.RUNNING)) {
      throw new IllegalStateException(
          "Cannot resume subscription in state: " + lifecycleState.get());
    }
    // The previous virtual thread may still be finishing its last pollOnce() call (Thread.sleep
    // is the only interruptible point — pollOnce itself is not). A brief overlap where two
    // threads read the same offset and deliver the same batch is possible. This is intentional:
    // PollingEventSubscription provides at-least-once delivery, and the second delivery will
    // be a duplicate the listener must tolerate or deduplicate.
    SubscriptionLease.Anchor anchor = null;
    if (lease.isGated()) {
      PollThread previous = pollThread;
      if (previous != null) {
        // The paused thread closes its anchor when it leaves its page; one anchor per lease, so
        // wait for that (bounded) and close it here too when the wait ends first: the new thread
        // starts after the old one. Called from the listener — on the paused thread itself, or
        // on a wake-up drain's thread, which holds pollLock the paused thread needs to close its
        // anchor — no wait is possible: the old anchor is closed here, before the checkpoint of
        // the page in flight is saved, and the lease is taken again at once. The drain in flight
        // (the paused poll thread's own, or the wake-up thread's) began under the old anchor and
        // ends after that page, since the anchor it checks is closed; a wake-up recorded during
        // the page lets that same thread drain once more under the new anchor before it releases
        // pollLock. The paused poll thread itself exits once its cycle ends: its stop request
        // from pause() is still pending.
        if (previous.thread() != Thread.currentThread() && !pollLock.isHeldByCurrentThread()) {
          try {
            previous.thread().join(CLOSE_JOIN_TIMEOUT_MS);
          } catch (InterruptedException _) {
            Thread.currentThread().interrupt();
          }
        }
        if (previous.anchor() != null) {
          previous.anchor().close();
        }
      }
      try {
        anchor = lease.anchor();
      } catch (IllegalStateException anotherAnchor) {
        lifecycleState.set(SubscriptionLifecycleState.PAUSED);
        throw anotherAnchor;
      }
    }
    startPollThread(anchor);
  }

  @Override
  public SubscriptionLifecycleState state() {
    return lifecycleState.get();
  }

  @Override
  public boolean isRunning() {
    return lifecycleState.get() == SubscriptionLifecycleState.RUNNING;
  }

  /**
   * Stops the subscription and waits for the polling thread to finish its in-flight poll cycle.
   * {@code pollOnce()} has no interruptible points, so without the join a batch in flight would
   * keep running — and save its offset — after close() returns, racing any resource teardown (e.g.
   * closing a DataSource) the caller does next.
   *
   * <p>Waits up to {@value #CLOSE_JOIN_TIMEOUT_MS} ms; if the thread is still alive after that
   * (e.g. a stuck listener), a warning is logged and close() returns anyway. Calling close() from
   * the listener — on the polling thread, or on the thread of a drain that a test or a hand-driven
   * node runs itself — only signals and returns: joining the thread that is inside the page would
   * deadlock. The page in flight is then saved, and the subscription's lease resigned, after
   * close() returns. If the closing thread is interrupted while waiting, the wait is abandoned and
   * the interrupt flag restored.
   *
   * <p>A saga runner at a parallelism above 1 ({@link SagaRunner.Builder#parallelism}) runs its
   * steps on worker threads of its own, not on the poll thread. A close() called from inside such a
   * step is not recognised as the listener's: it waits for the poll thread, which waits for the
   * page, and so returns after the {@value #CLOSE_JOIN_TIMEOUT_MS} ms bound with the WARN below.
   *
   * <p>A subscription built with {@link Builder#healthContributor} unregisters from it; one built
   * with {@link Builder#sagaRunner} then releases its bind, so the runner counts only open
   * subscriptions ({@link SagaRunner#boundSubscriptionNames()}).
   */
  @Override
  public void close() {
    try {
      closeAndAwaitThread();
    } finally {
      try {
        healthContributor.unregister(subscriptionName);
      } finally {
        releaseSagaRunner();
      }
    }
  }

  /** Releases the bind of a subscription built with {@link Builder#sagaRunner}; once. */
  private void releaseSagaRunner() {
    SagaRunner<?> runner = boundSagaRunner.getAndSet(null);
    if (runner != null) {
      runner.releaseSubscription(subscriptionName);
    }
  }

  private void closeAndAwaitThread() {
    // Using set() not CAS — close() is terminal and must win regardless of current state.
    // If pause() has already done its CAS (RUNNING → PAUSED) but not yet interrupted the thread,
    // close() will set STOPPED and interrupt the thread first. pause() will then also interrupt
    // (a no-op on an already-interrupted/finished thread). Callers may observe STOPPED even if
    // pause() returned without throwing — this is the accepted concurrent-close race per the
    // SubscriptionLifecycle contract.
    lifecycleState.set(SubscriptionLifecycleState.STOPPED);
    PollThread current = pollThread;
    if (current == null) {
      return;
    }
    Thread t = current.thread();
    current.interrupts().interrupt(t);
    if (t == Thread.currentThread()) {
      return;
    }
    if (current.anchor() != null && pollLock.isHeldByCurrentThread()) {
      // Called from the listener of a wake-up drain on this thread: the poll thread closes its
      // anchor only once it holds pollLock, which this thread holds until its page is saved, so a
      // join here would wait for itself. The poll thread resigns when this page is done.
      return;
    }
    try {
      t.join(CLOSE_JOIN_TIMEOUT_MS);
    } catch (InterruptedException _) {
      Thread.currentThread().interrupt();
      return;
    }
    if (t.isAlive()) {
      logger.warn(
          current.anchor() != null
              ? "Subscription '{}' polling thread did not stop within {} ms after close() — the"
                  + " in-flight batch is still processing and may save its offset after this"
                  + " call, or the thread is still resigning the subscription's lease (a"
                  + " leadership database that does not answer)"
              : "Subscription '{}' polling thread did not stop within {} ms after close() — the"
                  + " in-flight batch is still processing and may save its offset after this call",
          subscriptionName.value(),
          CLOSE_JOIN_TIMEOUT_MS);
    }
    // The poll thread closed its anchor when it left; this closes it when the join ended first.
    if (current.anchor() != null) {
      current.anchor().close();
    }
  }

  /**
   * Drains to the head of the stream at once, on the calling thread: for a caller that decides
   * itself when to read, such as a test or a node driven by hand. Not public API: it does not wait
   * for the failure backoff of the polling thread, so a push path must not call it; a push path
   * wakes the polling thread through {@link Builder#appendSignal}, as {@code
   * HybridEventSubscription} does with its notifications, and a failed page then waits for its
   * backoff. A read or a page that fails here is thrown to the caller and counted as by the polling
   * thread ({@link #consecutiveReadFailures()}, the health entry).
   *
   * <p>If a poll cycle is already in progress on another thread, this method returns {@code 0}
   * without polling instead of racing it on the same offset or waiting for it. The wake-up is not
   * lost: the cycle in progress drains once more after it releases the lock, so an event committed
   * after that cycle's last read is still delivered at once, not after the next polling interval.
   *
   * @return number of events processed; {@code 0} if no events were available or a concurrent poll
   *     was already in progress
   * @hidden
   */
  @Internal
  public int triggerImmediatePoll() {
    pollRequested.set(true);
    if (!pollLock.tryLock()) {
      // The thread holding the lock sees the request after it releases the lock and polls again.
      return 0;
    }
    return drainAndRelease();
  }

  /**
   * Runs one poll cycle, DRAINING to the head of the global stream, and returns the total number of
   * events delivered across the cycle. Poll cycles are serialized via {@code pollLock} so that the
   * background loop and immediate polls on another thread never process the same offset range
   * concurrently; the lock is held for the whole drain, so a {@link #triggerImmediatePoll()}
   * arriving mid-drain simply lets the in-flight drain pick its events up.
   *
   * <p><b>Why this drains rather than reading one page.</b> {@link ResilientPollLoop} sleeps the
   * idle delay after EVERY successful poll, including one that returned a completely full page. A
   * one-page-per-cycle reader therefore caps a projection at {@code fetchSize / pollingInterval}
   * events per second — 50 / 5.5 s, about 9 e/s at the auto-configured defaults — forever, with no
   * recovery mode (the owning runner never re-enters catch-up once it is LIVE). A sustained write
   * rate above that falls behind without bound until the lag crosses the health contributor's
   * threshold and the projection is reported DOWN. Draining removes the ceiling entirely:
   * throughput is bounded by the store and the listener, not by the polling interval. This is the
   * same treatment the sibling {@code PostgresNotificationSubscription} already applies, and {@code
   * HybridEventSubscription} inherits it by delegating here.
   *
   * <p><b>The drain ends on an EMPTY read, not on a short page.</b> A page shorter than {@code
   * fetchSize} does not prove the head was reached: {@code PostgresEventStore}'s contiguity guard
   * deliberately splits a page at a PERMANENT hole (an offset no committed event holds — the {@code
   * EventStore} contract does not promise contiguity; a row written by hand above the highest
   * offset, or a row deleted out of band, leaves one) and the next read re-seeds from its own first
   * row and returns the events past it. Stopping at a short page would strand those for a full
   * polling interval — the same defect, relocated. Reading on cannot skip a still-in-flight lower
   * offset, because the store's serialized (gapless) offset assignment guarantees none exists
   * beneath a committed one; and the uncommitted tail append never appears, so the loop always
   * terminates.
   *
   * <p><b>Failure and cancellation.</b> Each page saves its own checkpoint before the next read, so
   * a read or listener failure part-way through a drain keeps every page already delivered (forward
   * progress is never given back) and the resilient loop's backoff-retry resumes from there. The
   * lifecycle is re-checked between pages, so {@code pause()} / {@code close()} bound the cycle at
   * one more page instead of waiting out an unbounded catch-up — the same "one extra batch may be
   * delivered after pause() returns" contract.
   *
   * <p><b>Wake-ups that arrive during a drain.</b> A {@link #triggerImmediatePoll()} that finds the
   * lock held records its request and returns. After every drain the cycle releases the lock and,
   * when a request is recorded, takes the lock again and drains once more (unless paused or
   * stopped). A request recorded after that check finds the lock free and polls by itself, so no
   * wake-up waits for the next polling interval.
   *
   * @return total number of events delivered in this cycle
   */
  int pollOnce() {
    pollLock.lock();
    return drainAndRelease();
  }

  /**
   * Drains with {@code pollLock} held by the caller (exactly once) and releases it; drains again
   * while a wake-up was recorded in the meantime and the lock can be taken without waiting. A
   * failed {@code tryLock} means another thread holds the lock, and that thread checks the request
   * after its own release.
   */
  private int drainAndRelease() {
    int drained = 0;
    while (true) {
      try {
        pollRequested.set(false);
        drained += drainToHead();
      } finally {
        pollLock.unlock();
      }
      if (!pollRequested.get() || !mayContinueDraining() || !pollLock.tryLock()) {
        return drained;
      }
    }
  }

  /**
   * One drain to the head of the global stream; the caller holds {@code pollLock}. A leased
   * subscription asks for its lease first and reads nothing when it does not lead, and stops after
   * a page when the lease left during it.
   */
  private int drainToHead() {
    if (startRefusal.get() != null) {
      return 0; // a wake-up after the refusal: this subscription has ended
    }
    decideStatedStart();
    SubscriptionLease.Anchor anchor = currentAnchor();
    if (lease.isGated() && (anchor == null || !anchor.lead(config.pollingInterval()))) {
      // A standby reads no checkpoint, no event, saves nothing: an ordinary empty cycle. A run of
      // failed reads ends with the lease, as the delivery errors of the health entry do.
      endReadFailures();
      return 0;
    }
    if (countingFailures(start::decideUnderLease) && anchor != null && !anchor.stillLeads()) {
      return 0; // the lease left during the decision: the next leader reads
    }
    ProjectionName name = ProjectionName.of(subscriptionName.value());
    int drained = 0;
    while (true) {
      // Before the read: an append the read does not see changes the signal after this.
      long signalled = appendSignal.get().current();
      GlobalOffset lastOffset = offsetStore.getLastOffset(name);
      List<EventEnvelope> events;
      try {
        events = EventPages.copyForAPollLoop(eventStore.readGlobalStream(lastOffset, fetchSize));
      } catch (RuntimeException readError) {
        // Only the READ is a read-poison candidate — a listener/delivery failure below is a
        // processing failure handled by the caller's error strategy, never bounded here. A poison
        // read may throw itself (stopping the loop); a transient read is rethrown for the
        // resilient loop's unbounded backoff-retry.
        if (!cutShortByTheOwner()) {
          countReadFailure(lastOffset, readError);
          onReadFailure(lastOffset, readError);
        }
        throw readError;
      }
      // A successful read clears any read-poison streak and ends a run of failed reads.
      resetReadPoison();
      endReadFailures();
      if (events.isEmpty()) {
        servedSignal = signalled;
        return drained;
      }
      if (!mayContinueDraining()) {
        return drained; // closed or paused during the read: the page is read again from here
      }

      deliver(name, events);
      drained += events.size();

      if (!mayContinueDraining()) {
        return drained;
      }
      if (anchor != null && !anchor.stillLeads()) {
        return drained; // the lease left during the page: that page is done, no further one
      }
    }
  }

  /** Decides a start the builder states, before the lease is asked for. */
  private void decideStatedStart() {
    if (!start.pendingBeforeLease()) {
      return;
    }
    countingFailures(start::decideBeforeLease);
    endReadFailures();
  }

  /**
   * Runs a decision about the start. Until it is made this subscription delivers nothing, so one
   * that fails counts as a failed read for its health.
   */
  private boolean countingFailures(BooleanSupplier decision) {
    try {
      return orStop(decision);
    } catch (RuntimeException failed) {
      if (!cutShortByTheOwner()) {
        readFailures.incrementAndGet();
      }
      throw failed;
    }
  }

  /**
   * One cycle of the poll loop. A refused start is logged where it is decided and ends the loop.
   */
  private void pollUnlessRefused() {
    try {
      pollOnce();
    } catch (SubscriptionStartRefusedException _) {
      // STOPPED ends the loop
    }
  }

  /** Runs a decision about the start; a refusal ends this subscription for good. */
  private boolean orStop(BooleanSupplier decision) {
    try {
      return decision.getAsBoolean();
    } catch (SubscriptionStartRefusedException refused) {
      // Logged here and not by the poll loop, so the line does not depend on the thread that polls.
      if (startRefusal.compareAndSet(null, refused)) {
        logger.error("{} The subscription has stopped", refused.getMessage(), refused);
      }
      // set(), not a CAS, as for a read poison: this terminal stop must win.
      lifecycleState.set(SubscriptionLifecycleState.STOPPED);
      throw refused;
    }
  }

  /**
   * Waits until the start of this subscription is recorded, by this instance or another one that
   * runs it. {@link #start()} returns before that: an event appended in between may lie at or
   * before the head a subscription built with {@link StartPosition#HEAD} begins at, and is then not
   * delivered. Every event appended after an answer that {@link AwaitedStart#orElseThrow()} passes
   * is delivered.
   *
   * @param timeout how long to wait at most; zero looks once
   * @return {@link AwaitedStart.Status#BEGUN} with the global offset it began after, or why there
   *     is none
   */
  public AwaitedStart awaitBegun(Duration timeout) {
    return start.awaitBegun(
        timeout, () -> lifecycleState.get() == SubscriptionLifecycleState.STOPPED);
  }

  /**
   * Why this subscription ended itself before its first event: it has no start position and needs
   * one, or {@link StartPosition#HEAD} cannot be recorded. Empty when it did not.
   *
   * @return the refusal, or empty when the subscription did not end that way
   */
  public Optional<SubscriptionStartRefusedException> startRefusal() {
    return Optional.ofNullable(startRefusal.get());
  }

  /** Counts a failed read of the event stream, and logs the first of a run with its checkpoint. */
  private void countReadFailure(GlobalOffset checkpoint, RuntimeException readError) {
    readFailures.incrementAndGet();
    if (checkpoint.equals(failingReadCheckpoint)) {
      return;
    }
    failingReadCheckpoint = checkpoint;
    logger.warn(
        "Subscription '{}' cannot read the event stream after offset {} ({}). It retries the read"
            + " with backoff from that checkpoint{}",
        subscriptionName.value(),
        checkpoint.value(),
        readError.toString(),
        ReadPoisonClassifier.isDeterministicReadPoison(readError)
            ? ". The read fails the same way every time: an event this replica cannot read (a type"
                + " its EventTypeRegistry does not register, a payload its class cannot bind, an"
                + " upcaster that throws) is read once a deployment makes it readable"
            : "");
  }

  /**
   * Whether a read failed because a {@link #pause()} or {@link #close()} cut it short. That is no
   * failure of the stream: it is not counted, and says nothing about an event that cannot be read.
   */
  private boolean cutShortByTheOwner() {
    return Thread.currentThread().isInterrupted() || toldToStop() || !mayContinueDraining();
  }

  /** Whether the calling thread is a polling thread that a pause() or close() has told to stop. */
  private boolean toldToStop() {
    InterruptDeferral own = ownInterrupts.get();
    return own != null && own.stopRequested();
  }

  /** Ends a run of failed reads: a read succeeded, or this replica stands by for the lease. */
  private void endReadFailures() {
    readFailures.set(0);
    failingReadCheckpoint = null;
  }

  /**
   * {@inheritDoc}
   *
   * <p>Counted by the polling thread and by a drain a test runs on its own thread; a read that a
   * {@link #pause()} or {@link #close()} cut short is not counted.
   */
  @Override
  public int consecutiveReadFailures() {
    return readFailures.get();
  }

  /** The anchor of the current poll thread; {@code null} before the first start or ungated. */
  private SubscriptionLease.Anchor currentAnchor() {
    PollThread current = pollThread;
    return current == null ? null : current.anchor();
  }

  /** {@link LeaseRole#UNGATED}, or {@link LeaseRole#LEADING} or {@link LeaseRole#STANDBY}. */
  @Override
  public LeaseRole leaseRole() {
    return lease.role();
  }

  /** The polling thread of the latest start or resume; for tests. */
  Thread pollingThread() {
    return pollThread.thread();
  }

  /** The lease this subscription delivers under; for tests. */
  SubscriptionLease lease() {
    return lease;
  }

  /**
   * Delivers one page and saves its checkpoint. On the polling thread this runs with pause()'s and
   * close()'s interrupt held back: on a virtual thread an interrupt fails every blocking socket
   * call made while the flag is set, so the listener's own store writes (a projection runner
   * commits its batch here) and the checkpoint save would fail and the page be delivered again. The
   * interrupt is delivered when the page is done; close() waits for it. Reads stay interruptible.
   */
  private void deliver(ProjectionName name, List<EventEnvelope> events) {
    PollThread current = pollThread;
    InterruptDeferral interrupts =
        current != null && current.thread() == Thread.currentThread() ? current.interrupts() : null;
    if (interrupts != null) {
      interrupts.defer();
    }
    try {
      long start = time.nanoTime();
      listener.onEvents(events);
      // Delivery succeeded: record received count and the latency of delivering this batch.
      // A listener failure above propagates (no metrics, checkpoint not advanced) so only
      // successfully delivered events are counted.
      recordDelivery(events.size(), time.nanoTime() - start);
      offsetStore.saveOffset(name, events.getLast().globalOffset());
    } finally {
      if (interrupts != null) {
        interrupts.resume();
      }
    }
  }

  /**
   * Whether the drain may read another page. Deliberately "not stopped and not paused" rather than
   * "RUNNING": {@code pollOnce()} is also driven directly (by {@link #triggerImmediatePoll()} and
   * by tests) on a subscription that was never {@code start()}ed, and such a caller must still get
   * a full drain. Only an explicit {@code pause()} / {@code close()} cuts the cycle short, matching
   * the poll loop's own {@code keepRunning} condition where it applies.
   */
  private boolean mayContinueDraining() {
    SubscriptionLifecycleState s = lifecycleState.get();
    return s != SubscriptionLifecycleState.STOPPED && s != SubscriptionLifecycleState.PAUSED;
  }

  /**
   * Bounds a deterministic read/deserialization poison on the LIVE read path, mirroring the
   * catch-up bound in {@link ContinuousProjectionRunner}. A poison read (an unregistered event
   * type, or a corrupt/schema-incompatible payload) fails identically forever; without a bound the
   * {@link ResilientPollLoop} would retry it as a "transient" store error indefinitely, wedging the
   * projection with no progress, nothing dead-lettered, and health stuck UP. After {@code
   * readPoisonBound} consecutive deterministic poison reads at the SAME checkpoint this
   * subscription stops itself (STOPPED) and records a terminal {@link
   * ProjectionReadPoisonException} the owning runner surfaces as a terminal ERROR / health-DOWN. A
   * genuine transient infra read error (SQLException-caused), or a changed checkpoint, resets the
   * streak and is left to the resilient loop's unbounded retry. No-op when {@code readPoisonBound
   * == 0} (standalone subscriptions retry every read forever, unchanged).
   */
  private void onReadFailure(GlobalOffset checkpoint, RuntimeException readError) {
    var poison = readPoisonStreak.record(subscriptionName.value(), checkpoint, readError);
    if (poison != null) {
      readPoison.set(poison);
      // Leave RUNNING so the loop exits and the owning runner observes a non-running subscription
      // and HALTs terminally. set() (not CAS) — this terminal stop must win.
      lifecycleState.set(SubscriptionLifecycleState.STOPPED);
      throw poison;
    }
  }

  private void resetReadPoison() {
    readPoisonStreak.reset();
  }

  /**
   * The terminal read-poison error that stopped this subscription, or {@code null} if it is still
   * running or stopped for another reason. The owning projection runner reads this (via {@link
   * ReadPoisonAware}) after observing a non-running subscription to distinguish a bounded
   * read-poison HALT from any other stop.
   */
  @Override
  public ProjectionReadPoisonException readPoisonError() {
    return readPoison.get();
  }

  /**
   * Records {@code count} received events and the batch delivery latency. Metric failures are
   * logged and never disrupt event delivery (delivery has already happened).
   */
  private void recordDelivery(int count, long latencyNanos) {
    for (int i = 0; i < count; i++) {
      metrics.recordSubscriptionEventReceived(subscriptionName);
    }
    metrics.recordSubscriptionDeliveryLatency(subscriptionName, latencyNanos);
  }

  /**
   * Number of consecutive poll-cycle failures; {@code 0} when the last cycle succeeded. A non-zero
   * value means the subscription is degraded — still RUNNING, retrying with backoff.
   *
   * @return the number of poll cycles that failed in a row
   */
  public int consecutiveFailures() {
    return pollLoop.consecutiveFailures();
  }

  private void runPollLoop(SubscriptionLease.Anchor anchor, InterruptDeferral interrupts) {
    // ResilientPollLoop logs failures and retries with capped exponential backoff. The loop only
    // exits when the lifecycle leaves RUNNING (pause/close) or the thread is interrupted — a
    // transient event-store or listener error never silently kills the subscription.
    ownInterrupts.set(interrupts);
    try {
      pollLoop.run(this::pollUnlessRefused);
    } catch (Throwable t) {
      // ResilientPollLoop retries only RuntimeException. An uncaught java.lang.Error
      // (AssertionError, NoClassDefFoundError/LinkageError from a missing optional dependency,
      // StackOverflowError on pathological data) escapes it and would kill this virtual poll
      // thread. Such an Error is NOT a transient hiccup and is NOT retryable — retrying it would
      // spin forever — so the subscription must STOP terminally and report it, rather than leave a
      // dead thread with lifecycleState still RUNNING (isRunning()==true) while the read model
      // silently freezes and /health stays UP. Log it with the subscription name, then flip the
      // lifecycle to STOPPED so the owning ContinuousProjectionRunner's liveness check observes
      // !isRunning() and surfaces a terminal ERROR (health DOWN). We deliberately do NOT rethrow:
      // the stop-and-report is the intended handling, and the log line above already preserves the
      // error for diagnostics.
      //
      // The CAS lives here in the abnormal-exit (Error) path ONLY — NOT in a finally that runs on
      // every exit. A clean pause() exit returns normally (no throwable), and pause→resume can
      // restart a fresh poll thread and CAS the state back to RUNNING before THIS (now-stale)
      // thread finishes unwinding; a finally-CAS would then race and clobber the resumed RUNNING
      // back to STOPPED. Confining the CAS to the catch means a normal (paused/closed/interrupted)
      // exit never touches the lifecycle, and only a genuine Error converts a RUNNING→dead exit
      // into a visible STOPPED. If close() concurrently set STOPPED, the CAS is a no-op.
      logger.error(
          "Subscription '{}' poll thread terminated on an unrecoverable error — stopping it"
              + " terminally so the projection stops reporting live instead of silently freezing",
          subscriptionName.value(),
          t);
      lifecycleState.compareAndSet(
          SubscriptionLifecycleState.RUNNING, SubscriptionLifecycleState.STOPPED);
    } finally {
      if (anchor != null) {
        // After the page in flight, and after a wake-up drain on another thread: both hold
        // pollLock, so the lease is resigned only once no page of this subscription is open. On a
        // virtual thread an interrupt fails the resign's statement, and the one of a stop may come
        // while it runs: the loop ends on the lifecycle state, which pause() and close() set before
        // they interrupt. So it is held back until the resign is done.
        interrupts.defer();
        pollLock.lock();
        try {
          anchor.close();
        } finally {
          pollLock.unlock();
          interrupts.resume();
        }
      }
    }
  }

  /**
   * The idle wait: {@code interval}, or until an append is signalled after the last read that found
   * the stream's end, but at least {@link AppendSignal#minWakeInterval()}. A standby waits the
   * whole interval: its poll reads nothing, so a signal has nothing to bring forward.
   */
  private void awaitNextPoll(Duration interval) throws InterruptedException {
    AppendSignal signal = appendSignal.get();
    boolean wakeable = signal != AppendSignal.NOOP && mayDeliver();
    AppendWait.await(wakeable ? signal : AppendSignal.NOOP, servedSignal, interval);
  }

  /**
   * Whether a poll would read: without a lease always, with one while this process holds it. A
   * local read of the lease, safe off the poll serialisation: the anchor's own checks, which log a
   * change of role, stay with the polls.
   */
  private boolean mayDeliver() {
    return lease.isLeadingHere();
  }

  private Duration intervalWithJitter() {
    return AppendWait.withJitter(config);
  }

  // Builder
  /**
   * Returns a new builder for the subscription.
   *
   * @return a new builder
   */
  public static Builder builder() {
    return new Builder();
  }

  /** Collects the settings of a polling subscription. */
  public static final class Builder {
    private SubscriptionName subscriptionName;
    private EventStore eventStore;
    private OffsetStore offsetStore;
    private EventListener listener;
    private SubscriptionConfig config = SubscriptionConfig.DEFAULT;
    private int fetchSize = 100;
    private StreamRuneMetrics metrics = StreamRuneMetrics.NOOP;
    private int readPoisonBound;
    private SubscriptionLease lease;
    private SubscriptionLeadership leadership = SubscriptionLeadership.NOOP;
    private SagaRunner<?> sagaRunner;
    private SubscriptionHealthContributor healthContributor = SubscriptionHealthContributor.NOOP;
    private Clock clock;
    private AppendSignal appendSignal;
    private StreamRuneTracing tracing = StreamRuneTracing.NOOP;
    private StartPosition startAt;
    private boolean startMustBeStated;

    /** Creates an empty builder. */
    public Builder() {}

    /**
     * Sets the unique subscription name (required).
     *
     * @param name the unique subscription name
     * @return this builder
     */
    public Builder subscriptionName(SubscriptionName name) {
      this.subscriptionName = name;
      return this;
    }

    /**
     * Sets the event store to poll (required).
     *
     * @param store the event store to poll
     * @return this builder
     */
    public Builder eventStore(EventStore store) {
      this.eventStore = store;
      return this;
    }

    /**
     * Sets the offset store for durable position tracking (required). Built by a {@code
     * ContinuousProjectionRunner.SubscriptionFactory}, pass the {@code checkpoints} the factory is
     * handed — the run's checkpoints, which the runner commits every batch through — never an
     * offset store the factory captured.
     *
     * @param store the offset store that holds the checkpoint
     * @return this builder
     */
    public Builder offsetStore(OffsetStore store) {
      this.offsetStore = store;
      return this;
    }

    /**
     * Sets the event listener callback (required).
     *
     * @param listener the listener that receives the events
     * @return this builder
     */
    public Builder listener(EventListener listener) {
      this.listener = listener;
      return this;
    }

    /**
     * Sets the polling configuration (default: {@link SubscriptionConfig#DEFAULT}).
     *
     * @param config the polling configuration
     * @return this builder
     */
    public Builder config(SubscriptionConfig config) {
      this.config = config;
      return this;
    }

    /**
     * Sets the maximum number of events per poll cycle (default: 100).
     *
     * @param size the most events per poll cycle
     * @return this builder
     */
    public Builder fetchSize(int size) {
      this.fetchSize = size;
      return this;
    }

    /**
     * Sets the metrics collector. Optional; the default {@link StreamRuneMetrics#NOOP} records
     * nothing. Records events received and delivery latency per poll cycle, tagged with the
     * subscription name.
     *
     * @param metrics the metrics; not {@code null}
     * @return this builder
     */
    public Builder metrics(StreamRuneMetrics metrics) {
      this.metrics = Objects.requireNonNull(metrics, "metrics is required");
      return this;
    }

    /**
     * Bounds deterministic read/deserialization poison on the live read path: after {@code bound}
     * consecutive poison reads at the same checkpoint the subscription stops terminally ({@code
     * STOPPED}, health {@code DOWN}), and the owning {@link
     * org.streamrune.runtime.ContinuousProjectionRunner} HALTs. Default {@code 0} disables the
     * bound: the subscription retries the read with backoff, reports {@code DEGRADED} with each
     * failed read as an error, and goes on by itself once a deployment makes the event readable.
     * The projection runner threads its {@code maxReadPoisonRetries} here (through the {@code
     * SubscriptionFactory} for a factory-built subscription). Leave it at {@code 0} on a leased
     * subscription, a saga's above all: an event no replica can read stops each replica that takes
     * the lease in turn, the health of every replica then reads {@code DOWN}, and no replica holds
     * the lease, so none claims the saga type's deadlines.
     *
     * @param bound the number of consecutive poison reads that stops the subscription. {@code 0}
     *     disables the bound
     * @return this builder
     */
    public Builder readPoisonBound(int bound) {
      this.readPoisonBound = bound;
      return this;
    }

    /**
     * The lease this subscription delivers under: it delivers only while this process holds it, and
     * anchors it ({@link SubscriptionLease#anchor()}) from {@link #start()} to its close. Optional;
     * without a lease, a leadership or a saga runner the subscription delivers on every replica
     * that runs it. Not together with {@link #leadership} or {@link #sagaRunner}.
     *
     * @param lease the lease to deliver under
     * @return this builder
     */
    public Builder lease(SubscriptionLease lease) {
      this.lease = lease;
      return this;
    }

    /**
     * Delivers under the lease named after this subscription over {@code leadership}: the same as
     * {@code lease(SubscriptionLease.of(leadership, subscriptionName))}. One replica then delivers
     * this subscription's events; the others stand by and take over when it stops or dies. {@link
     * SubscriptionLeadership#NOOP}, the default, delivers everywhere. A leadership other than
     * {@code NOOP} is not taken together with {@link #lease} or {@link #sagaRunner}.
     *
     * @param leadership the leadership; not {@code null}
     * @return this builder
     */
    public Builder leadership(SubscriptionLeadership leadership) {
      this.leadership = Objects.requireNonNull(leadership, "leadership is required");
      return this;
    }

    /**
     * Delivers a saga type's events to {@code sagaRunner}: the same as {@code
     * listener(sagaRunner.asEventListener())} together with {@code lease(sagaRunner.lease())}, and
     * it binds this subscription's name to the runner at the end of {@code build()}: the name a
     * parallelism setting for the saga type refers to ({@code
     * streamrune.saga.subscriptions.<name>.parallelism}). A subscription built with {@code
     * listener(runner.asEventListener())} binds nothing. This subscription is then the anchor of
     * the saga type's lease in this process, and the runner's timeout runner and compensation-retry
     * sweeper act while it leads. Build a saga's subscription this way: with {@code
     * listener(runner.asEventListener())} a runner that carries a lease is never anchored, and its
     * timeout runner and sweeper act nowhere. Not together with {@link #listener}, {@link #lease}
     * or {@link #leadership}.
     *
     * @param sagaRunner the saga runner that receives the events
     * @return this builder
     */
    public Builder sagaRunner(SagaRunner<?> sagaRunner) {
      this.sagaRunner = sagaRunner;
      return this;
    }

    /**
     * Registers this subscription with {@code contributor} under its name on {@link #start()} and
     * unregisters it on {@link #close()}, so health reports its state, lag, errors and lease role.
     * Optional; the default {@link SubscriptionHealthContributor#NOOP} registers nothing. The
     * integrations cannot find a subscription the application builds itself.
     *
     * <p>The registration precedes the first poll. The subscription records each page whose
     * listener throws as a delivery error, and clears the errors when a page is delivered, exactly
     * as a {@link HealthTrackingEventListener} around the listener would — it wraps the listener
     * itself, so do not wrap it again: a listener that is already a {@code
     * HealthTrackingEventListener} for this contributor and name is left as it is and counted once,
     * but one wrapped inside another decorator would count twice.
     *
     * @param contributor the contributor that reports the subscription
     * @return this builder
     */
    public Builder healthContributor(SubscriptionHealthContributor contributor) {
      this.healthContributor = Objects.requireNonNull(contributor, "healthContributor is required");
      return this;
    }

    /**
     * The signal of the event store's appends: the subscription then polls when an append is
     * signalled, on its own polling thread, and still on its polling interval (see the class
     * javadoc). Pass the signal of the store given to {@link #eventStore}: {@code
     * BackendStores.appendSignal()} of the backend that built it. Optional; without one a
     * subscription built with {@link #sagaRunner} takes the signal an integration supplied to the
     * runner, and any other polls on its interval alone, as with {@link AppendSignal#NOOP}.
     *
     * @param appendSignal the signal; not {@code null}
     * @return this builder
     */
    public Builder appendSignal(AppendSignal appendSignal) {
      this.appendSignal = Objects.requireNonNull(appendSignal, "appendSignal is required");
      return this;
    }

    /**
     * The clock that times each delivery for the latency metric ({@code
     * streamrune.subscriptions.delivery.latency}). Optional; without one, or with a system clock
     * such as {@link Clock#systemUTC()}, the subscription times its deliveries with {@link
     * System#nanoTime()}, which no step of the wall clock disturbs. A test passes a {@code
     * MutableClock} to decide the latency it records. The clock also says when this subscription
     * was built, which decides what is history for {@link #startAt}.
     *
     * @param clock the clock; not {@code null}
     * @return this builder
     */
    public Builder clock(Clock clock) {
      this.clock = Objects.requireNonNull(clock, "clock is required");
      return this;
    }

    /**
     * The tracing each delivery batch is traced through, as the span {@code
     * subscription/{name}/deliver} (default {@link StreamRuneTracing#NOOP}, which traces nothing).
     * When its {@link TracingArea#SUBSCRIPTION} area is on, the subscription wraps its listener in
     * a {@link TracingEventListener}; a listener that already is one is not wrapped again.
     *
     * @param tracing the tracing; not {@code null}
     * @return this builder
     */
    public Builder tracing(StreamRuneTracing tracing) {
      this.tracing = Objects.requireNonNull(tracing, "tracing is required");
      return this;
    }

    /**
     * Where the subscription starts when it has never begun: with {@link StartPosition#HEAD} it
     * delivers only the events appended after its start is recorded, with {@link
     * StartPosition#BEGINNING} every stored event. The start is recorded in the {@link OffsetStore}
     * once, by the first poll of the first instance, with or without the lease; from then on the
     * checkpoint decides and this setting changes nothing. {@link
     * PollingEventSubscription#awaitBegun} waits for the record.
     *
     * <p>Optional: without it a subscription begins at the first event. Except one built with
     * {@link #sagaRunner}: when it has no checkpoint and the oldest stored event was recorded more
     * than an hour before this subscription was built, it delivers nothing and stops ({@link
     * PollingEventSubscription#startRefusal()}, health {@code DOWN}), because the saga would send
     * its commands for all of history. State one of the two for a new saga.
     *
     * <p>A subscription of a {@code ContinuousProjectionRunner.SubscriptionFactory} states none:
     * the runner has delivered the stored events before it builds the subscription.
     *
     * @param position the position; not {@code null}
     * @return this builder
     */
    public Builder startAt(StartPosition position) {
      this.startAt = Objects.requireNonNull(position, "position is required");
      return this;
    }

    /**
     * Refuses a start that is not stated, as for a saga's subscription; for a subscription that
     * wraps this one and hands it the saga runner's listener.
     *
     * @hidden
     * @param mustBeStated whether a start that is not stated is refused
     * @return this builder
     */
    @Internal
    public Builder startMustBeStated(boolean mustBeStated) {
      this.startMustBeStated = mustBeStated;
      return this;
    }

    /**
     * Builds the {@link PollingEventSubscription}. Requires {@code subscriptionName}, {@code
     * eventStore}, {@code offsetStore}, and {@code listener} or {@code sagaRunner}.
     *
     * @throws IllegalStateException when {@code sagaRunner} is already bound to a subscription
     *     whose configured parallelism differs from this one's
     * @throws IllegalArgumentException when two of the settings name one thing: {@code sagaRunner}
     *     with {@code listener}, {@code lease} or {@code leadership}; {@code lease} with {@code
     *     leadership}
     * @return the subscription
     */
    public PollingEventSubscription build() {
      refuseTwoSources("PollingEventSubscription.Builder");
      PollingEventSubscription subscription = new PollingEventSubscription(this);
      if (sagaRunner != null) {
        sagaRunner.bindSubscription(subscriptionName);
        subscription.boundSagaRunner.set(sagaRunner);
      }
      return subscription;
    }

    /** Refuses one setting named twice: a saga runner sets the listener and the lease. */
    private void refuseTwoSources(String prefix) {
      SubscriptionSources.refuseTwoSources(prefix, sagaRunner, listener, lease, leadership);
    }

    /** The saga runner's lease, else the one named, else one over the leadership, else none. */
    private SubscriptionLease resolvedLease() {
      return SubscriptionSources.resolvedLease(sagaRunner, lease, leadership, subscriptionName);
    }
  }
}
