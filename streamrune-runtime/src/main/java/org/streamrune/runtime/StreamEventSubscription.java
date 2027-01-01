package org.streamrune.runtime;

import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.EventStore;
import org.streamrune.core.StreamRuneMetrics;
import org.streamrune.core.projection.OffsetStore;
import org.streamrune.core.subscription.EventListener;
import org.streamrune.core.subscription.StartPosition;
import org.streamrune.core.subscription.StreamSubscription;
import org.streamrune.core.subscription.SubscriptionConfig;
import org.streamrune.core.tracing.StreamRuneTracing;
import org.streamrune.core.tracing.TracingArea;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.ProjectionName;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.SubscriptionName;

/**
 * Subscription that delivers events for a specific aggregate stream. Polls the event store for new
 * events on the given streamId.
 *
 * <p>The {@code subscriptionName} is the checkpoint key in the {@link OffsetStore}, which is a
 * single namespace shared with projection names and other subscription names. It must therefore be
 * unique: two subscriptions on the same stream need distinct names, otherwise they share one
 * checkpoint and steal events from each other.
 *
 * <p>Transient poll failures (event store or listener errors) are logged and retried with capped
 * exponential backoff — they never silently terminate the subscription. {@link #isRunning()}
 * reflects the actual liveness of the polling thread.
 *
 * <p><b>Deterministic read poison is bounded.</b> This subscription reads the GLOBAL stream and
 * filters by {@link #streamId()} only after the store has deserialized the whole page, so an
 * unregistered or corrupt event on <em>any</em> stream fails the read identically forever. After
 * {@link #DEFAULT_READ_POISON_BOUND} (5) consecutive such reads at the same checkpoint
 * (configurable via {@link Builder#readPoisonBound(int)}; {@code 0} disables the bound) the
 * subscription stops its polling thread — {@link #isRunning()} turns {@code false}, {@link
 * #readPoisonError()} exposes the {@link ProjectionReadPoisonException} and an ERROR log names the
 * remedy — instead of retrying forever while looking merely idle. It then STAYS stopped; nothing
 * restarts it. The remedy: register the missing event type or repair/erase the offending event
 * (which may belong to another stream), then call {@link #start()} again, which begins a fresh
 * streak.
 *
 * <p>The bound defaults ON here, unlike {@link PollingEventSubscription} and {@code
 * PostgresNotificationSubscription}, which default it to {@code 0} because the projection runner
 * they serve hands them its own bound. A {@code StreamEventSubscription} has no owning runner and
 * no health surface — no integration builds or health-checks one — so its caller must watch {@link
 * #isRunning()}, {@link #readPoisonError()} and {@link #consecutiveFailures()} itself.
 *
 * <p><b>Lifecycle is one-way.</b> {@link #close()} joins the polling thread before returning, and
 * is terminal: {@link #start()} refuses a closed subscription, and refuses one whose previous
 * polling thread is still winding down after a join timeout. This is the close-then-join discipline
 * the sibling runners apply ({@link PollingEventSubscription#close()}, {@code
 * PgNotificationListener}, {@link OutboxPoller}, {@code SagaTimeoutRunner}, the projection
 * runners); see {@link #close()} and {@link #start()} for why each half is needed here.
 *
 * @deprecated it reads the whole global stream to deliver one stream. To handle every event of a
 *     stream from a checkpoint, use a {@link PollingEventSubscription} whose listener skips the
 *     events of other streams: it reads as much and serves every stream. {@link SseEventFeed}
 *     follows single streams live, at most once and without a checkpoint, and {@link
 *     EventStore#readStream} reads one once.
 */
@Deprecated(since = "1.1.0")
public final class StreamEventSubscription implements StreamSubscription, ReadPoisonAware {

  private static final Logger logger = LoggerFactory.getLogger(StreamEventSubscription.class);
  private static final Duration MAX_FAILURE_BACKOFF = Duration.ofSeconds(60);

  /** Default bound on the {@link #close()} join, matching the sibling runners. */
  private static final long DEFAULT_CLOSE_JOIN_TIMEOUT_MS = 30_000;

  /**
   * Default bound on consecutive deterministic read/deserialization poison reads at the same
   * checkpoint before the subscription stops itself terminally — the same default the projection
   * runners apply to their catch-up and live reads. {@code 0} disables the bound.
   */
  public static final int DEFAULT_READ_POISON_BOUND = 5;

  private final SubscriptionName subscriptionName;
  private final StreamId streamId;
  private final EventStore eventStore;
  private final OffsetStore offsetStore;
  private final EventListener listener;
  private final SubscriptionConfig config;
  private final int fetchSize;
  private final StreamRuneMetrics metrics;

  /**
   * The consecutive deterministic poison reads at one checkpoint, against the bound of reads
   * tolerated before this subscription stops itself terminally; a bound of {@code 0} disables it
   * (unbounded retry). Touched only from pollOnce(), which runs on the single poll thread (start()
   * refuses a second poller while the previous one is alive) or on a direct caller of a
   * never-started subscription, and from start() before the poll thread starts, so its plain fields
   * suffice.
   */
  private final ReadPoisonStreak readPoisonStreak;

  /** The terminal read-poison error that stopped this subscription; {@code null} otherwise. */
  private final AtomicReference<ProjectionReadPoisonException> readPoison = new AtomicReference<>();

  private final AtomicBoolean running = new AtomicBoolean(false);

  /**
   * Set once by {@link #close()}. Distinct from {@code running}, which is only true between {@code
   * start()} and {@code close()}: {@link #pollOnce()} is also driven directly on a subscription
   * that was never started, and such a caller must still get a full drain. Only an explicit close
   * cuts a drain short.
   */
  private final AtomicBoolean closed = new AtomicBoolean(false);

  /** How long {@link #close()} waits for the polling thread; package-private knob for tests. */
  private final long closeJoinTimeoutMs;

  /** Times each delivery for the latency metric: the builder's clock, or System.nanoTime(). */
  private final TimeSource time;

  /** Where this subscription starts, decided at the top of the first polls. */
  private final SubscriptionStart start;

  /** The refusal that ended this subscription before its first event; {@code null} otherwise. */
  private final AtomicReference<SubscriptionStartRefusedException> startRefusal =
      new AtomicReference<>();

  private final ResilientPollLoop pollLoop;
  private volatile PollThread pollThread;

  /** A started polling thread and the interrupt deferral close() stops it through. */
  private record PollThread(Thread thread, InterruptDeferral interrupts) {}

  private StreamEventSubscription(Builder builder) {
    EventListener traced =
        TracingEventListener.traced(
            builder.listener,
            GuardedTracing.of(builder.tracing, builder.metrics),
            builder.subscriptionName);
    if (builder.subscriptionName == null) {
      throw new IllegalArgumentException("subscriptionName is required");
    }
    if (builder.streamId == null) {
      throw new IllegalArgumentException("streamId is required");
    }
    if (builder.eventStore == null) {
      throw new IllegalArgumentException("eventStore is required");
    }
    if (builder.offsetStore == null) {
      throw new IllegalArgumentException("offsetStore is required");
    }
    if (traced == null) {
      throw new IllegalArgumentException("listener is required");
    }
    if (builder.config == null) {
      throw new IllegalArgumentException("config is required");
    }
    if (builder.fetchSize <= 0) {
      throw new IllegalArgumentException("fetchSize must be positive");
    }
    if (builder.closeJoinTimeoutMs < 0) {
      throw new IllegalArgumentException("closeJoinTimeoutMs must not be negative");
    }
    this.closeJoinTimeoutMs = builder.closeJoinTimeoutMs;
    this.time = TimeSource.of(builder.clock);
    this.subscriptionName = builder.subscriptionName;
    this.streamId = builder.streamId;
    this.eventStore = builder.eventStore;
    this.offsetStore = builder.offsetStore;
    this.start =
        new SubscriptionStart(
            subscriptionName,
            builder.startAt,
            SubscriptionStart.isSagaListener(builder.listener),
            eventStore,
            offsetStore,
            time.instant());
    this.listener = traced;
    this.config = builder.config;
    this.fetchSize = builder.fetchSize;
    this.metrics =
        GuardedMetrics.of(
            Objects.requireNonNull(builder.metrics, "metrics is required"),
            "StreamEventSubscription[" + subscriptionName.value() + "]");
    this.readPoisonStreak = new ReadPoisonStreak(builder.readPoisonBound);
    Duration maxBackoff =
        this.config.pollingInterval().compareTo(MAX_FAILURE_BACKOFF) > 0
            ? this.config.pollingInterval()
            : MAX_FAILURE_BACKOFF;
    this.pollLoop =
        new ResilientPollLoop(
            "stream subscription '" + this.subscriptionName.value() + "'",
            running::get,
            this::sleepWithJitter,
            this.config.pollingInterval(),
            maxBackoff);
  }

  @Override
  public StreamId streamId() {
    return streamId;
  }

  /**
   * Starts the polling thread.
   *
   * <p><b>A restart is refused, not silently accepted.</b> {@code running.compareAndSet(false,
   * true)} alone is not a guard: it succeeds the instant {@code close()} flips the flag — while the
   * previous poll thread may still be inside {@code pollOnce()}, whose delivery close() does not
   * interrupt. Two poll threads would then share one checkpoint: both read {@code lastOffset = N},
   * both delivered the same batch to the same listener, and both saved (with an OffsetStore that is
   * not monotonic-guarded, the later save can even regress the checkpoint). This is the same guard
   * {@code OutboxPoller} / {@code SagaTimeoutRunner} / the projection runners apply after a join
   * that timed out and {@code ContinuousProjectionRunner} applies via its {@code
   * previousRunThread.isAlive()} check.
   *
   * @throws IllegalStateException if the subscription is already running, has been closed, or its
   *     previous polling thread has not finished winding down
   */
  @Override
  public void start() {
    if (closed.get()) {
      throw new IllegalStateException("Subscription is closed and cannot be restarted");
    }
    PollThread previous = pollThread;
    if (previous != null && previous.thread().isAlive()) {
      throw new IllegalStateException(
          "Previous polling thread is still running — refusing to start a second poller on the"
              + " same checkpoint");
    }
    if (!running.compareAndSet(false, true)) {
      throw new IllegalStateException("Subscription already running");
    }
    // A fresh start is a fresh read-poison streak: a subscription stopped by the bound
    // may be started again once the offending event is repaired. The previous poll thread is dead
    // (checked above) and Thread.start() below publishes these writes to the new one.
    readPoison.set(null);
    startRefusal.set(null);
    readPoisonStreak.reset();
    Thread t =
        Thread.ofVirtual()
            .name("streamrune-stream-poll-" + subscriptionName.value())
            .unstarted(this::runPollLoop);
    pollThread = new PollThread(t, new InterruptDeferral());
    t.start();
  }

  @Override
  public boolean isRunning() {
    return running.get();
  }

  /**
   * Stops the subscription and waits for the polling thread to finish its in-flight poll cycle.
   *
   * <p><b>Why the join.</b> The interrupt does not stop {@link #pollOnce()} at once: the thread may
   * be inside {@code readGlobalStream} / {@code listener.onEvents} / {@code saveOffset}, and the
   * delivery and its checkpoint save run with the interrupt held back (on a virtual thread an
   * interrupt fails every blocking socket call made while the flag is set, so the listener's own
   * store writes and the checkpoint save would fail and the page be delivered again). The interrupt
   * reaches the thread once the page is done. Without the join, {@code close()} returned while that
   * batch was still in flight, so it kept running — and saved its checkpoint — after the caller had
   * moved on to the next teardown step, typically closing the shared {@code DataSource} out from
   * under it. Either the batch dies mid-delivery with the read model half-applied and no checkpoint
   * saved, or it commits a checkpoint after the subscription was supposed to be gone. Same
   * rationale, same shape as {@link PollingEventSubscription#close()}.
   *
   * <p>Waits up to the configured join timeout (30 s by default); if the thread is still alive
   * after that (a stuck listener), a warning is logged and {@code close()} returns anyway — but the
   * subscription stays permanently non-restartable, so a {@link #start()} cannot put a second
   * poller on the checkpoint next to the stuck one. Calling {@code close()} from the listener
   * itself (i.e. on the polling thread) only signals and returns; joining the current thread would
   * deadlock. If the closing thread is interrupted while waiting, the wait is abandoned and the
   * interrupt flag restored. Idempotent.
   */
  @Override
  public void close() {
    closed.set(true);
    running.set(false);
    PollThread current = pollThread;
    if (current == null) {
      return;
    }
    Thread t = current.thread();
    current.interrupts().interrupt(t);
    if (t == Thread.currentThread()) {
      return;
    }
    try {
      t.join(closeJoinTimeoutMs);
    } catch (InterruptedException _) {
      Thread.currentThread().interrupt();
      return;
    }
    if (t.isAlive()) {
      logger.warn(
          "Stream subscription '{}' polling thread did not stop within {} ms after close() — the"
              + " in-flight batch is still processing and may save its offset after this call",
          subscriptionName.value(),
          closeJoinTimeoutMs);
    }
  }

  /**
   * Runs one poll cycle, DRAINING the global stream to its head, and returns how many of this
   * stream's events were delivered.
   *
   * <p><b>Throughput bound.</b> This subscription reads the GLOBAL stream and filters it, so a
   * single page per {@code pollingInterval} caps it at {@code fetchSize / pollingInterval} GLOBAL
   * events per second — and {@link ResilientPollLoop} sleeps the idle delay after every successful
   * poll, full page included. Any application whose total write rate exceeds that ceiling starves
   * this subscription of its own stream's events without bound, even when that stream is nearly
   * idle. Draining removes the ceiling, matching {@link PollingEventSubscription#pollOnce()},
   * {@code PollingProjectionRunner.run}, {@code PostgresNotificationSubscription.pollAndDeliver}
   * and both projection runners' catch-up loops.
   *
   * <p><b>No {@code pollLock}, deliberately.</b> The sibling {@link
   * PollingEventSubscription#pollOnce()} serializes under one because it has a SECOND public entry
   * point — {@code triggerImmediatePoll()}, which a test or a hand-driven node calls on its own
   * thread. This class has none: {@code pollOnce()} is package-private with exactly one production
   * caller (the poll loop below), and {@link #start()} refuses to spawn a second poll thread while
   * the previous one is alive. Single-poller is therefore enforced by the lifecycle guard rather
   * than by a lock that no reachable caller could contend, and adding one would advertise a
   * concurrent-poll contract this class does not offer.
   *
   * <p>The drain ends on an EMPTY read, never on a short page: {@code readGlobalStream}'s
   * contiguity guard truncates a page at a permanent hole, so a short page does not mean the head
   * was reached. Each page saves its own checkpoint before the next read, so a failure part-way
   * through keeps the progress already made; {@code close()} is re-checked between pages so
   * teardown is not blocked behind an unbounded catch-up.
   */
  int pollOnce() {
    decideStart();
    ProjectionName name = ProjectionName.of(subscriptionName.value());
    int delivered = 0;
    while (true) {
      GlobalOffset lastOffset = offsetStore.getLastOffset(name);
      List<EventEnvelope> events;
      try {
        events = eventStore.readGlobalStream(lastOffset, fetchSize);
      } catch (RuntimeException readError) {
        // Only the READ is a read-poison candidate — and because this subscription
        // reads the GLOBAL page and filters by stream afterwards, a FOREIGN stream's unregistered
        // or corrupt event poisons it just the same. A listener failure below is a processing
        // failure and is never bounded here.
        onReadFailure(lastOffset, readError); // throws the terminal poison once the bound is hit
        throw readError;
      }
      // A successful read clears any read-poison streak.
      resetReadPoison();

      if (events.isEmpty()) {
        return delivered;
      }

      // Filter events for this stream
      List<EventEnvelope> streamEvents =
          events.stream().filter(e -> streamId.equals(e.streamId())).toList();

      deliver(name, streamEvents, events.getLast().globalOffset());
      delivered += streamEvents.size();

      if (closed.get()) {
        return delivered;
      }
    }
  }

  /** Decides where this subscription starts; a refusal ends it. */
  private void decideStart() {
    try {
      start.decideBeforeLease();
      start.decideUnderLease();
    } catch (SubscriptionStartRefusedException refused) {
      startRefusal.set(refused);
      running.set(false);
      logger.error("{} The subscription has stopped", refused.getMessage(), refused);
      throw refused;
    }
  }

  /**
   * Waits until the start of this subscription is recorded, by this instance or another one that
   * runs it. {@link #start()} returns before that: an event appended in between may lie at or
   * before the head a subscription built with {@link StartPosition#HEAD} begins at, and is then not
   * delivered. Every event of the stream appended after an answer that {@link
   * AwaitedStart#orElseThrow()} passes is delivered.
   *
   * @param timeout how long to wait at most; zero looks once
   * @return {@link AwaitedStart.Status#BEGUN} with the global offset it began after, or why there
   *     is none
   */
  public AwaitedStart awaitBegun(Duration timeout) {
    return start.awaitBegun(timeout, () -> closed.get() || startRefusal.get() != null);
  }

  /**
   * Why this subscription ended itself before its first event: it drives a saga and has no start
   * position, or {@link StartPosition#HEAD} cannot be recorded. Empty when it did not.
   *
   * @return the refusal, or empty when the subscription did not end that way
   */
  public Optional<SubscriptionStartRefusedException> startRefusal() {
    return Optional.ofNullable(startRefusal.get());
  }

  /**
   * Delivers this stream's events of one page and saves the checkpoint past the whole page. On the
   * polling thread this runs with close()'s interrupt held back: on a virtual thread an interrupt
   * fails every blocking socket call made while the flag is set, so the listener's own store writes
   * and the checkpoint save would fail and the page be delivered again. The interrupt is delivered
   * when the page is done; close() waits for it. Reads stay interruptible.
   */
  private void deliver(
      ProjectionName name, List<EventEnvelope> streamEvents, GlobalOffset pageEnd) {
    PollThread current = pollThread;
    InterruptDeferral interrupts =
        current != null && current.thread() == Thread.currentThread() ? current.interrupts() : null;
    if (interrupts != null) {
      interrupts.defer();
    }
    try {
      if (!streamEvents.isEmpty()) {
        long start = time.nanoTime();
        listener.onEvents(streamEvents);
        // Record only events actually delivered to the listener (this stream's events). A listener
        // failure above propagates before recording and leaves the checkpoint untouched.
        recordDelivery(streamEvents.size(), time.nanoTime() - start);
      }
      // Advance the checkpoint past the entire fetched page, including foreign-stream events.
      // Saving only the last delivered event's offset would stall the subscription forever once a
      // full page contains nothing but other streams' events. Saved only after a successful
      // delivery (at-least-once: a listener failure above leaves the checkpoint untouched).
      offsetStore.saveOffset(name, pageEnd);
    } finally {
      if (interrupts != null) {
        interrupts.resume();
      }
    }
  }

  /**
   * Bounds a deterministic read/deserialization poison, mirroring {@link PollingEventSubscription}
   * and {@code PostgresNotificationSubscription}. This subscription reads the GLOBAL stream and
   * filters by {@link #streamId()} only after {@code readGlobalStream} has deserialized the whole
   * page, so an unregistered or corrupt event on ANY stream — one this subscription would have
   * discarded anyway — fails the read identically forever. Without a bound the {@link
   * ResilientPollLoop} retried it as a "transient" store error indefinitely: the checkpoint never
   * advanced, {@link #isRunning()} stayed {@code true}, and nothing distinguished "wedged on a
   * poison" from "idle". After {@code readPoisonBound} consecutive deterministic poison reads at
   * the SAME checkpoint the subscription stops itself terminally ({@code isRunning() == false}),
   * logs the remedy — there is no owning runner to surface a stream subscription's halt — and
   * exposes the {@link ProjectionReadPoisonException} via {@link #readPoisonError()}. A transient
   * infrastructure read error (SQLException-caused), or a moved checkpoint, resets the streak and
   * is left to the resilient loop's unbounded retry. No-op when {@code readPoisonBound == 0}.
   */
  private void onReadFailure(GlobalOffset checkpoint, RuntimeException readError) {
    var poison = readPoisonStreak.record(subscriptionName.value(), checkpoint, readError);
    if (poison == null) {
      return;
    }
    readPoison.set(poison);
    // Stop the poll loop: `running` is its keepRunning condition, so it exits after this cycle's
    // backoff and isRunning() reports false. set() (not CAS) — this terminal stop must win, and it
    // is flipped BEFORE the log so the truthful state never depends on the log call.
    running.set(false);
    logger.error(
        "Stream subscription '{}' stopping terminally: a read/deserialization poison failed"
            + " deterministically {} time(s) at checkpoint {} and can never be read on retry —"
            + " register the missing event type or repair/erase the offending event (it may belong"
            + " to ANOTHER stream: this subscription reads the global stream and filters"
            + " afterwards), then start() the subscription again",
        subscriptionName.value(),
        readPoisonStreak.failures(),
        checkpoint.value(),
        poison);
    throw poison;
  }

  private void resetReadPoison() {
    readPoisonStreak.reset();
  }

  /**
   * {@inheritDoc}
   *
   * <p>Non-null only after the read-poison bound stopped this subscription.
   */
  @Override
  public ProjectionReadPoisonException readPoisonError() {
    return readPoison.get();
  }

  /**
   * Records {@code count} delivered events and the batch delivery latency. Metric failures are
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
   * value means the subscription is degraded — still running, retrying with backoff.
   *
   * @return the number of poll cycles that failed in a row
   */
  public int consecutiveFailures() {
    return pollLoop.consecutiveFailures();
  }

  private void runPollLoop() {
    try {
      // ResilientPollLoop logs failures and retries with capped exponential backoff; it exits
      // only on close() or interrupt — a transient error never silently kills the subscription.
      pollLoop.run(
          () -> {
            try {
              pollOnce();
            } catch (SubscriptionStartRefusedException _) {
              // logged where it is decided; the loop ends
            }
          });
    } finally {
      // Keep isRunning() truthful even if the thread exits for any reason other than close().
      running.set(false);
    }
  }

  private Duration sleepWithJitter() {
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

  /** Collects the settings of a stream subscription. */
  public static final class Builder {
    private SubscriptionName subscriptionName;
    private StreamId streamId;
    private EventStore eventStore;
    private OffsetStore offsetStore;
    private EventListener listener;
    private SubscriptionConfig config = SubscriptionConfig.DEFAULT;
    private int fetchSize = 100;
    private StreamRuneMetrics metrics = StreamRuneMetrics.NOOP;
    private long closeJoinTimeoutMs = DEFAULT_CLOSE_JOIN_TIMEOUT_MS;
    private int readPoisonBound = DEFAULT_READ_POISON_BOUND;
    private Clock clock;
    private StreamRuneTracing tracing = StreamRuneTracing.NOOP;
    private StartPosition startAt;

    /** Creates an empty builder. */
    public Builder() {}

    /**
     * Unique checkpoint name for this subscription. Shares the {@link OffsetStore} namespace with
     * projection names and other subscription names — required, no default, so two subscriptions on
     * the same stream can never silently share a checkpoint.
     *
     * @param name the unique checkpoint name
     * @return this builder
     */
    public Builder subscriptionName(SubscriptionName name) {
      this.subscriptionName = name;
      return this;
    }

    /**
     * Sets the stream to subscribe to.
     *
     * @param streamId the stream to subscribe to
     * @return this builder
     */
    public Builder streamId(StreamId streamId) {
      this.streamId = streamId;
      return this;
    }

    /**
     * Sets the event store to poll.
     *
     * @param store the event store to poll
     * @return this builder
     */
    public Builder eventStore(EventStore store) {
      this.eventStore = store;
      return this;
    }

    /**
     * Sets the offset store that holds the checkpoint.
     *
     * @param store the offset store
     * @return this builder
     */
    public Builder offsetStore(OffsetStore store) {
      this.offsetStore = store;
      return this;
    }

    /**
     * Sets the listener that receives the events.
     *
     * @param listener the listener
     * @return this builder
     */
    public Builder listener(EventListener listener) {
      this.listener = listener;
      return this;
    }

    /**
     * Sets the polling configuration.
     *
     * @param config the polling configuration
     * @return this builder
     */
    public Builder config(SubscriptionConfig config) {
      this.config = config;
      return this;
    }

    /**
     * Sets the most events per poll cycle.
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
     * How long {@link StreamEventSubscription#close()} waits for the polling thread before logging
     * a warning and returning. Package-private: tests use it to drive the join-timeout branch
     * without waiting out the 30-second production bound.
     */
    Builder closeJoinTimeoutMs(long millis) {
      this.closeJoinTimeoutMs = millis;
      return this;
    }

    /**
     * Consecutive deterministic read/deserialization poison reads at the same checkpoint tolerated
     * before the subscription stops itself terminally and exposes the error via {@link
     * ReadPoisonAware#readPoisonError()}. Defaults to {@link
     * StreamEventSubscription#DEFAULT_READ_POISON_BOUND}; {@code 0} disables the bound and keeps
     * the unbounded retry.
     *
     * @param bound the consecutive poison reads that stop the subscription. {@code 0} disables the
     *     bound
     * @return this builder
     */
    public Builder readPoisonBound(int bound) {
      this.readPoisonBound = bound;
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
     * delivers only the events of its stream appended after its start is recorded, with {@link
     * StartPosition#BEGINNING}, the default, every stored one. The start is an offset of the global
     * stream, recorded in the {@link OffsetStore} once, by the first poll; from then on the
     * checkpoint decides and this setting changes nothing. {@link
     * StreamEventSubscription#awaitBegun} waits for the record.
     *
     * @param position the position; not {@code null}
     * @return this builder
     */
    public Builder startAt(StartPosition position) {
      this.startAt = Objects.requireNonNull(position, "position is required");
      return this;
    }

    /**
     * Builds the subscription. Requires {@code subscriptionName}.
     *
     * @return the subscription
     */
    public StreamEventSubscription build() {
      return new StreamEventSubscription(this);
    }
  }
}
