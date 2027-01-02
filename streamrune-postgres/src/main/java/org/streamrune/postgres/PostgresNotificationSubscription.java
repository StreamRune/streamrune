package org.streamrune.postgres;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import java.net.URLDecoder;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Properties;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;
import javax.naming.InitialContext;
import javax.naming.NamingException;
import javax.sql.DataSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.EventStore;
import org.streamrune.core.projection.OffsetStore;
import org.streamrune.core.subscription.EventListener;
import org.streamrune.core.subscription.EventSubscription;
import org.streamrune.core.subscription.StartPosition;
import org.streamrune.core.subscription.SubscriptionConfig;
import org.streamrune.core.subscription.SubscriptionLeadership;
import org.streamrune.core.tracing.StreamRuneTracing;
import org.streamrune.core.tracing.TracingArea;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.ProjectionName;
import org.streamrune.core.types.SubscriptionName;
import org.streamrune.runtime.AwaitedStart;
import org.streamrune.runtime.EventPages;
import org.streamrune.runtime.ProjectionReadPoisonException;
import org.streamrune.runtime.ReadPoisonAware;
import org.streamrune.runtime.ReadPoisonClassifier;
import org.streamrune.runtime.ReadPoisonStreak;
import org.streamrune.runtime.SagaRunner;
import org.streamrune.runtime.SubscriptionLease;
import org.streamrune.runtime.SubscriptionSources;
import org.streamrune.runtime.SubscriptionStart;
import org.streamrune.runtime.SubscriptionStartRefusedException;
import org.streamrune.runtime.TracingEventListener;

/**
 * PostgreSQL-backed {@link EventSubscription} that uses {@code LISTEN}/{@code NOTIFY} for
 * low-latency event delivery.
 *
 * <h2>Architecture</h2>
 *
 * <ul>
 *   <li>Maintains one <b>dedicated</b> connection for LISTEN (never pooled)
 *   <li>Uses the shared {@code DataSource} for event polling and offset saves (pooled)
 *   <li>When a notification arrives, <b>drains</b> to the head — reading successive pages until the
 *       backlog is exhausted, so a burst that appended more than {@code fetchSize} events in one
 *       append (one NOTIFY) is fully delivered rather than stranding everything past the first page
 *   <li>Polls once right after LISTEN is established — both on initial start and after every
 *       reconnect — so events appended while the subscription was down (and whose NOTIFY was
 *       therefore missed) are caught up without waiting for the next notification
 *   <li>Polls periodically on {@link SubscriptionConfig#pollingInterval()} as a fallback, so a
 *       dropped/failed/coalesced best-effort NOTIFY is still recovered even if no further
 *       notification ever arrives, as long as the {@code LISTEN} connection stands
 *   <li>If the connection drops, automatically reconnects — including a connection whose server
 *       vanished without closing it (a crashed node, an instance replaced behind a virtual IP or a
 *       DNS name), which no wait for notifications can tell from a quiet channel: after 10 s
 *       without a notification the connection must answer {@code SELECT 1} within 5 s or is
 *       replaced
 * </ul>
 *
 * <p><b>Nothing is delivered without a {@code LISTEN} connection.</b> The fallback poll runs on the
 * thread that waits for notifications. While that thread has no connection to listen on, neither a
 * notification nor a fallback poll delivers an event; delivery goes on when it has one again.
 *
 * <p><b>A page that fails waits for its backoff.</b> A read or a delivery that fails is logged at
 * {@code ERROR} and tried again from the checkpoint after a capped exponential backoff with jitter:
 * the polling interval (at least 10 ms) after the first failure, doubled for each failure in a row,
 * at most 60 seconds (or the polling interval, when that is longer). A notification or a fallback
 * tick that comes during the backoff does not deliver the page again; it is served by the retry
 * that ends the backoff, which drains to the head of the stream. A poll that succeeds ends the
 * backoff.
 *
 * <p><b>Read-poison bound.</b> A read that fails DETERMINISTICALLY — an event whose type is not in
 * this replica's {@code EventTypeRegistry} after a rolling deploy, or a corrupt /
 * schema-incompatible payload — fails identically on every retry. After {@code readPoisonBound}
 * consecutive deterministic poison reads AT THE SAME CHECKPOINT this subscription stops itself
 * ({@code isRunning() == false}) and exposes the terminal {@link ProjectionReadPoisonException} via
 * {@link #readPoisonError()}, which the owning {@code ContinuousProjectionRunner} reads to HALT
 * with health DOWN, as on the default polling path. A transient infrastructure read failure, or any
 * progress of the checkpoint, resets the streak. {@code readPoisonBound == 0} (the {@link Builder}
 * default) disables the bound: the subscription retries the read with its backoff until a
 * deployment makes the event readable.
 *
 * <h2>Setup</h2>
 *
 * <p>{@link PostgresEventStore} issues {@code pg_notify('streamrune_events', ...)} (the payload is
 * the newest committed global offset) after the appends it commits, at most once every 20 ms per
 * store — best-effort, which is why the periodic poll fallback exists. Code that appends through
 * another path can call {@link #notifyNewEvents()} on an active subscription to trigger an
 * immediate poll.
 *
 * <p>The notification channel is {@code streamrune_events}. The dedicated connection issues {@code
 * LISTEN streamrune_events} on start.
 *
 * <h2>Where the LISTEN connection comes from</h2>
 *
 * <p>{@link Builder#listenDataSource(DataSource)} takes the DataSource the subscription listens on;
 * the subscription owns it and closes it with itself. {@link #createListenDataSource(DataSource)}
 * builds one from the application's DataSource: a {@code HikariDataSource}, or any DataSource
 * exposing {@code getJdbcUrl()}, {@code getUrl()} or {@code getURL()} (plus {@code getUsername()} /
 * {@code getUser()} and {@code getPassword()}), such as {@code PGSimpleDataSource}. A DataSource
 * exposing none of them — Agroal on Quarkus, which keeps its URL in a configuration object, or a
 * proxy around a pool — cannot be read that way and {@code createListenDataSource} refuses it.
 * Build the LISTEN DataSource from the same settings yourself (on Quarkus, from {@code
 * quarkus.datasource.*}) and hand it to {@code listenDataSource}: a pool dedicated to this
 * subscription, holding at most one connection, that validates a connection when it is borrowed
 * (the subscription holds that connection for its whole life and borrows again after it breaks).
 * Never hand it the application's own pool, whose connection the subscription would keep for good
 * and close with itself. The subscription switches the connection's transaction mode itself:
 * PostgreSQL registers a {@code LISTEN} only when its transaction commits. {@code
 * HybridEventSubscription} has no such blind spot: on a DataSource that is not a {@code
 * HikariDataSource} it borrows its LISTEN connection from that DataSource.
 *
 * <pre>{@code
 * var subscription =
 *     PostgresNotificationSubscription.builder(SubscriptionName.of("order-summary"))
 *         .listenDataSource(PostgresNotificationSubscription.createListenDataSource(dataSource))
 *         .eventStore(eventStore)
 *         .offsetStore(offsetStore)
 *         .listener(listener)
 *         .config(config)
 *         .fetchSize(100)
 *         .build();
 * }</pre>
 *
 * @deprecated use {@link org.streamrune.runtime.PollingEventSubscription} with the application's
 *     {@link PostgresAppendSignal}. This class delivers nothing while it has no {@code LISTEN}
 *     connection, the fallback poll included.
 */
@Deprecated(since = "1.1.0")
public final class PostgresNotificationSubscription implements EventSubscription, ReadPoisonAware {

  private static final Logger log = LoggerFactory.getLogger(PostgresNotificationSubscription.class);

  private static final String CHANNEL = "streamrune_events";

  /** How long {@link #close()} waits for the listen thread, matching the sibling runners. */
  private static final long CLOSE_JOIN_TIMEOUT_MS = 30_000;

  /** The shortest first backoff after a failed poll, as the poll loops of the runtime keep. */
  private static final long MIN_INITIAL_BACKOFF_MS = 10;

  /** The longest backoff after failed polls, unless the polling interval is longer. */
  private static final Duration MAX_FAILURE_BACKOFF = Duration.ofSeconds(60);

  /** The longest wait for notifications in one call, so that a stop is seen soon. */
  private static final long MAX_NOTIFICATION_WAIT_MS = 500;

  private final SubscriptionName subscriptionName;
  private final DataSource listenDataSource;
  private final EventStore eventStore;
  private final OffsetStore offsetStore;
  private final EventListener listener;
  private final SubscriptionConfig config;
  private final int fetchSize;
  private final ListenConnectionProbe probe;

  /**
   * The consecutive deterministic poison reads at one checkpoint, against the bound of reads
   * tolerated before this subscription stops itself terminally. A bound of {@code 0} disables it
   * (the standalone default). Touched only from pollAndDeliver, which runs solely on the single
   * listen thread, so its plain fields suffice.
   */
  private final ReadPoisonStreak readPoisonStreak;

  /**
   * The polls that failed in a row, and when the backoff after the last of them ends ({@link
   * System#nanoTime()}). Touched only on the listen thread, so plain fields suffice.
   */
  private int failedPolls;

  private long retryAtNanos;

  /** The terminal read-poison error that stopped this subscription; {@code null} otherwise. */
  private final AtomicReference<ProjectionReadPoisonException> readPoison = new AtomicReference<>();

  private final AtomicBoolean running = new AtomicBoolean(false);

  /** Set once by {@link #close()}; makes close terminal so a restart cannot be accepted. */
  private final AtomicBoolean closed = new AtomicBoolean(false);

  /** The runner of {@link Builder#sagaRunner}, until close() releases its bind; else null. */
  private final AtomicReference<SagaRunner<?>> boundSagaRunner = new AtomicReference<>();

  private volatile Thread listenerThread;

  // close() interrupts the listen thread through these: never while it delivers a page or resigns
  // its lease (see withInterruptHeldBack), but when that ends. Both booleans guarded by
  // interruptLock, so close() cannot interrupt between the listen thread clearing its flag and
  // starting that work.
  private final ReentrantLock interruptLock = new ReentrantLock();
  private boolean holdingInterruptBack;
  private boolean stopRequested;
  private final AtomicBoolean notified = new AtomicBoolean(false);
  private final AtomicBoolean connected = new AtomicBoolean(false);

  /**
   * The lease this subscription delivers under; {@link SubscriptionLease#ungated()} for a
   * subscription that takes none.
   */
  private final SubscriptionLease lease;

  /**
   * The anchor of {@link #lease} the current listen thread delivers under, opened by each {@link
   * #start()}; {@code null} before the first start and for an ungated subscription. The listen
   * thread closes it when it exits.
   */
  private volatile SubscriptionLease.Anchor anchor;

  /** Where this subscription starts, decided at the top of the first polls. */
  private final SubscriptionStart start;

  /** The refusal that ended this subscription before its first event; {@code null} otherwise. */
  private final AtomicReference<SubscriptionStartRefusedException> startRefusal =
      new AtomicReference<>();

  private PostgresNotificationSubscription(Builder builder) {
    if (builder.subscriptionName == null) {
      throw new IllegalArgumentException("subscriptionName is required");
    }
    if (builder.listenDataSource == null) {
      throw new IllegalArgumentException("listenDataSource is required");
    }
    if (builder.eventStore == null) {
      throw new IllegalArgumentException("eventStore is required");
    }
    if (builder.offsetStore == null) {
      throw new IllegalArgumentException("offsetStore is required");
    }
    EventListener resolvedListener =
        builder.sagaRunner != null ? builder.sagaRunner.asEventListener() : builder.listener;
    if (resolvedListener == null) {
      throw new IllegalArgumentException("listener is required");
    }
    if (builder.config == null) {
      throw new IllegalArgumentException("config is required");
    }
    if (builder.fetchSize <= 0) {
      throw new IllegalArgumentException("fetchSize is required and must be positive");
    }
    this.subscriptionName = builder.subscriptionName;
    this.listenDataSource = builder.listenDataSource;
    this.eventStore = builder.eventStore;
    this.offsetStore = builder.offsetStore;
    this.start =
        new SubscriptionStart(
            subscriptionName,
            builder.startAt,
            builder.sagaRunner != null || SubscriptionStart.isSagaListener(builder.listener),
            eventStore,
            offsetStore,
            Instant.now());
    this.listener =
        TracingEventListener.traced(resolvedListener, builder.tracing, subscriptionName);
    this.lease = builder.resolvedLease();
    this.config = builder.config;
    this.fetchSize = builder.fetchSize;
    this.readPoisonStreak = new ReadPoisonStreak(builder.readPoisonBound);
    this.probe =
        new ListenConnectionProbe(builder.livenessProbeIntervalMs, builder.livenessProbeTimeoutMs);
  }

  /**
   * Starts a builder for a subscription named {@code subscriptionName}. {@link
   * Builder#listenDataSource}, {@link Builder#eventStore}, {@link Builder#offsetStore}, {@link
   * Builder#listener}, {@link Builder#config} and a positive {@link Builder#fetchSize} are
   * required; {@link Builder#readPoisonBound} is optional.
   *
   * @param subscriptionName the subscription's name; it keys the checkpoint in the offset store and
   *     names the listen thread
   * @return a new builder
   */
  public static Builder builder(SubscriptionName subscriptionName) {
    return new Builder(subscriptionName);
  }

  /** Builder for {@link PostgresNotificationSubscription}; see {@link #builder}. */
  public static final class Builder {

    private final SubscriptionName subscriptionName;
    private DataSource listenDataSource;
    private EventStore eventStore;
    private OffsetStore offsetStore;
    private EventListener listener;
    private SubscriptionConfig config;
    private int fetchSize;
    private int readPoisonBound;
    private long livenessProbeIntervalMs =
        PgNotificationListener.DEFAULT_LIVENESS_PROBE_INTERVAL_MS;
    private long livenessProbeTimeoutMs = PgNotificationListener.DEFAULT_LIVENESS_PROBE_TIMEOUT_MS;
    private SubscriptionLease lease;
    private SubscriptionLeadership leadership = SubscriptionLeadership.NOOP;
    private SagaRunner<?> sagaRunner;
    private StreamRuneTracing tracing = StreamRuneTracing.NOOP;
    private StartPosition startAt;

    private Builder(SubscriptionName subscriptionName) {
      this.subscriptionName = subscriptionName;
    }

    /**
     * The DataSource the subscription takes its LISTEN connection from, usually {@link
     * #createListenDataSource(DataSource)}. Any DataSource dedicated to this subscription works —
     * build one yourself when {@code createListenDataSource} cannot read the application's settings
     * (see "Where the LISTEN connection comes from" in the class documentation). The subscription
     * owns it and closes it in {@link PostgresNotificationSubscription#close()} when it is {@link
     * AutoCloseable}; never pass the application's own pool.
     *
     * @param listenDataSource the dedicated data source of the LISTEN connection
     * @return this builder
     */
    public Builder listenDataSource(DataSource listenDataSource) {
      this.listenDataSource = listenDataSource;
      return this;
    }

    /**
     * The event store the subscription reads the global stream from.
     *
     * @param eventStore the event store to poll
     * @return this builder
     */
    public Builder eventStore(EventStore eventStore) {
      this.eventStore = eventStore;
      return this;
    }

    /**
     * The store holding this subscription's checkpoint. Built by a {@code
     * ContinuousProjectionRunner.SubscriptionFactory}, pass the {@code checkpoints} the factory is
     * handed — the run's checkpoints, which the runner commits every batch through — never an
     * offset store the factory captured.
     *
     * @param offsetStore the offset store that records the checkpoints
     * @return this builder
     */
    public Builder offsetStore(OffsetStore offsetStore) {
      this.offsetStore = offsetStore;
      return this;
    }

    /**
     * The listener each read page is delivered to.
     *
     * @param listener the listener that receives the events
     * @return this builder
     */
    public Builder listener(EventListener listener) {
      this.listener = listener;
      return this;
    }

    /**
     * The subscription config; its polling interval drives the poll fallback.
     *
     * @param config the subscription configuration
     * @return this builder
     */
    public Builder config(SubscriptionConfig config) {
      this.config = config;
      return this;
    }

    /**
     * The page size of each global-stream read; must be positive.
     *
     * @param fetchSize the maximum number of events per read
     * @return this builder
     */
    public Builder fetchSize(int fetchSize) {
      this.fetchSize = fetchSize;
      return this;
    }

    /**
     * The read-poison bound: consecutive deterministic poison reads at the same checkpoint
     * tolerated before the subscription stops terminally. {@code 0} (the default) disables the
     * bound: the subscription retries the read with its backoff until a deployment makes the event
     * readable; a negative value is treated as {@code 0}. Set it from a {@code
     * ContinuousProjectionRunner.SubscriptionFactory}, threading the {@code readPoisonBound} the
     * factory is handed, so a deterministic live read poison HALTs the projection instead of
     * freezing the read model while health reports UP. Leave it at {@code 0} on a leased
     * subscription, a saga's above all: an event no replica can read stops each replica that takes
     * the lease in turn, and then no replica holds the lease, so none claims the saga type's
     * deadlines.
     *
     * @param readPoisonBound the read-poison bound, {@code 0} for unbounded
     * @return this builder
     */
    public Builder readPoisonBound(int readPoisonBound) {
      this.readPoisonBound = readPoisonBound;
      return this;
    }

    /**
     * Overrides the LISTEN connection's liveness probe: the silence after which it is probed and
     * how long the probe may wait for its answer. Package-private: production uses 10 s and 5 s.
     */
    Builder livenessProbe(long intervalMs, long timeoutMs) {
      this.livenessProbeIntervalMs = intervalMs;
      this.livenessProbeTimeoutMs = timeoutMs;
      return this;
    }

    /**
     * The lease this subscription delivers under: it delivers only while this process holds it, and
     * anchors it from {@code start()} to its close. Optional; without a lease, a leadership or a
     * saga runner the subscription delivers on every replica that runs it. Not together with {@link
     * #leadership} or {@link #sagaRunner}.
     *
     * @param lease the lease this subscription delivers under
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
     * sweeper act while it leads. Not together with {@link #listener}, {@link #lease} or {@link
     * #leadership}.
     *
     * @param sagaRunner the runner that handles the events of the saga type
     * @return this builder
     */
    public Builder sagaRunner(SagaRunner<?> sagaRunner) {
      this.sagaRunner = sagaRunner;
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
     * PostgresNotificationSubscription#awaitBegun} waits for the record.
     *
     * <p>Optional: without it a subscription begins at the first event. Except one built with
     * {@link #sagaRunner}: when it has no checkpoint and the oldest stored event was recorded more
     * than an hour before this subscription was built, it delivers nothing and stops ({@link
     * PostgresNotificationSubscription#startRefusal()}), because the saga would send its commands
     * for all of history. State one of the two for a new saga.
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
     * Builds the subscription; it does not start it.
     *
     * @return the subscription
     * @throws IllegalArgumentException if a required value is missing or {@code fetchSize} is not
     *     positive, or when two of the settings name one thing: {@code sagaRunner} with {@code
     *     listener}, {@code lease} or {@code leadership}; {@code lease} with {@code leadership}
     * @throws IllegalStateException when {@code sagaRunner} is already bound to a subscription
     *     whose configured parallelism differs from this one's
     */
    public PostgresNotificationSubscription build() {
      refuseTwoSources("PostgresNotificationSubscription.Builder");
      PostgresNotificationSubscription subscription = new PostgresNotificationSubscription(this);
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

  /**
   * Starts the listen loop.
   *
   * <p><b>Start guard.</b> {@code running.compareAndSet(false, true)} alone is not a guard: it
   * succeeds the instant {@code close()} flips the flag — while the previous listen thread may
   * still be inside {@code pollAndDeliver()}, whose delivery close() does not interrupt. Two listen
   * threads would then share one checkpoint: both would read the same {@code lastOffset}, deliver
   * the same batch to the same listener, and save. It would also break this class's own
   * single-thread assumption for the read-poison streak fields, which are plain (non-volatile)
   * precisely because "pollAndDeliver runs solely on the single listen thread". {@code close()} is
   * terminal here, matching {@link org.streamrune.runtime.PollingEventSubscription} and {@code
   * StreamEventSubscription} — and doubly so, because it closes the dedicated LISTEN pool, which no
   * restart could reopen.
   *
   * @throws IllegalStateException if the subscription is already running, has been closed, or its
   *     previous listen thread is still winding down
   */
  @Override
  public void start() {
    if (closed.get()) {
      throw new IllegalStateException("Subscription is closed and cannot be restarted");
    }
    Thread previous = listenerThread;
    if (previous != null && previous.isAlive()) {
      throw new IllegalStateException(
          "Previous listen thread is still running — refusing to start a second listener on the"
              + " same checkpoint");
    }
    if (!running.compareAndSet(false, true)) {
      throw new IllegalStateException("Subscription already running");
    }
    SubscriptionLease.Anchor opened;
    try {
      opened = lease.isGated() ? lease.anchor() : null;
    } catch (IllegalStateException anotherAnchor) {
      running.set(false); // never ran
      throw anotherAnchor;
    }
    anchor = opened;
    // Stored before it runs: a close() called on the thread itself must find the thread it stops.
    Thread t =
        Thread.ofVirtual()
            .name("streamrune-listen-" + subscriptionName.value())
            .unstarted(() -> listenLoop(opened));
    listenerThread = t;
    t.start();
  }

  @Override
  public boolean isRunning() {
    return running.get();
  }

  /**
   * Stops the subscription, waits for the in-flight delivery to finish, then closes the dedicated
   * LISTEN pool.
   *
   * <p><b>Why the join.</b> The interrupt does not stop {@code pollAndDeliver()} at once: the
   * thread may be inside {@code readGlobalStream} / {@code listener.onEvents} / {@code saveOffset}
   * on the SHARED event DataSource, and the delivery and its checkpoint save run with the interrupt
   * held back (on a virtual thread an interrupt fails every blocking socket call made while the
   * flag is set, so the listener's own store writes and the checkpoint save would fail and the page
   * be delivered again). The interrupt reaches the thread once the page is done. Without the join,
   * {@code close()} returned while that drain was still running, so it kept delivering — and saved
   * its checkpoint — after the caller had moved on to closing that shared DataSource. Joining
   * before tearing down the LISTEN pool also means the listen loop is never handed a pool that
   * closed underneath it. Same rationale, same shape as {@code PollingEventSubscription.close()}
   * and {@code PgNotificationListener.close()}.
   *
   * <p>Waits up to {@value #CLOSE_JOIN_TIMEOUT_MS} ms; if the thread is still alive after that a
   * warning is logged and {@code close()} returns anyway, but the subscription stays permanently
   * non-restartable so a {@link #start()} cannot put a second listener on the checkpoint next to
   * the stuck one. Calling {@code close()} from the listener itself only signals — joining the
   * current thread would deadlock. A subscription built with {@link Builder#sagaRunner} releases
   * its bind as the last step, so the runner counts only open subscriptions ({@link
   * SagaRunner#boundSubscriptionNames()}). Idempotent.
   */
  @Override
  public void close() {
    try {
      closeAndAwaitThread();
    } finally {
      SagaRunner<?> runner = boundSagaRunner.getAndSet(null);
      if (runner != null) {
        runner.releaseSubscription(subscriptionName);
      }
    }
  }

  private void closeAndAwaitThread() {
    closed.set(true);
    running.set(false);
    Thread t = listenerThread;
    if (t != null) {
      interruptListenThread(t);
      if (t != Thread.currentThread()) {
        try {
          t.join(CLOSE_JOIN_TIMEOUT_MS);
          if (t.isAlive()) {
            log.warn(
                lease.isGated()
                    ? "Subscription '{}' listen thread did not stop within {} ms after close() —"
                        + " the in-flight batch is still processing and may save its offset after"
                        + " this call, or the thread is still resigning the subscription's lease"
                        + " (a leadership database that does not answer)"
                    : "Subscription '{}' listen thread did not stop within {} ms after close() —"
                        + " the in-flight batch is still processing and may save its offset after"
                        + " this call",
                subscriptionName.value(),
                CLOSE_JOIN_TIMEOUT_MS);
          }
        } catch (InterruptedException _) {
          Thread.currentThread().interrupt();
        }
      }
    }
    // The listen thread closed its anchor when it left; this closes it when the join ended first.
    // Called from the listener on the listen thread itself, the anchor is left to that thread's
    // exit, after the page in flight is saved.
    SubscriptionLease.Anchor current = anchor;
    if (current != null && t != Thread.currentThread()) {
      current.close();
    }
    if (listenDataSource instanceof AutoCloseable closeable) {
      try {
        closeable.close();
      } catch (Exception e) {
        log.warn(
            "Subscription '{}' could not close its LISTEN DataSource", subscriptionName.value(), e);
      }
    }
  }

  private void listenLoop(SubscriptionLease.Anchor opened) {
    try {
      listenUntilStopped();
    } finally {
      // After the page in flight: pollAndDeliver runs on this thread only. On a virtual thread the
      // interrupt of a close() fails the resign's statement, also one that arrives during the
      // resign of a thread that ended by itself.
      if (opened != null) {
        withInterruptHeldBack(opened::close);
      }
    }
  }

  private void listenUntilStopped() {
    try {
      while (running.get()) {
        try (Connection conn = listenDataSource.getConnection()) {
          connected.set(true);
          probe.connected();
          try (var stmt = conn.createStatement()) {
            stmt.execute("LISTEN " + CHANNEL);
          }
          if (!conn.getAutoCommit()) {
            // LISTEN takes effect at commit. On an autoCommit=false connection the statement
            // above opened a transaction that nothing else in this loop would end, so the backend
            // would never register the channel.
            conn.commit();
          }

          // Catch-up poll: events appended before start() or while the connection was down
          // produced NOTIFYs this subscription never saw, so it polls now that LISTEN is active —
          // unless a failed page's backoff is still running, whose retry serves them.
          long nextPollDueAt = System.nanoTime();

          while (running.get()) {
            try {
              // Periodic poll fallback. pg_notify is best-effort — a dropped, failed,
              // or coalesced NOTIFY would otherwise never be recovered because there is no other
              // trigger. Poll on the configured interval even when no notification was observed
              // (mirrors HybridEventSubscription's polling path), so a lost NOTIFY is always
              // caught up. During the backoff after a failed poll neither a notification nor the
              // fallback polls: the notification stays recorded, and the retry at the end of the
              // backoff reads to the head of the stream.
              long now = System.nanoTime();
              boolean backingOff = failedPolls > 0 && now - retryAtNanos < 0;
              if (!backingOff && (notified.get() || now - nextPollDueAt >= 0)) {
                notified.set(false);
                nextPollDueAt = pollAndPace();
              } else if (backingOff) {
                nextPollDueAt = retryAtNanos;
              }
              if (!running.get()) {
                break;
              }
              // getNotifications blocks for timeoutMs milliseconds, returns null on timeout. It
              // waits at most until the next poll is due, so a retry is not late.
              var notifications =
                  conn.unwrap(org.postgresql.PGConnection.class)
                      .getNotifications(waitMillisUntil(nextPollDueAt));
              if (notifications != null && notifications.length > 0) {
                probe.heard();
                notified.set(true);
              } else {
                // A connection whose server vanished without closing it never fails the wait
                // above; only a probe that has to be answered can expose it.
                probe.probeIfQuiet(conn);
              }
            } catch (SQLException e) {
              // Connection lost — reconnect
              connected.set(false);
              log.warn(
                  "Subscription '{}' lost its LISTEN connection; reconnecting",
                  subscriptionName.value(),
                  e);
              break;
            }
          }
        } catch (SQLException | RuntimeException e) {
          // RuntimeException is joined to the SQLException retry. pollAndDeliver()
          // catches its own Exceptions, so a RuntimeException normally surfaces here from the
          // connect phase — the LISTEN pool's lazy initialisation or the driver (Hikari raises
          // PoolInitializationException for a non-SQL cause; a DataSource wrapper can raise
          // anything) — but this catch also takes anything else that escapes the LISTEN loop
          // (the driver while waiting for notifications, closing the connection after a loss).
          // A RuntimeException must not escape this catch: it would kill the listen thread
          // silently, with `running` still true. A pool that cannot start is as transient as a
          // connection that cannot be established: log and retry, exactly like the SQLException
          // path.
          if (running.get()) {
            log.warn(
                "Subscription '{}' failed to establish LISTEN connection, or its LISTEN loop"
                    + " failed; retrying in 1000 ms",
                subscriptionName.value(),
                e);
            sleep(1000);
          }
        }
      }
    } catch (Throwable t) {
      // Error exemption (thread top): report the failure, then the thread ends.
      // Everything above retries RuntimeException/SQLException, so
      // what reaches here is a java.lang.Error — AssertionError, NoClassDefFoundError/LinkageError
      // from a missing optional dependency, StackOverflowError on pathological data,
      // OutOfMemoryError — thrown by the listener, the store or the offset store inside
      // pollAndDeliver() (whose catch is Exception-only, on purpose: an Error is not retryable).
      // Uncaught, it killed this virtual listen thread while `running` stayed true, so
      // isRunning() lied forever: the owning ContinuousProjectionRunner's !isRunning() halt check
      // never fired, the read model silently froze and health stayed UP. Mirror
      // PollingEventSubscription.runPollLoop: STOP terminally and report — flip `running` FIRST so
      // the truthful state does not depend on the log call succeeding (an OutOfMemoryError may
      // fail it), then log with the subscription name; the owning runner observes
      // isRunning()==false and surfaces a terminal ERROR (health DOWN). Deliberately not rethrown:
      // stop-and-report is the intended handling, and the log line preserves the error.
      running.set(false);
      connected.set(false);
      log.error(
          "Subscription '{}' listen thread terminated on an unrecoverable error — stopping it"
              + " terminally; the owning projection runner will observe isRunning()==false and"
              + " surface a terminal ERROR (health DOWN)",
          subscriptionName.value(),
          t);
    }
  }

  /**
   * Polls once and paces the next poll: after a poll that succeeded, the fallback interval; after a
   * failed one, the end of its backoff, which grows with the failures in a row.
   *
   * @return when the next poll is due ({@link System#nanoTime()})
   */
  private long pollAndPace() {
    Exception failure = pollAndDeliver();
    long now = System.nanoTime();
    if (!running.get()) {
      // Stopped: by close(), or terminally by the read-poison bound, which logged its own ERROR.
      if (failure != null) {
        log.debug(
            "Subscription '{}' stopped while a poll failed", subscriptionName.value(), failure);
      }
      return now;
    }
    if (failure == null) {
      if (failedPolls > 0) {
        log.info(
            "Subscription '{}' recovered after {} failed poll(s) in a row",
            subscriptionName.value(),
            failedPolls);
      }
      failedPolls = 0;
      return now + pollFallbackNanos();
    }
    failedPolls++;
    Duration backoff = failureBackoff(config.pollingInterval(), failedPolls);
    retryAtNanos = now + TimeUnit.NANOSECONDS.convert(backoff);
    log.error(
        "Subscription '{}' failed to poll/deliver events ({} failed poll(s) in a row); retrying"
            + " from its checkpoint in {} ms",
        subscriptionName.value(),
        failedPolls,
        backoff.toMillis(),
        failure);
    return retryAtNanos;
  }

  /**
   * The backoff after {@code failures} polls that failed in a row: {@code interval} (at least 10
   * ms) doubled per failure after the first, at most {@link #MAX_FAILURE_BACKOFF} (or {@code
   * interval}, when that is longer), and spread between half and all of that by jitter so that
   * replicas do not retry in step.
   */
  static Duration failureBackoff(Duration interval, int failures) {
    long initial = Math.max(MIN_INITIAL_BACKOFF_MS, TimeUnit.MILLISECONDS.convert(interval));
    long max = Math.max(initial, MAX_FAILURE_BACKOFF.toMillis());
    long exponential = initial << Math.min(failures - 1, 32);
    long capped = exponential <= 0 ? max : Math.min(exponential, max);
    long half = capped / 2;
    return Duration.ofMillis(half + ThreadLocalRandom.current().nextLong(capped - half + 1));
  }

  /** The wait for notifications until {@code dueAt}, between 1 ms and the longest wait. */
  private static int waitMillisUntil(long dueAt) {
    long left = TimeUnit.NANOSECONDS.toMillis(dueAt - System.nanoTime());
    return (int) Math.clamp(left, 1L, MAX_NOTIFICATION_WAIT_MS);
  }

  /**
   * Drains to the head of the stream.
   *
   * @return the failure of a read or a delivery, or {@code null} when the poll succeeded, read
   *     nothing as a standby, or ended because the subscription stopped
   */
  private Exception pollAndDeliver() {
    SubscriptionLease.Anchor current = anchor;
    try {
      start.decideBeforeLease();
    } catch (SubscriptionStartRefusedException refused) {
      return stopRefused(refused);
    } catch (RuntimeException failed) {
      return failed; // nothing is delivered before the start is recorded
    }
    if (lease.isGated() && (current == null || !current.lead(config.pollingInterval()))) {
      return null; // a standby reads no checkpoint, no event, saves nothing
    }
    ProjectionName name = ProjectionName.of(subscriptionName.value());
    try {
      if (start.decideUnderLease() && current != null && !current.stillLeads()) {
        return null; // the lease left during the decision: the next leader reads
      }
      // DRAIN to the head, not a single page. A single append fires at most one
      // pg_notify regardless of how many events it wrote (and NOTIFYs coalesce), so reading only
      // one fetchSize page per wake-up strands every event beyond the first page until some LATER
      // append happens to notify again — which may never come. Loop until a read genuinely returns
      // nothing: each page advances the offset, so re-reading from beyond it either yields the next
      // page (a >fetchSize burst) or, when the contiguity guard truncated at a permanent hole, the
      // events past the hole — draining the whole backlog on this one wake-up. The uncommitted
      // in-flight tail append never appears, so the loop terminates instead of spinning.
      while (running.get()) {
        GlobalOffset lastOffset = offsetStore.getLastOffset(name);
        List<EventEnvelope> events;
        try {
          events = EventPages.copyForAPollLoop(eventStore.readGlobalStream(lastOffset, fetchSize));
        } catch (RuntimeException readError) {
          if (closed.get()) {
            // close() interrupted the read; nothing was delivered from it.
            log.debug(
                "Subscription '{}' read ended by close()", subscriptionName.value(), readError);
            return null;
          }
          // Only the READ is a read-poison candidate. A listener/delivery failure below
          // is a processing failure the owning runner's error strategy handles, never bounded here.
          if (recordReadFailure(lastOffset, readError)) {
            return null; // stopped terminally; the error is already logged with its remedy
          }
          throw readError;
        }
        // A successful read clears any read-poison streak.
        resetReadPoison();
        if (events.isEmpty() || !running.get()) {
          break; // the head, or closed during the read: the page is read again from here
        }
        deliver(name, events);
        if (current != null && !current.stillLeads()) {
          break; // the lease left during the page: that page is done, no further one
        }
      }
      return null;
    } catch (SubscriptionStartRefusedException refused) {
      return stopRefused(refused);
    } catch (Exception e) {
      // Don't let delivery errors stop the listener loop — but never swallow them: the caller
      // logs the failure and retries from the last saved offset after its backoff.
      return e;
    }
  }

  /** Ends this subscription: where it starts is not known, and nothing was delivered. */
  private Exception stopRefused(SubscriptionStartRefusedException refused) {
    startRefusal.set(refused);
    running.set(false);
    log.error("{} The subscription has stopped", refused.getMessage(), refused);
    return null;
  }

  /**
   * Waits until the start of this subscription is recorded, by this instance or another one that
   * runs it. {@link #start()} returns before that: an event appended in between may lie at or
   * before the head a subscription built with {@link StartPosition#HEAD} begins at, and is then not
   * delivered. Every event appended after an answer that {@link AwaitedStart#orElseThrow()} passes
   * is delivered. The start is decided once the LISTEN connection stands.
   *
   * @param timeout how long to wait at most; zero looks once
   * @return {@link AwaitedStart.Status#BEGUN} with the global offset it began after, or why there
   *     is none
   */
  public AwaitedStart awaitBegun(Duration timeout) {
    return start.awaitBegun(timeout, () -> closed.get() || startRefusal.get() != null);
  }

  /**
   * Why this subscription ended itself before its first event: it has no start position and needs
   * one, or {@link StartPosition#HEAD} cannot be recorded. Empty when it did not.
   *
   * @return the reason the subscription ended before its first event, or empty if it did not
   */
  public Optional<SubscriptionStartRefusedException> startRefusal() {
    return Optional.ofNullable(startRefusal.get());
  }

  /**
   * Delivers one page and saves its checkpoint with close()'s interrupt held back: on a virtual
   * thread an interrupt fails every blocking socket call made while the flag is set, so the
   * listener's own store writes (a projection runner commits its batch here) and the checkpoint
   * save would fail and the page be delivered again. The interrupt is delivered when the page is
   * done; close() waits for it. Reads stay interruptible.
   */
  private void deliver(ProjectionName name, List<EventEnvelope> events) {
    withInterruptHeldBack(
        () -> {
          listener.onEvents(events);
          offsetStore.saveOffset(name, events.getLast().globalOffset());
        });
  }

  /**
   * Runs {@code writes} on the listen thread; an interrupt before or during it follows after it.
   */
  private void withInterruptHeldBack(Runnable writes) {
    boolean interrupted;
    interruptLock.lock();
    try {
      holdingInterruptBack = true;
      interrupted = Thread.interrupted();
    } finally {
      interruptLock.unlock();
    }
    try {
      writes.run();
    } finally {
      interruptLock.lock();
      try {
        holdingInterruptBack = false;
        if (interrupted || stopRequested) {
          Thread.currentThread().interrupt();
        }
      } finally {
        interruptLock.unlock();
      }
    }
  }

  /** Interrupts the listen thread now, or, while it delivers a page or resigns, when that ends. */
  private void interruptListenThread(Thread t) {
    interruptLock.lock();
    try {
      stopRequested = true;
      if (!holdingInterruptBack) {
        t.interrupt();
      }
    } finally {
      interruptLock.unlock();
    }
  }

  /**
   * Records one failed READ against the read-poison bound. Returns {@code true} when the bound is
   * exhausted and this subscription has been stopped terminally (so the caller must return rather
   * than rethrow), {@code false} when the failure is transient, under the bound, or the bound is
   * disabled — in which case the previous unbounded-retry behaviour applies and the next NOTIFY /
   * fallback tick re-attempts from the same checkpoint.
   *
   * <p>The streak is keyed on the CHECKPOINT: a poison event is only proven poison when the same
   * offset fails deterministically over and over. Any checkpoint movement, and any read that is not
   * provably deterministic ({@link ReadPoisonClassifier}), resets it — so a DB outage never
   * permanently kills the subscription.
   */
  private boolean recordReadFailure(GlobalOffset checkpoint, RuntimeException readError) {
    var poison = readPoisonStreak.record(subscriptionName.value(), checkpoint, readError);
    if (poison == null) {
      return false;
    }
    readPoison.set(poison);
    // Stop the LISTEN loop. isRunning() reports false, which is what the owning
    // ContinuousProjectionRunner polls for; it then reads readPoisonError() and HALTs the
    // projection with a terminal ERROR and health DOWN instead of leaving it frozen and UP.
    running.set(false);
    log.error(
        "Subscription '{}' stopping terminally: a read/deserialization poison failed"
            + " deterministically {} time(s) at checkpoint {} and can never be read on retry",
        subscriptionName.value(),
        readPoisonStreak.failures(),
        checkpoint.value(),
        poison);
    return true;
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
   * Call this method after new events are appended to the event store. This triggers an immediate
   * poll and delivery for this subscription without waiting for a PostgreSQL notification.
   *
   * <p>Usage: call from {@link org.streamrune.core.EventStore} wrapper or from the append path.
   */
  public void notifyNewEvents() {
    notified.set(true);
  }

  /**
   * Interval between periodic fallback polls, in nanoseconds, taken from {@link
   * SubscriptionConfig#pollingInterval()}. The fallback covers a lost/coalesced NOTIFY; a real
   * NOTIFY still delivers immediately, so this only bounds the worst-case catch-up latency.
   */
  private long pollFallbackNanos() {
    return TimeUnit.NANOSECONDS.convert(config.pollingInterval());
  }

  private void sleep(long ms) {
    try {
      Thread.sleep(ms);
    } catch (InterruptedException _) {
      Thread.currentThread().interrupt();
    }
  }

  /**
   * Creates a dedicated single-connection DataSource for LISTEN. This is separate from the main
   * connection pool because LISTEN requires a long-lived, dedicated connection. The pool makes no
   * connection of its own on construction: the listen loop that borrows from it owns the first
   * connect and every reconnect, so a server that is unreachable at that moment is a retried
   * failure there, not a failed construction here.
   *
   * <p>For a HikariCP {@code dataSource} the LISTEN pool inherits its JDBC URL and driver class —
   * or, for a pool configured by data source class, its {@code dataSourceClassName}; for one
   * configured over a {@code DataSource} instance or a JNDI name, that instance or name — its
   * credentials and its driver properties ({@code dataSourceProperties}: TLS settings, application
   * name, timeouts), so the LISTEN connection reaches the database the way every other connection
   * does. The pool reads them once, here. It also sets the driver property {@code
   * tcpKeepAlive=true}, unless the main pool sets {@code tcpKeepAlive} itself, so the operating
   * system probes the peer of a connection that is idle most of the time.
   *
   * <p>A {@code DataSource} instance the main pool is configured over, or finds under its JNDI
   * name, is only read: no setting of it changes. A {@code PGSimpleDataSource} connects through a
   * copy of its settings, with {@code tcpKeepAlive} on when it was configured with its property
   * setters and they left it unset; one configured with {@code setUrl} keeps its own value, off by
   * default. Any other instance makes the connection itself, with the keepalive it was configured
   * with. When it is a pool, the LISTEN connection is one of that pool's, held for as long as the
   * subscription runs, with a {@code WARN}. Fast detection of a peer that vanished does not depend
   * on it: the listen loop probes the connection itself.
   *
   * <p>Any other {@code dataSource} must expose {@code getJdbcUrl()}, {@code getUrl()} or {@code
   * getURL()}; its {@code getUsername()} / {@code getUser()} and {@code getPassword()} are read
   * when present. Agroal on Quarkus and DataSource proxies expose none of the URL getters, so this
   * method refuses them: build the LISTEN DataSource yourself and pass it to {@link
   * Builder#listenDataSource(DataSource)}.
   *
   * <p>A subscription built with the returned DataSource closes it with itself. The pool behind it
   * is HikariCP's; {@code unwrap(HikariDataSource.class)} reaches it.
   *
   * @param dataSource the original DataSource (the source of the JDBC URL)
   * @return a dedicated pool of one connection for LISTEN
   * @throws IllegalArgumentException if no JDBC URL can be read off {@code dataSource}
   */
  public static ListenDataSource createListenDataSource(DataSource dataSource) {
    return new PooledListenDataSource(createListenPool(dataSource));
  }

  /**
   * The HikariCP pool behind {@link #createListenDataSource(DataSource)}; {@link
   * PgNotificationListener} closes it itself, and the tests of this package read its settings.
   */
  static HikariDataSource createListenPool(DataSource dataSource) {
    return createListenPool(dataSource, null, "streamrune-listen");
  }

  /**
   * The pool of {@link #createListenPool(DataSource)} under {@code poolName}, whose sessions carry
   * {@code applicationName} when it is not {@code null} and the pool connects through the
   * PostgreSQL driver: appended to the application name the application sets ({@link
   * #listenApplicationName}), so that {@code pg_stat_activity} tells the LISTEN session from the
   * application's.
   */
  static HikariDataSource createListenPool(
      DataSource dataSource, String applicationName, String poolName) {
    String jdbcUrl;
    String dataSourceClassName = null;
    DataSource underlying = null;
    String driverClassName = null;
    String username = null;
    String password = null;
    var driverProperties = new Properties();

    if (dataSource instanceof HikariDataSource hds) {
      jdbcUrl = hds.getJdbcUrl();
      if (jdbcUrl == null) {
        dataSourceClassName = hds.getDataSourceClassName();
      }
      if (jdbcUrl == null && dataSourceClassName == null) {
        // A pool configured over a DataSource instance or a JNDI name: the pool of one connects
        // through the same one, as the application's connections do, and changes nothing on it.
        underlying = hds.getDataSource();
        if (underlying == null && hds.getDataSourceJNDI() != null) {
          underlying = lookUp(hds.getDataSourceJNDI());
        }
      }
      driverClassName = jdbcUrl == null ? null : hds.getDriverClassName();
      username = hds.getUsername();
      password = hds.getPassword();
      driverProperties.putAll(hds.getDataSourceProperties());
    } else {
      jdbcUrl = firstString(dataSource, "getJdbcUrl", "getUrl", "getURL");
      if (jdbcUrl == null) {
        throw new IllegalArgumentException(
            "Cannot derive a JDBC URL from "
                + dataSource.getClass().getName()
                + " to open the dedicated LISTEN connection: it is not a HikariDataSource and"
                + " exposes no getJdbcUrl()/getUrl()/getURL() (Agroal on Quarkus and DataSource"
                + " proxies do not). Build a LISTEN DataSource from the same settings and pass it"
                + " to PostgresNotificationSubscription.Builder.listenDataSource(DataSource).");
      }
      // Credentials may also be embedded in the JDBC URL or supplied by the driver.
      username = firstString(dataSource, "getUsername", "getUser");
      password = firstString(dataSource, "getPassword");
    }

    var config = new HikariConfig();
    config.setJdbcUrl(jdbcUrl);
    if (dataSourceClassName != null) {
      config.setDataSourceClassName(dataSourceClassName);
    }
    if (driverClassName != null) {
      config.setDriverClassName(driverClassName);
    }
    if (underlying != null) {
      config.setDataSource(BorrowedDataSource.underAListenPool(underlying, applicationName));
    }
    config.setDataSourceProperties(driverProperties);
    // The PostgreSQL driver understands tcpKeepAlive; another data source class may have no such
    // property and would reject it.
    boolean viaPostgresDriver =
        jdbcUrl != null
            || (dataSourceClassName != null && dataSourceClassName.startsWith("org.postgresql."));
    if (viaPostgresDriver && !driverProperties.containsKey("tcpKeepAlive")) {
      config.addDataSourceProperty("tcpKeepAlive", "true");
    }
    if (viaPostgresDriver && applicationName != null) {
      String own = driverProperties.getProperty("ApplicationName");
      if (own == null && jdbcUrl != null) {
        own = urlParameter(jdbcUrl, "ApplicationName");
      }
      String name = listenApplicationName(own, applicationName);
      config.addDataSourceProperty("ApplicationName", name);
      if (jdbcUrl != null && jdbcUrl.startsWith("jdbc:postgresql:")) {
        // A parameter of the URL wins over a driver property, and a PGSimpleDataSource writes its
        // every setting, the application name included, into the URL it reports.
        config.setJdbcUrl(withUrlParameter(jdbcUrl, "ApplicationName", name));
      }
    }
    if (username != null) {
      config.setUsername(username);
    }
    if (password != null) {
      config.setPassword(password);
    }
    config.setMaximumPoolSize(1);
    // The listener's request is the only thing that connects: a pool that kept one idle connection
    // would connect on its own, behind the listener's back and before anything listens.
    config.setMinimumIdle(0);
    config.setPoolName(poolName);
    config.setConnectionTimeout(5000);
    config.setIdleTimeout(0); // Never idle-close the LISTEN connection
    config.setMaxLifetime(0); // Never recycle the LISTEN connection
    // The first connection is made by the listen loop, not here. With the default the pool
    // constructor connects once and throws on failure, so a transient connect failure while the
    // pool is being created ended the push path for good, while the loop's reconnect-with-backoff
    // handles the very same failure a moment later.
    config.setInitializationFailTimeout(-1);
    return new HikariDataSource(config);
  }

  /** The application name the PostgreSQL driver gives a session that sets none. */
  private static final String DRIVER_APPLICATION_NAME = "PostgreSQL JDBC Driver";

  /** The bytes PostgreSQL keeps of an application name. */
  private static final int MAX_APPLICATION_NAME_BYTES = 63;

  /**
   * The application name of a LISTEN session: {@code suffix}, after {@code own}, the application's
   * name for its sessions, when it sets one. {@code own} is cut so that PostgreSQL, which keeps 63
   * bytes, keeps the suffix; a character that is not printable ASCII counts four bytes for each of
   * its own, the escape PostgreSQL stores in its place.
   */
  static String listenApplicationName(String own, String suffix) {
    if (own == null || own.isBlank() || own.equals(DRIVER_APPLICATION_NAME)) {
      return suffix;
    }
    int room = MAX_APPLICATION_NAME_BYTES - suffix.length() - 1;
    int end = 0;
    while (end < own.length()) {
      int codePoint = own.codePointAt(end);
      room -=
          codePoint >= 0x20 && codePoint <= 0x7e
              ? 1
              : 4 * Character.toString(codePoint).getBytes(StandardCharsets.UTF_8).length;
      if (room < 0) {
        break;
      }
      end += Character.charCount(codePoint);
    }
    return end == 0 ? suffix : own.substring(0, end) + "-" + suffix;
  }

  /** The {@code DataSource} the application's HikariCP pool found under {@code jndiName}. */
  private static DataSource lookUp(String jndiName) {
    try {
      return (DataSource) new InitialContext().lookup(jndiName);
    } catch (NamingException | ClassCastException e) {
      throw new IllegalStateException(
          "Cannot open the dedicated LISTEN connection: no DataSource under the JNDI name "
              + jndiName,
          e);
    }
  }

  /** The decoded value of the query parameter {@code name} of {@code url}, or null. */
  static String urlParameter(String url, String name) {
    int query = url.indexOf('?');
    if (query < 0) {
      return null;
    }
    for (String pair : url.substring(query + 1).split("&")) {
      int eq = pair.indexOf('=');
      if (eq > 0 && pair.substring(0, eq).equals(name)) {
        return URLDecoder.decode(pair.substring(eq + 1), StandardCharsets.UTF_8);
      }
    }
    return null;
  }

  /** {@code url} with the query parameter {@code name} set to {@code value}, replacing its own. */
  static String withUrlParameter(String url, String name, String value) {
    String encoded = name + "=" + URLEncoder.encode(value, StandardCharsets.UTF_8);
    int query = url.indexOf('?');
    if (query < 0) {
      return url + "?" + encoded;
    }
    var kept = new ArrayList<String>();
    for (String pair : url.substring(query + 1).split("&")) {
      if (!pair.isEmpty() && !pair.startsWith(name + "=")) {
        kept.add(pair);
      }
    }
    kept.add(encoded);
    return url.substring(0, query + 1) + String.join("&", kept);
  }

  /** The first non-null String returned by a public no-arg getter of {@code ds}, or null. */
  private static String firstString(DataSource ds, String... getters) {
    for (String getter : getters) {
      try {
        Object value = ds.getClass().getMethod(getter).invoke(ds);
        if (value instanceof String text) {
          return text;
        }
      } catch (ReflectiveOperationException | RuntimeException _) {
        // No such getter on this DataSource; try the next one.
      }
    }
    return null;
  }
}
