package org.streamrune.postgres;

import java.time.Duration;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.UnaryOperator;
import javax.sql.DataSource;
import org.streamrune.core.EventStore;
import org.streamrune.core.StreamRuneMetrics;
import org.streamrune.core.projection.OffsetStore;
import org.streamrune.core.subscription.EventListener;
import org.streamrune.core.subscription.LeaseRole;
import org.streamrune.core.subscription.StartPosition;
import org.streamrune.core.subscription.SubscriptionConfig;
import org.streamrune.core.subscription.SubscriptionLeadership;
import org.streamrune.core.subscription.SubscriptionLifecycle;
import org.streamrune.core.subscription.SubscriptionLifecycleState;
import org.streamrune.core.tracing.StreamRuneTracing;
import org.streamrune.core.tracing.TracingArea;
import org.streamrune.core.types.SubscriptionName;
import org.streamrune.runtime.AwaitedStart;
import org.streamrune.runtime.GuardedTracing;
import org.streamrune.runtime.HealthTrackingEventListener;
import org.streamrune.runtime.LeaseRoleAware;
import org.streamrune.runtime.PollingEventSubscription;
import org.streamrune.runtime.ProjectionReadPoisonException;
import org.streamrune.runtime.PushHealthAware;
import org.streamrune.runtime.ReadFailureAware;
import org.streamrune.runtime.ReadPoisonAware;
import org.streamrune.runtime.SagaRunner;
import org.streamrune.runtime.SubscriptionHealthContributor;
import org.streamrune.runtime.SubscriptionLease;
import org.streamrune.runtime.SubscriptionSources;
import org.streamrune.runtime.SubscriptionStart;
import org.streamrune.runtime.SubscriptionStartRefusedException;
import org.streamrune.runtime.TracingEventListener;

/**
 * Hybrid event subscription combining PostgreSQL LISTEN/NOTIFY for low-latency push with periodic
 * polling for guaranteed delivery.
 *
 * <p>Architecture:
 *
 * <ol>
 *   <li>PgNotificationListener receives NOTIFY → wakes the polling thread from its idle wait
 *   <li>Periodic polling on that virtual thread catches missed notifications
 *   <li>The polling thread alone reads, delivers and saves the checkpoint
 * </ol>
 *
 * <p>A notification ends the idle wait of the polling thread and nothing else, as the append signal
 * of {@link PollingEventSubscription} does: the LISTEN thread never runs the listener, and a page
 * that failed is tried again after the polling thread's backoff, however many notifications arrive
 * meanwhile. A notification that arrives during the backoff is not lost: the retry that ends the
 * backoff reads to the head of the stream, the notified events included. A subscription that is
 * paused, closed or standing by for its lease is not woken.
 *
 * <p>A read of the event stream that fails is retried by the polling thread with the same backoff,
 * and counted as errors of the subscription's health entry until a read succeeds ({@link
 * ReadFailureAware}): see {@link PollingEventSubscription}.
 *
 * <p>Implements {@link SubscriptionLifecycle}: {@link #pause()} suspends both polling and
 * notification-triggered polls. {@link #resume()} restores delivery from the position at which
 * delivery was paused.
 *
 * <p>Lifecycle state is delegated entirely to the internal {@link PollingEventSubscription}.
 *
 * <p>Offset durability: the subscription name is the key under which the delivery position is
 * checkpointed in the {@link OffsetStore}. It must be stable across restarts — a subscription
 * restarted with the same name resumes after the last checkpointed offset. Changing the name
 * re-delivers the full event history under the new key and leaves the old checkpoint row behind.
 *
 * @deprecated use {@link PollingEventSubscription} with the application's {@link
 *     PostgresAppendSignal} ({@link PollingEventSubscription.Builder#appendSignal}): one {@code
 *     LISTEN} connection then wakes every subscription, where each instance of this class holds one
 *     of its own.
 */
@Deprecated(since = "1.1.0")
public final class HybridEventSubscription
    implements SubscriptionLifecycle,
        ReadPoisonAware,
        PushHealthAware,
        LeaseRoleAware,
        ReadFailureAware {

  private final SubscriptionName subscriptionName;
  private final PollingEventSubscription pollingSubscription;
  private final PgNotificationListener notificationListener;

  /** The notifications, as the append signal the polling subscription's idle wait ends on. */
  private final NotificationSignal notifications = new NotificationSignal();

  /** A handed {@link ListenDataSource} that no listener holds, closed with this subscription. */
  private final ListenDataSource unusedListenDataSource;

  // The contributor this subscription registers itself with on start() and leaves on close(); NOOP
  // registers nothing. The Hybrid registers itself, not the polling subscription inside it, so the
  // contributor reads the push-path health from the Hybrid.
  private final SubscriptionHealthContributor healthContributor;

  /** The runner of {@link Builder#sagaRunner}, until close() releases its bind; else null. */
  private final AtomicReference<SagaRunner<?>> boundSagaRunner = new AtomicReference<>();

  private HybridEventSubscription(Builder builder) {
    DataSource dataSource = builder.dataSource;
    EventStore eventStore = builder.eventStore;
    OffsetStore offsetStore = builder.offsetStore;
    EventListener listener =
        builder.sagaRunner != null ? builder.sagaRunner.asEventListener() : builder.listener;
    SubscriptionConfig config = builder.config;
    StreamRuneMetrics metrics = builder.metrics;
    SubscriptionLease lease = builder.resolvedLease();
    StreamRuneTracing tracing = GuardedTracing.of(builder.tracing, metrics);

    // The name is never null here: build() refuses a missing one first.
    if (dataSource == null) {
      throw new IllegalArgumentException("dataSource is required");
    }
    if (eventStore == null) {
      throw new IllegalArgumentException("eventStore is required");
    }
    if (offsetStore == null) {
      throw new IllegalArgumentException("offsetStore is required");
    }
    if (listener == null) {
      throw new IllegalArgumentException("listener is required");
    }
    if (config == null) {
      throw new IllegalArgumentException("config is required");
    }
    Objects.requireNonNull(metrics, "metrics is required");

    this.subscriptionName = builder.subscriptionName;
    this.healthContributor =
        Objects.requireNonNull(builder.healthContributor, "healthContributor is required");
    PollingEventSubscription.Builder polling =
        PollingEventSubscription.builder()
            .subscriptionName(this.subscriptionName)
            .eventStore(eventStore)
            .offsetStore(offsetStore)
            // The inner subscription has no contributor of its own (this one registers itself), so
            // the failures and successes of its pages are recorded through the listener here.
            .listener(
                HealthTrackingEventListener.tracking(
                    listener, this.healthContributor, this.subscriptionName))
            .config(config)
            .fetchSize(builder.fetchSize)
            // Thread the live read-poison bound into the delivery-owning polling
            // subscription so a live read-poison stops it terminally (surfaced via
            // readPoisonError()) instead of the resilient poll loop retrying an unreadable event
            // forever.
            .readPoisonBound(builder.readPoisonBound)
            .lease(lease)
            .tracing(tracing)
            // A notification only ends the idle wait of the polling thread, never its failure
            // backoff: the one thread that reads paces a failing page for both paths.
            .appendSignal(notifications)
            .startMustBeStated(
                builder.sagaRunner != null || SubscriptionStart.isSagaListener(builder.listener));
    if (builder.startAt != null) {
      polling.startAt(builder.startAt);
    }
    this.pollingSubscription = polling.build();

    // Honor SubscriptionConfig.listenNotifyEnabled(). When LISTEN/NOTIFY is disabled
    // (SubscriptionConfig.pollingOnly(...), the documented PgBouncer/transaction-pooler mitigation)
    // do NOT build the PgNotificationListener at all — otherwise it thrashes its unbounded
    // reconnect loop against a pooler that cannot hold a stable LISTEN session, creating a
    // dedicated single-connection pool and spamming WARN logs + the reconnect meter while the
    // operator believes push is off. A null listener means pure polling; delivery is unaffected.
    this.notificationListener =
        config.listenNotifyEnabled()
            ? builder
                .listenerTuning
                .apply(
                    PgNotificationListener.builder()
                        .dataSource(dataSource)
                        .onNotification(this::onNotificationReceived)
                        // Default UNBOUNDED_RECONNECTS: the push path reconnects forever so a
                        // transient PG failover never permanently kills it. Reconnects emit the
                        // reconnect meter.
                        .metrics(metrics))
                .build()
            : null;
    // A handed ListenDataSource belongs to whoever holds it (see ListenDataSource). With
    // LISTEN/NOTIFY on, that is the listener, which closes it; without a listener this
    // subscription holds it and closes it on close(), so its pool and the connection it keeps do
    // not outlive the subscription.
    this.unusedListenDataSource =
        notificationListener == null && dataSource instanceof ListenDataSource listen
            ? listen
            : null;
  }

  /**
   * The LISTEN/NOTIFY push-path callback: wakes the polling thread, which reads and delivers. It
   * runs on the LISTEN thread and returns at once: it reads nothing and throws nothing, so a page
   * that fails never reaches the listen loop, which would take a callback failure for a lost LISTEN
   * connection. Package-private so a unit test can drive the notify path directly.
   */
  void onNotificationReceived() {
    notifications.signal();
  }

  @Override
  public void start() {
    // State machine is owned by pollingSubscription (CREATED → RUNNING CAS happens inside).
    // A null listener means LISTEN/NOTIFY is disabled (pollingOnly) — start polling
    // only.
    if (notificationListener != null) {
      notificationListener.start();
    }
    // Registered before the polling thread starts: its first page may fail at once, and a failure
    // recorded for a name that is not registered yet is dropped. A start of a subscription that
    // already started registers nothing (that would reset its errors) and rolls back nothing.
    boolean registers = state() == SubscriptionLifecycleState.CREATED;
    if (registers) {
      healthContributor.register(subscriptionName, this);
    }
    try {
      pollingSubscription.start();
    } catch (Exception e) {
      if (registers) {
        healthContributor.unregister(subscriptionName);
      }
      if (notificationListener != null) {
        notificationListener.close(); // roll back listener if subscription start fails
      }
      throw e;
    }
  }

  @Override
  public void pause() {
    // Delegates state CAS (RUNNING → PAUSED) to pollingSubscription.
    // Throws IllegalStateException if not RUNNING.
    // A paused polling thread does not wait on the notifications, so none wakes it.
    pollingSubscription.pause();
  }

  @Override
  public void resume() {
    // Delegates state CAS (PAUSED → RUNNING) to pollingSubscription.
    // Throws IllegalStateException if not PAUSED.
    pollingSubscription.resume();
  }

  /** The role of the polling subscription inside: its lease's role. */
  @Override
  public LeaseRole leaseRole() {
    return pollingSubscription.leaseRole();
  }

  @Override
  public SubscriptionLifecycleState state() {
    return pollingSubscription.state();
  }

  @Override
  public boolean isRunning() {
    // Delivery liveness is the polling subscription: polling alone guarantees at-least-once
    // delivery even if the LISTEN/NOTIFY push path is temporarily down (it only reduces latency).
    // Tying this to the listener would tear down a still-delivering subscription on a transient
    // push blip. Use {@link #pushHealthy()} to observe the push path independently.
    return pollingSubscription.isRunning();
  }

  /**
   * Returns {@code true} while the LISTEN/NOTIFY push path is live, exactly when {@link
   * #pushPathStatus()} is {@link PushPathStatus#LIVE}: the listener holds a LISTEN connection, or
   * has been without one for less than its 30 s reconnect grace. The listener reconnects with
   * capped backoff and, by default, never permanently gives up, so a routine reconnect does not
   * flip this; a connection that cannot be re-established within the grace does, until it is.
   * Delivery continues via polling regardless; a {@code false} here means notifications are not
   * lowering delivery latency and warrants attention.
   *
   * @return {@code true} if the LISTEN/NOTIFY push path is live
   */
  public boolean pushHealthy() {
    // With LISTEN/NOTIFY disabled (pollingOnly) there is no push path — report false
    // (not active). This is expected for a pollingOnly subscription, not a fault; delivery runs via
    // polling regardless, so isRunning() (not this) is the delivery-liveness signal.
    return pushPathStatus() == PushPathStatus.LIVE;
  }

  /**
   * {@inheritDoc}
   *
   * <p>The count of the polling subscription inside, which makes every read.
   */
  @Override
  public int consecutiveReadFailures() {
    return pollingSubscription.consecutiveReadFailures();
  }

  /**
   * Waits until the start of this subscription is recorded, by this instance or another one that
   * runs it: {@link PollingEventSubscription#awaitBegun} of the polling subscription inside.
   *
   * @param timeout how long to wait at most; zero looks once
   * @return the answer described there
   */
  public AwaitedStart awaitBegun(Duration timeout) {
    return pollingSubscription.awaitBegun(timeout);
  }

  /**
   * Why this subscription ended itself before its first event: it has no start position and needs
   * one, or {@link StartPosition#HEAD} cannot be recorded. Empty when it did not.
   *
   * @return the reason the subscription ended before its first event, or empty if it did not
   */
  public Optional<SubscriptionStartRefusedException> startRefusal() {
    return pollingSubscription.startRefusal();
  }

  /** The polling subscription inside; for tests, which drive a poll on their own thread. */
  PollingEventSubscription pollingSubscription() {
    return pollingSubscription;
  }

  /** The push-path listener, or {@code null} when LISTEN/NOTIFY is disabled; for tests. */
  PgNotificationListener notificationListener() {
    return notificationListener;
  }

  /**
   * The tri-state {@link PushHealthAware} view {@link
   * org.streamrune.runtime.SubscriptionHealthContributor} folds into subscription health, so a dead
   * push path is finally observable at {@code /health} instead of being invisible to every metric.
   *
   * <p>Distinguishing {@link PushPathStatus#NOT_CONFIGURED} from {@link PushPathStatus#DEAD} is the
   * whole point of the tri-state: {@link #pushHealthy()} collapses both to {@code false}, and
   * reporting a {@code pollingOnly} deployment as degraded forever would train operators to ignore
   * the signal.
   *
   * <p>{@link PushPathStatus#LIVE} means the listener holds a LISTEN connection — one whose server
   * vanished silently is caught by the listener's liveness probe within about 15 s — or has been
   * without one for less than its 30 s reconnect grace (the first connect after {@link #start()}
   * included). {@link PushPathStatus#DEAD} means the listener stopped, or has been without a LISTEN
   * connection for longer than the grace; it keeps reconnecting and the status returns to {@code
   * LIVE} once it has one again.
   */
  @Override
  public PushPathStatus pushPathStatus() {
    if (notificationListener == null) {
      return PushPathStatus.NOT_CONFIGURED;
    }
    return notificationListener.isPushPathLive() ? PushPathStatus.LIVE : PushPathStatus.DEAD;
  }

  /**
   * The terminal read-poison error that stopped delivery, or {@code null} if still running or
   * stopped for another reason. Delegated to the internal {@link PollingEventSubscription} — the
   * delivery-owning path that bounds live read-poison. Read by {@link
   * org.streamrune.runtime.ContinuousProjectionRunner} (via {@link ReadPoisonAware}) after it
   * observes {@code isRunning() == false}, so a Hybrid live read-poison surfaces as the distinct
   * read-poison HALT rather than a generic "subscription died".
   */
  @Override
  public ProjectionReadPoisonException readPoisonError() {
    return pollingSubscription.readPoisonError();
  }

  /**
   * Closes the polling path and the LISTEN path, then unregisters from the health contributor; a
   * subscription built with {@link Builder#sagaRunner} releases its bind as the last step, so the
   * runner counts only open subscriptions ({@link SagaRunner#boundSubscriptionNames()}).
   */
  @Override
  public void close() {
    try {
      pollingSubscription.close();
      // Null when LISTEN/NOTIFY is disabled (pollingOnly): the handed ListenDataSource, if any,
      // has no listener to close it.
      if (notificationListener != null) {
        notificationListener.close();
      }
      if (unusedListenDataSource != null) {
        unusedListenDataSource.close();
      }
    } finally {
      try {
        healthContributor.unregister(subscriptionName);
      } finally {
        SagaRunner<?> runner = boundSagaRunner.getAndSet(null);
        if (runner != null) {
          runner.releaseSubscription(subscriptionName);
        }
      }
    }
  }

  // Builder
  /**
   * Returns a new builder for a subscription.
   *
   * @return a new builder
   */
  public static Builder builder() {
    return new Builder();
  }

  /** Collects the settings of a HybridEventSubscription. */
  public static final class Builder {
    private SubscriptionName subscriptionName;
    private DataSource dataSource;
    private EventStore eventStore;
    private OffsetStore offsetStore;
    private EventListener listener;
    private SubscriptionConfig config = SubscriptionConfig.DEFAULT;
    private int fetchSize = 100;
    private StreamRuneMetrics metrics = StreamRuneMetrics.NOOP;
    private int readPoisonBound = 0; // 0 = unbounded (standalone default)
    private SubscriptionLease lease;
    private SubscriptionLeadership leadership = SubscriptionLeadership.NOOP;
    private SagaRunner<?> sagaRunner;
    private SubscriptionHealthContributor healthContributor = SubscriptionHealthContributor.NOOP;
    private StreamRuneTracing tracing = StreamRuneTracing.NOOP;
    private StartPosition startAt;
    private UnaryOperator<PgNotificationListener.Builder> listenerTuning = UnaryOperator.identity();

    /** Creates a builder with the default settings. */
    public Builder() {}

    /**
     * Sets the stable subscription name (required). The name is the durable offset key in the
     * {@link OffsetStore} — reuse the same name across restarts to resume from the last
     * checkpointed position. Changing the name re-delivers the full event history.
     *
     * @param name the stable subscription name
     * @return this builder
     */
    public Builder subscriptionName(SubscriptionName name) {
      this.subscriptionName = name;
      return this;
    }

    /**
     * Sets the JDBC data source for LISTEN/NOTIFY (required). A {@link ListenDataSource} is closed
     * with the subscription: by its listener, or by the subscription itself when its {@link
     * SubscriptionConfig} disables LISTEN/NOTIFY and no listener is built.
     *
     * @param ds the data source of the subscription
     * @return this builder
     */
    public Builder dataSource(DataSource ds) {
      this.dataSource = ds;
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
     * @param store the offset store that records the checkpoints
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
     * Sets the subscription configuration (default: {@link SubscriptionConfig#DEFAULT}).
     *
     * @param config the subscription configuration
     * @return this builder
     */
    public Builder config(SubscriptionConfig config) {
      this.config = config;
      return this;
    }

    /**
     * Sets the maximum number of events per poll cycle (default: 100).
     *
     * @param size the maximum number of events per read
     * @return this builder
     */
    public Builder fetchSize(int size) {
      this.fetchSize = size;
      return this;
    }

    /**
     * Sets the metrics collector wired into the LISTEN/NOTIFY listener so reconnects emit the
     * reconnect meter. Optional; defaults to {@link StreamRuneMetrics#NOOP}, which records nothing.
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
     * @param bound the read-poison bound, {@code 0} for unbounded
     * @return this builder
     */
    public Builder readPoisonBound(int bound) {
      this.readPoisonBound = bound;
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
     * Registers this subscription with {@code contributor} under its name on {@link #start()} and
     * unregisters it on {@link #close()}, so health reports its state, lag, errors, push path and
     * lease role. Optional; the default {@link SubscriptionHealthContributor#NOOP} registers
     * nothing. The integrations cannot find a subscription the application builds itself.
     *
     * <p>The registration precedes the first poll. The subscription records each page whose
     * listener throws as a delivery error, and clears the errors when a page is delivered, exactly
     * as a {@link HealthTrackingEventListener} around the listener would — it wraps the listener
     * itself, so do not wrap it again: a listener that is already a {@code
     * HealthTrackingEventListener} for this contributor and name is left as it is and counted once,
     * but one wrapped inside another decorator would count twice.
     *
     * @param contributor the contributor that reports the health of this subscription
     * @return this builder
     */
    public Builder healthContributor(SubscriptionHealthContributor contributor) {
      this.healthContributor = Objects.requireNonNull(contributor, "healthContributor is required");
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
     * HybridEventSubscription#awaitBegun} waits for the record.
     *
     * <p>Optional: without it a subscription begins at the first event. Except one built with
     * {@link #sagaRunner}: when it has no checkpoint and the oldest stored event was recorded more
     * than an hour before this subscription was built, it delivers nothing and stops ({@link
     * HybridEventSubscription#startRefusal()}, health {@code DOWN}), because the saga would send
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
     * Applied to the push-path listener's builder before it is built, so tests can shorten its
     * backoff, liveness probe and reconnect grace. Package-private; the default changes nothing.
     */
    Builder listenerTuning(UnaryOperator<PgNotificationListener.Builder> tuning) {
      this.listenerTuning = tuning;
      return this;
    }

    /**
     * Builds the {@link HybridEventSubscription}. Requires {@code subscriptionName}, {@code
     * dataSource}, {@code eventStore}, {@code offsetStore}, and {@code listener} or {@code
     * sagaRunner}. A leased subscription's standby attempts are spaced by the polling interval of
     * {@link #config} even when notifications wake it: keep that fallback interval short.
     *
     * @return the subscription
     * @throws IllegalStateException if {@code subscriptionName} was not set
     * @throws IllegalStateException when {@code sagaRunner} is already bound to a subscription
     *     whose configured parallelism differs from this one's
     * @throws IllegalArgumentException when two of the settings name one thing: {@code sagaRunner}
     *     with {@code listener}, {@code lease} or {@code leadership}; {@code lease} with {@code
     *     leadership}
     */
    public HybridEventSubscription build() {
      if (subscriptionName == null) {
        throw new IllegalStateException(
            "subscriptionName is required: set Builder.subscriptionName(...) to a stable name —"
                + " it is the durable offset key for this subscription");
      }
      refuseTwoSources("HybridEventSubscription.Builder");
      HybridEventSubscription subscription = new HybridEventSubscription(this);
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
