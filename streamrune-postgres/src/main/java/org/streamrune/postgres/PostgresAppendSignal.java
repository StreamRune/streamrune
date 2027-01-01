package org.streamrune.postgres;

import com.zaxxer.hikari.HikariDataSource;
import java.sql.SQLException;
import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;
import javax.sql.DataSource;
import org.postgresql.ds.PGSimpleDataSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.streamrune.core.StreamRuneMetrics;
import org.streamrune.core.subscription.AppendSignal;
import org.streamrune.runtime.PushListenerAware;

/**
 * The {@link AppendSignal} of PostgreSQL: one {@code LISTEN streamrune_events} connection for the
 * whole process, whose notifications wake every poll loop that waits on the signal.
 *
 * <p>{@link PostgresEventStore} sends a {@code NOTIFY streamrune_events} after the appends it
 * commits, at most one every 20 ms per store. This signal's listener hears them on its own thread
 * and changes {@link #current()}: each {@code PollingEventSubscription}, outbox relay or feed built
 * with this signal ({@code appendSignal(signal)}) and idle in its wait between two polls reads on
 * its own thread, at once or when {@link #minWakeInterval()} has passed since its last read,
 * instead of at the end of its polling interval. The listener reads nothing and delivers nothing.
 * Many subscriptions share it: a process with fifty projections holds one {@code LISTEN}
 * connection, not fifty.
 *
 * <p><b>Correctness never depends on it.</b> {@code NOTIFY} is best effort, and the listener may be
 * without its connection. A poll loop that is not woken reads on its interval, as it does with
 * {@link AppendSignal#NOOP}; one that is woken without anything new reads nothing new. A wake-up
 * ends the idle wait and nothing else: a poll loop in its backoff after a failed poll is not
 * shortened, a paused one is not woken, and a leased one that stands by for its lease is not woken
 * either and asks for the lease before it reads, so a {@code NOTIFY} never makes a replica deliver
 * without the lease. Each time a {@code LISTEN} takes effect — the first one and each one after a
 * reconnect — the signal changes once, so that the notifications sent while none was registered are
 * made up by one read of every waiting loop.
 *
 * <p><b>Where the connection comes from.</b> The {@code LISTEN} connection is held for the life of
 * the signal, so it does not come from the application's pool. {@link Builder#build()} opens
 * nothing: {@link #start()} opens the {@code LISTEN} pool and {@link #close()} closes it.
 *
 * <ul>
 *   <li>a {@link ListenDataSource} handed to {@link Builder#listenDataSource(DataSource)}, or any
 *       other pool handed there, is listened on and closed with the signal, started or not; one
 *       {@link Builder#listenDataSource(Supplier) supplied} is opened by {@link #start()};
 *   <li>otherwise {@link #start()} opens a pool of one connection from the settings of {@link
 *       Builder#dataSource(DataSource)}, as {@link
 *       PostgresNotificationSubscription#createListenDataSource(DataSource)} opens one: from a
 *       {@code HikariDataSource} (also one configured over a {@code DataSource} instance or a JNDI
 *       name, whose connections it then makes the same way without changing a setting of that
 *       object), or from a {@code DataSource} exposing its JDBC URL ({@code PGSimpleDataSource}),
 *       also one behind a wrapper that {@code unwrap}s to it. The pool connects only when the
 *       listener asks it to. Its session carries the application name {@code
 *       streamrune-events-listen} (after the application's own, when it sets one, cut to fit
 *       PostgreSQL's 63 bytes), so {@code pg_stat_activity} tells it apart. An instance or a JNDI
 *       object that does not hand out the driver's own connections names the session itself, and
 *       when it is a pool, the {@code LISTEN} connection is one of its own, held for the life of
 *       the signal, with a {@code WARN};
 *   <li>a {@code DataSource} that offers neither (a proxy that hides its pool) lends one of its own
 *       connections for the life of the signal, with a {@code WARN} at {@link #start()}: size that
 *       pool one connection larger.
 * </ul>
 *
 * <p>A {@code LISTEN} pool that cannot be opened at {@link #start()} (no driver for its URL, a
 * supplier that throws) leaves the signal without a listener, with a {@code WARN}: the poll loops
 * read on their interval and {@link #pushListenerState()} reads {@code STOPPED}.
 *
 * <p><b>Failures.</b> A connection that breaks, a server that restarts and a server that vanishes
 * without closing the connection (found by a {@code SELECT 1} probe after 10 s without a
 * notification) are each followed by a new attempt after a capped exponential backoff, 500 ms
 * doubling to 10 s: one listener per process, however many subscriptions wait. Each failed attempt
 * counts in {@code streamrune.subscriptions.listener.reconnects}; an attempt waits up to the pool's
 * 5 s connection timeout for its connection. A transaction-pooling proxy (PgBouncer in transaction
 * or statement mode) accepts the {@code LISTEN} and delivers no notification: there, switch push
 * off and let the subscriptions poll.
 *
 * <p>{@link #pushListenerState()} reports the listener: {@code BackgroundRelayHealthContributor}
 * reads it as the {@code event-notify-listen} component.
 *
 * <p>Thread-safe. {@link #start()} opens the {@code LISTEN} pool and starts the listener once;
 * {@link #close()} stops it, joins its thread and closes the pool. A signal that is built and never
 * started holds nothing but a {@code DataSource} handed to {@link
 * Builder#listenDataSource(DataSource)}, which {@link #close()} closes. A waiter is unaffected by
 * the close: it waits its interval out.
 */
public final class PostgresAppendSignal implements AppendSignal, PushListenerAware, AutoCloseable {

  private static final Logger log = LoggerFactory.getLogger(PostgresAppendSignal.class);

  /** The application name of the {@code LISTEN} sessions this signal opens. */
  public static final String LISTEN_APPLICATION_NAME = "streamrune-events-listen";

  /** The shortest time between two wake-ups unless the builder sets another; see the builder. */
  public static final Duration DEFAULT_MIN_WAKE_INTERVAL = Duration.ofMillis(250);

  /**
   * The least a woken loop leaves, whatever the builder says: one {@code NOTIFY} wakes every loop
   * of the process.
   */
  private static final Duration LEAST_WAKE_INTERVAL = Duration.ofMillis(10);

  /** The name of the HikariCP pool this signal opens for its {@code LISTEN} connection. */
  static final String LISTEN_POOL_NAME = "streamrune-events-listen";

  private enum Lifecycle {
    NEW,
    STARTED,
    CLOSED
  }

  private final NotificationSignal notifications = new NotificationSignal();

  private final DataSource dataSource;
  private final DataSource listenDataSource;
  private final Supplier<? extends DataSource> listenDataSourceOpener;
  private final StreamRuneMetrics metrics;
  private final UnaryOperator<PgNotificationListener.Builder> listenerTuning;

  /** The shortest idle wait of a loop woken by this signal; see {@link #minWakeInterval()}. */
  private final Duration minWakeInterval;

  /** Guards {@link #lifecycle} transitions together with {@link #listener}. */
  private final Object lifecycleLock = new Object();

  private volatile Lifecycle lifecycle = Lifecycle.NEW;

  /** The listener {@link #start()} built; {@code null} before it and when it could build none. */
  private volatile PgNotificationListener listener;

  /** Whether the listener borrows one connection of the application's pool for its whole life. */
  private volatile boolean borrowsApplicationConnection;

  private PostgresAppendSignal(Builder builder) {
    if (builder.listenDataSource == null
        && builder.listenDataSourceOpener == null
        && builder.dataSource == null) {
      throw new IllegalArgumentException("dataSource or listenDataSource is required");
    }
    this.dataSource = builder.dataSource;
    this.listenDataSource = builder.listenDataSource;
    this.listenDataSourceOpener = builder.listenDataSourceOpener;
    this.metrics = builder.metrics;
    this.listenerTuning = builder.listenerTuning;
    this.minWakeInterval = builder.minWakeInterval;
  }

  /**
   * Starts the listener on its own daemon thread, which connects and registers the {@code LISTEN}:
   * opens the {@code LISTEN} pool first (see the class documentation). A database that cannot be
   * reached is retried with backoff, and nothing waits for it here.
   *
   * @throws IllegalStateException if the signal was started or closed before
   */
  public void start() {
    synchronized (lifecycleLock) {
      if (lifecycle != Lifecycle.NEW) {
        throw new IllegalStateException(
            lifecycle == Lifecycle.CLOSED
                ? "PostgresAppendSignal is closed and cannot be started again"
                : "PostgresAppendSignal is already started");
      }
      lifecycle = Lifecycle.STARTED;
      DataSource listenSource;
      try {
        listenSource = openListenSource();
      } catch (RuntimeException unopenable) {
        log.warn(
            "The LISTEN connection that wakes the subscriptions on NOTIFY cannot be opened; the"
                + " subscriptions read on their polling interval alone",
            unopenable);
        return;
      }
      if (borrowsApplicationConnection) {
        log.warn(
            "The LISTEN connection that wakes the subscriptions on NOTIFY is borrowed from the"
                + " application's DataSource for the life of the application: its settings cannot"
                + " be read to open a pool of its own. Size that pool one connection larger, or"
                + " hand a pool of one connection to PostgresAppendSignal.Builder.listenDataSource.");
      }
      var built =
          listenerTuning
              .apply(
                  PgNotificationListener.builder()
                      .dataSource(listenSource)
                      .onNotification(this::notified)
                      .onListening(this::notified)
                      .metrics(metrics))
              .build();
      listener = built;
      built.start();
    }
  }

  /**
   * The {@code DataSource} the listener draws its connection from: the one handed or supplied to
   * the builder, else a pool of one opened from the application's settings, else a view of the
   * application's {@code DataSource} that lends one of its connections.
   */
  private DataSource openListenSource() {
    if (listenDataSource != null) {
      return listenDataSource instanceof ListenDataSource handed
          ? handed
          : new PooledListenDataSource(listenDataSource);
    }
    if (listenDataSourceOpener != null) {
      DataSource opened =
          Objects.requireNonNull(
              listenDataSourceOpener.get(), "the listenDataSource supplier returned null");
      return opened instanceof ListenDataSource handed
          ? handed
          : new PooledListenDataSource(opened);
    }
    try {
      return new PooledListenDataSource(
          PostgresNotificationSubscription.createListenPool(
              settingsBehind(dataSource), LISTEN_APPLICATION_NAME, LISTEN_POOL_NAME));
    } catch (IllegalArgumentException unreadable) {
      borrowsApplicationConnection = true;
      // Not the HikariDataSource itself: the listener would try to open a pool from its settings
      // again, and stop when it cannot.
      return new BorrowedDataSource(dataSource);
    }
  }

  /**
   * The {@code DataSource} whose settings a pool can be opened from: {@code dataSource} itself when
   * it is a HikariCP pool, else the HikariCP pool or the PostgreSQL driver's {@code DataSource} it
   * wraps ({@code unwrap}), else {@code dataSource} itself.
   */
  private static DataSource settingsBehind(DataSource dataSource) {
    if (dataSource instanceof HikariDataSource) {
      return dataSource;
    }
    for (Class<? extends DataSource> readable :
        List.of(HikariDataSource.class, PGSimpleDataSource.class)) {
      try {
        if (dataSource.isWrapperFor(readable)) {
          return dataSource.unwrap(readable);
        }
      } catch (SQLException | RuntimeException notAWrapper) {
        // Try the next kind, then read the settings off the DataSource itself.
      }
    }
    return dataSource;
  }

  /**
   * Stops the listener, joins its thread and closes its {@code LISTEN} pool; a signal that was
   * never started closes the {@code DataSource} handed to {@link
   * Builder#listenDataSource(DataSource)}. Idempotent.
   */
  @Override
  public void close() {
    synchronized (lifecycleLock) {
      Lifecycle previous = lifecycle;
      lifecycle = Lifecycle.CLOSED;
      PgNotificationListener built = listener;
      if (built != null) {
        built.close();
      } else if (previous == Lifecycle.NEW && listenDataSource != null) {
        (listenDataSource instanceof ListenDataSource handed
                ? handed
                : new PooledListenDataSource(listenDataSource))
            .close();
      }
    }
  }

  @Override
  public long current() {
    return notifications.current();
  }

  @Override
  public boolean awaitChange(long seen, Duration timeout) throws InterruptedException {
    return notifications.awaitChange(seen, timeout);
  }

  /**
   * {@inheritDoc}
   *
   * <p>{@code STOPPED} before {@link #start()}, after {@link #close()}, when {@link #start()} could
   * open no {@code LISTEN} pool and once the listen thread has ended; else {@code LISTENING} while
   * the listener holds its {@code LISTEN} connection, {@code CONNECTING} while it has been without
   * one for less than its 30 s reconnect grace, and {@code RECONNECTING} after that.
   */
  @Override
  public PushListenerState pushListenerState() {
    PgNotificationListener built = listener;
    if (lifecycle != Lifecycle.STARTED || built == null || !built.isRunning()) {
      return PushListenerState.STOPPED;
    }
    if (built.isListening()) {
      return PushListenerState.LISTENING;
    }
    return built.isPushPathLive() ? PushListenerState.CONNECTING : PushListenerState.RECONNECTING;
  }

  /**
   * {@inheritDoc}
   *
   * <p>The {@link Builder#minWakeInterval minimum wake interval} of the builder, at least 10 ms.
   */
  @Override
  public Duration minWakeInterval() {
    return minWakeInterval;
  }

  /**
   * Wakes every waiter: a notification arrived, or a {@code LISTEN} took effect. Runs on the listen
   * thread and returns at once; package-private so a test can drive it.
   */
  void notified() {
    notifications.signal();
  }

  /** The listener {@link #start()} built, or {@code null}; for tests. */
  PgNotificationListener listener() {
    return listener;
  }

  /** Whether the listener borrows a connection of the application's pool; for tests. */
  boolean borrowsApplicationConnection() {
    return borrowsApplicationConnection;
  }

  /**
   * Returns a new builder.
   *
   * @return a new builder
   */
  public static Builder builder() {
    return new Builder();
  }

  /** Builds a {@link PostgresAppendSignal}; see the class documentation for where it listens. */
  public static final class Builder {
    private DataSource dataSource;
    private DataSource listenDataSource;
    private Supplier<? extends DataSource> listenDataSourceOpener;
    private StreamRuneMetrics metrics = StreamRuneMetrics.NOOP;
    private UnaryOperator<PgNotificationListener.Builder> listenerTuning = UnaryOperator.identity();
    private Duration minWakeInterval = DEFAULT_MIN_WAKE_INTERVAL;

    private Builder() {}

    /**
     * The application's {@code DataSource}: a pool of one connection is opened from its settings
     * for the {@code LISTEN} connection. Required unless {@link #listenDataSource} is set.
     *
     * @param dataSource the application's data source
     * @return this builder
     */
    public Builder dataSource(DataSource dataSource) {
      this.dataSource = dataSource;
      return this;
    }

    /**
     * The pool to hold the {@code LISTEN} connection from, instead of one opened from {@link
     * #dataSource}: a {@link ListenDataSource}, or a pool of one connection of the application's
     * own making (on Quarkus, the integration opens one from {@code quarkus.datasource.*}). The
     * signal owns it and closes it with itself when it is {@link AutoCloseable}, started or not;
     * never hand it the application's own pool.
     *
     * @param listenDataSource the pool
     * @return this builder
     */
    public Builder listenDataSource(DataSource listenDataSource) {
      this.listenDataSource = listenDataSource;
      this.listenDataSourceOpener = null;
      return this;
    }

    /**
     * Opens the pool to hold the {@code LISTEN} connection from at {@link
     * PostgresAppendSignal#start()}, instead of one opened from {@link #dataSource}: as {@link
     * #listenDataSource(DataSource)}, but a signal that is never started never opens it. A supplier
     * that throws leaves the signal without a listener, with a {@code WARN}.
     *
     * @param opener opens the pool; called once, by {@code start()}
     * @return this builder
     */
    public Builder listenDataSource(Supplier<? extends DataSource> opener) {
      this.listenDataSourceOpener = Objects.requireNonNull(opener, "opener is required");
      this.listenDataSource = null;
      return this;
    }

    /**
     * The metrics the listener counts its reconnects in ({@code
     * streamrune.subscriptions.listener.reconnects}). Optional; {@link StreamRuneMetrics#NOOP} by
     * default.
     *
     * @param metrics the metrics; not {@code null}
     * @return this builder
     */
    public Builder metrics(StreamRuneMetrics metrics) {
      this.metrics = Objects.requireNonNull(metrics, "metrics is required");
      return this;
    }

    /**
     * The shortest idle wait of a poll loop woken by the signal, {@link #DEFAULT_MIN_WAKE_INTERVAL}
     * by default: after a read that found everything delivered, a loop reads again on a
     * notification no sooner than this. Every notification wakes every waiting loop of the process,
     * and each woken loop runs its read statements (a projection its checkpoint read, its stream
     * read and its batch transaction): on a busy channel the interval bounds that load, at the
     * price of up to that much latency. A notification within the interval is not lost: the loop
     * reads at its end. The loop's polling interval caps it. Less than 10 ms, zero or negative
     * leaves 10 ms.
     *
     * @param minWakeInterval the interval; not {@code null}
     * @return this builder
     */
    public Builder minWakeInterval(Duration minWakeInterval) {
      Objects.requireNonNull(minWakeInterval, "minWakeInterval is required");
      this.minWakeInterval =
          minWakeInterval.compareTo(LEAST_WAKE_INTERVAL) < 0
              ? LEAST_WAKE_INTERVAL
              : minWakeInterval;
      return this;
    }

    /** Applied to the listener's builder, so tests can shorten its backoff, probe and grace. */
    Builder listenerTuning(UnaryOperator<PgNotificationListener.Builder> tuning) {
      this.listenerTuning = tuning;
      return this;
    }

    /**
     * Builds the signal, not started. Opens no pool, no connection and no thread: {@link
     * PostgresAppendSignal#start()} does.
     *
     * @return the signal
     * @throws IllegalArgumentException when neither data source is set
     */
    public PostgresAppendSignal build() {
      return new PostgresAppendSignal(this);
    }
  }
}
