package org.streamrune.postgres;

import com.zaxxer.hikari.HikariDataSource;
import java.sql.SQLException;
import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicReference;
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
 * with this signal ({@code appendSignal(signal)}) and idle in its wait between two polls reads at
 * once, on its own thread, instead of at the end of its polling interval. The listener reads
 * nothing and delivers nothing. Many subscriptions share it: a process with fifty projections holds
 * one {@code LISTEN} connection, not fifty.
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
 * the signal, so it does not come from the application's pool:
 *
 * <ul>
 *   <li>a {@link ListenDataSource} handed to {@link Builder#listenDataSource(DataSource)}, or any
 *       other pool handed there, is listened on and closed with the signal;
 *   <li>otherwise a pool of one connection is opened from the settings of {@link
 *       Builder#dataSource(DataSource)}, as {@link
 *       PostgresNotificationSubscription#createListenDataSource(DataSource)} opens one: from a
 *       {@code HikariDataSource}, or from a {@code DataSource} exposing its JDBC URL ({@code
 *       PGSimpleDataSource}), also one behind a wrapper that {@code unwrap}s to it. Its sessions
 *       carry the application name {@code streamrune-events-listen} (after the pool's own, when its
 *       driver properties set one), so {@code pg_stat_activity} tells them apart;
 *   <li>a {@code DataSource} that offers neither (a proxy that hides its pool) lends one of its own
 *       connections for the life of the signal, with a {@code WARN} at {@link #start()}: size that
 *       pool one connection larger.
 * </ul>
 *
 * <p><b>Failures.</b> A connection that breaks, a server that restarts and a server that vanishes
 * without closing the connection (found by a {@code SELECT 1} probe after 10 s without a
 * notification) are each followed by a reconnect after a capped exponential backoff, 500 ms
 * doubling to 10 s: one connection attempt at a time per process, however many subscriptions wait.
 * Each attempt counts in {@code streamrune.subscriptions.listener.reconnects}. A
 * transaction-pooling proxy (PgBouncer in transaction or statement mode) accepts the {@code LISTEN}
 * and delivers no notification: there, switch push off and let the subscriptions poll.
 *
 * <p>{@link #pushListenerState()} reports the listener: {@code BackgroundRelayHealthContributor}
 * reads it as the {@code event-notify-listen} component.
 *
 * <p>Thread-safe. {@link #start()} starts the listener once; {@link #close()} stops it, joins its
 * thread and closes the {@code LISTEN} pool. A waiter is unaffected by the close: it waits its
 * interval out.
 */
public final class PostgresAppendSignal implements AppendSignal, PushListenerAware, AutoCloseable {

  private static final Logger log = LoggerFactory.getLogger(PostgresAppendSignal.class);

  /** The application name of the {@code LISTEN} sessions this signal opens. */
  public static final String LISTEN_APPLICATION_NAME = "streamrune-events-listen";

  /** The name of the HikariCP pool this signal opens for its {@code LISTEN} connection. */
  static final String LISTEN_POOL_NAME = "streamrune-events-listen";

  private enum Lifecycle {
    NEW,
    STARTED,
    CLOSED
  }

  private final NotificationSignal notifications = new NotificationSignal();
  private final PgNotificationListener listener;

  /** Whether the listener borrows one connection of the application's pool for its whole life. */
  private final boolean borrowsApplicationConnection;

  private final AtomicReference<Lifecycle> lifecycle = new AtomicReference<>(Lifecycle.NEW);

  private PostgresAppendSignal(Builder builder) {
    DataSource listenSource;
    boolean borrows = false;
    if (builder.listenDataSource != null) {
      listenSource =
          builder.listenDataSource instanceof ListenDataSource handed
              ? handed
              : new PooledListenDataSource(builder.listenDataSource);
    } else {
      if (builder.dataSource == null) {
        throw new IllegalArgumentException("dataSource or listenDataSource is required");
      }
      DataSource own = ownListenPool(builder.dataSource);
      borrows = own == null;
      listenSource = own != null ? own : builder.dataSource;
    }
    this.borrowsApplicationConnection = borrows;
    this.listener =
        builder
            .listenerTuning
            .apply(
                PgNotificationListener.builder()
                    .dataSource(listenSource)
                    .onNotification(this::notified)
                    .onListening(this::notified)
                    .metrics(builder.metrics))
            .build();
  }

  /**
   * A pool of one connection opened from the settings of {@code dataSource}, or {@code null} when
   * they cannot be read off it. Opens no connection.
   */
  private static ListenDataSource ownListenPool(DataSource dataSource) {
    DataSource settings = settingsBehind(dataSource);
    try {
      return new PooledListenDataSource(
          PostgresNotificationSubscription.createListenPool(
              settings, LISTEN_APPLICATION_NAME, LISTEN_POOL_NAME));
    } catch (IllegalArgumentException unreadable) {
      return null;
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
   * Starts the listener on its own daemon thread, which connects and registers the {@code LISTEN};
   * a database that cannot be reached now is retried with backoff, and nothing waits for it here.
   *
   * @throws IllegalStateException if the signal was started or closed before
   */
  public void start() {
    Lifecycle previous = lifecycle.compareAndExchange(Lifecycle.NEW, Lifecycle.STARTED);
    if (previous != Lifecycle.NEW) {
      throw new IllegalStateException(
          previous == Lifecycle.CLOSED
              ? "PostgresAppendSignal is closed and cannot be started again"
              : "PostgresAppendSignal is already started");
    }
    if (borrowsApplicationConnection) {
      log.warn(
          "The LISTEN connection that wakes the subscriptions on NOTIFY is borrowed from the"
              + " application's DataSource for the life of the application: its settings cannot be"
              + " read to open a pool of its own. Size that pool one connection larger, or hand a"
              + " pool of one connection to PostgresAppendSignal.Builder.listenDataSource.");
    }
    listener.start();
  }

  /** Stops the listener, joins its thread and closes its {@code LISTEN} pool. Idempotent. */
  @Override
  public void close() {
    lifecycle.set(Lifecycle.CLOSED);
    listener.close();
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
   * <p>{@code STOPPED} before {@link #start()}, after {@link #close()} and once the listen thread
   * has ended; else {@code LISTENING} while the listener holds its {@code LISTEN} connection,
   * {@code CONNECTING} while it has been without one for less than its 30 s reconnect grace, and
   * {@code RECONNECTING} after that.
   */
  @Override
  public PushListenerState pushListenerState() {
    if (lifecycle.get() != Lifecycle.STARTED || !listener.isRunning()) {
      return PushListenerState.STOPPED;
    }
    if (listener.isListening()) {
      return PushListenerState.LISTENING;
    }
    return listener.isPushPathLive()
        ? PushListenerState.CONNECTING
        : PushListenerState.RECONNECTING;
  }

  /**
   * Wakes every waiter: a notification arrived, or a {@code LISTEN} took effect. Runs on the listen
   * thread and returns at once; package-private so a test can drive it.
   */
  void notified() {
    notifications.signal();
  }

  /** The listener; for tests. */
  PgNotificationListener listener() {
    return listener;
  }

  /** Whether the listener borrows a connection of the application's pool; for tests. */
  boolean borrowsApplicationConnection() {
    return borrowsApplicationConnection;
  }

  public static Builder builder() {
    return new Builder();
  }

  /** Builds a {@link PostgresAppendSignal}; see the class documentation for where it listens. */
  public static final class Builder {
    private DataSource dataSource;
    private DataSource listenDataSource;
    private StreamRuneMetrics metrics = StreamRuneMetrics.NOOP;
    private UnaryOperator<PgNotificationListener.Builder> listenerTuning = UnaryOperator.identity();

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
     * signal owns it and closes it with itself when it is {@link AutoCloseable}; never hand it the
     * application's own pool.
     *
     * @param listenDataSource the pool
     * @return this builder
     */
    public Builder listenDataSource(DataSource listenDataSource) {
      this.listenDataSource = listenDataSource;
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

    /** Applied to the listener's builder, so tests can shorten its backoff, probe and grace. */
    Builder listenerTuning(UnaryOperator<PgNotificationListener.Builder> tuning) {
      this.listenerTuning = tuning;
      return this;
    }

    /**
     * Builds the signal, not started. Opens no connection.
     *
     * @return the signal
     * @throws IllegalArgumentException when neither data source is set
     */
    public PostgresAppendSignal build() {
      return new PostgresAppendSignal(this);
    }
  }
}
