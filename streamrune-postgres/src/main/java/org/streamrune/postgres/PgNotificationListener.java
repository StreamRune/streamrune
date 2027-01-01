package org.streamrune.postgres;

import com.zaxxer.hikari.HikariDataSource;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicReference;
import javax.sql.DataSource;
import org.postgresql.PGConnection;
import org.postgresql.PGNotification;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.streamrune.core.StreamRuneMetrics;
import org.streamrune.runtime.GuardedMetrics;

/**
 * Daemon listener that receives PostgreSQL NOTIFY events on the 'streamrune_events' channel. Runs
 * on a dedicated platform thread with a long-lived JDBC connection.
 *
 * <p>When the supplied {@link DataSource} is a {@link HikariDataSource}, the listener does
 * <b>not</b> park one of its pooled connections forever — that would permanently consume a pool
 * slot. Instead it creates its own dedicated single-connection pool, configured as {@link
 * PostgresNotificationSubscription#createListenDataSource} configures one, and closes it on {@link
 * #close()}. A {@link ListenDataSource} is already such a pool: the listener listens on it and
 * closes it on {@link #close()}, started or not. Any other data source is used directly and left
 * open: a plain one opens a physical connection for the listener, while any other pool — Agroal, or
 * a proxy that wraps a HikariCP pool — lends the listener one of its connections for as long as it
 * runs. Size such a pool with one extra connection per listener, or hand the listener the {@link
 * HikariDataSource} itself.
 *
 * <p>On connection loss the listener reconnects with capped exponential backoff, logging each
 * attempt at WARN and emitting a reconnect metric. By default it <b>never</b> permanently gives up
 * — a transient outage (e.g. a 20-second PostgreSQL failover) must not kill the push path forever,
 * so the listener keeps retrying until it reconnects or is {@link #close() closed}. A finite {@link
 * Builder#maxReconnectAttempts(int) cap} can be configured for testing or fail-fast deployments; on
 * exhaustion the listener logs at ERROR, stops, and {@link #isRunning()} reports {@code false} so
 * the dead push path is observable.
 *
 * <p><b>A connection that dies silently is detected.</b> When the database host vanishes without
 * closing the connection — a crashed node, an instance replaced behind a virtual IP or a DNS name —
 * no error ever reaches the listener: its socket stays open and every wait for notifications just
 * returns nothing. So after 10 s without a notification the listener runs {@code SELECT 1} on the
 * connection, under a 5 s network timeout. A connection that cannot answer fails the probe and is
 * replaced through the reconnect path above, so a silent loss is noticed within about 15 s and
 * counts as a reconnect. A busy channel proves the connection alive with every notification and is
 * never probed. The {@code LISTEN} on a new connection runs under the same 5 s, because a pool may
 * lend another connection to the vanished host.
 *
 * <p><b>The listen thread alone uses its connection, and gives it back itself.</b> {@link #close()}
 * asks the thread to stop and waits for it; the thread leaves its wait for notifications within 500
 * ms, removes its {@code LISTEN} registration and closes the connection, which goes back to the
 * pool it was borrowed from as it came. A thread that does not get that far within 3 s, because it
 * waits for a server that does not answer, has its connection aborted: the socket is closed under
 * it, and a pool gets a closed connection back. A callback that is still running is waited for, up
 * to 30 s in all, and keeps its connection.
 *
 * <p>{@link #isRunning()} says whether the listener is still trying; {@link #isListening()} says
 * whether it holds a LISTEN connection right now.
 *
 * <p>When a notification is received, the provided callback is invoked. Typically this wakes up
 * subscribers to poll for new events. It runs on the listen thread, so it should return at once. A
 * {@link RuntimeException} it throws is logged as a failure of the callback; the listener keeps its
 * connection and calls it again on the next notification.
 */
public final class PgNotificationListener implements AutoCloseable {

  private static final Logger log = LoggerFactory.getLogger(PgNotificationListener.class);

  private static final String DEFAULT_CHANNEL = "streamrune_events";
  private static final String CHANNEL_PATTERN = "^[a-zA-Z_][a-zA-Z0-9_]*$";

  /** Sentinel for {@link #maxReconnectAttempts}: reconnect forever, never permanently give up. */
  public static final int UNBOUNDED_RECONNECTS = -1;

  /** How long each wait for notifications blocks before the loop checks its state again. */
  private static final int NOTIFICATION_WAIT_MS = 500;

  private static final long DEFAULT_INITIAL_BACKOFF_MS = 500;
  private static final long DEFAULT_MAX_BACKOFF_MS = 10_000;

  /** Silence after which the LISTEN connection is probed; see the class documentation. */
  static final long DEFAULT_LIVENESS_PROBE_INTERVAL_MS = 10_000;

  /** How long a liveness probe may wait for its answer. */
  static final long DEFAULT_LIVENESS_PROBE_TIMEOUT_MS = 5_000;

  /**
   * How long the listener may be without a LISTEN connection — reconnecting, or connecting for the
   * first time — before {@link #isPushPathLive()} stops reporting the push path as live.
   */
  static final long DEFAULT_RECONNECT_GRACE_MS = 30_000;

  /** How long the listen thread waits for the server to remove its LISTEN registration. */
  private static final int UNLISTEN_TIMEOUT_MS = 2_000;

  /**
   * How long {@link #close()} lets the listen thread stop on its own before it aborts the
   * connection: one wait for notifications and the removal of the LISTEN registration fit in.
   */
  private static final long DEFAULT_CLOSE_GRACE_MS = 3_000;

  private static final Executor CALLING_THREAD = Runnable::run;

  /**
   * Upper bound {@link #close()} waits to join the listener thread before returning. The thread
   * stops on its own, or fails on its aborted connection, so this only caps a stuck callback or a
   * connect that ignores the interrupt.
   */
  private static final long DEFAULT_CLOSE_JOIN_TIMEOUT_MS = 30_000L;

  private final DataSource dataSource;
  private final Runnable onNotification;
  private final String channel;
  private final int maxReconnectAttempts;
  private final long initialBackoffMs;
  private final long maxBackoffMs;
  private final ListenConnectionProbe probe;
  private final long reconnectGraceNanos;
  private final long closeGraceMs;
  private final long closeJoinTimeoutMs;
  private final StreamRuneMetrics metrics;

  /**
   * Runs on the listen thread each time a LISTEN takes effect: the first one and each reconnect.
   */
  private final Runnable onListening;

  /**
   * Listener lifecycle. A single flag cannot be both the start-guard and the loop condition: {@link
   * #close()} must unset the loop condition <em>before</em> joining the thread, which with a plain
   * boolean left a window where a racing {@link #start()} CAS'd it back to true and resurrected a
   * second listener. A three-state machine makes {@code CLOSED} terminal — {@code start()} can only
   * leave {@code NEW}, so once closed (by {@code close()} or a self-stop) the listener can never be
   * restarted into a zombie; the loop condition is a separate {@code == RUNNING} read that {@code
   * close()} flips to {@code CLOSED} to end the loop.
   */
  private enum State {
    NEW,
    RUNNING,
    CLOSED
  }

  private final AtomicReference<State> state = new AtomicReference<>(State.NEW);
  private volatile Thread listenerThread;

  /**
   * The connection the listen thread holds, as its data source handed it out; {@code null} once the
   * thread has begun to give it back. Written by the listen thread only, under {@link
   * #connectionLock}.
   */
  private Connection connection;

  /** The driver's connection behind {@link #connection}, once known; same rules. */
  private Connection driverConnection;

  /**
   * The LISTEN data source this listener owns and closes: the pool it built over a {@link
   * HikariDataSource}, or the {@link ListenDataSource} it was handed; {@code null} otherwise.
   */
  private volatile AutoCloseable dedicatedListenDataSource;

  private final Object connectionLock = new Object();

  /** Whether the last callback threw; used by the listen thread only. */
  private boolean callbackFailing;

  /**
   * Whether the listen thread runs a callback, guarded by {@link #connectionLock}: it is not
   * waiting on the connection then, so aborting that would end nothing.
   */
  private boolean inCallback;

  /**
   * Set, under {@link #connectionLock}, once the listen thread is about to leave its loop for good:
   * from then on {@link #close()} does not interrupt it, so neither the connection it gives back
   * nor the dedicated pool it closes on its way out is interrupted.
   */
  private boolean windingDown;

  /** {@code true} while the listen thread holds a connection on which LISTEN is registered. */
  private volatile boolean listening;

  /**
   * When the listener last had no LISTEN connection: its start, or the loss of its last connection.
   * Written before {@link #listening} is cleared, so a reader that sees {@code listening == false}
   * also sees the time it became false.
   */
  private volatile long notListeningSinceNanos = System.nanoTime();

  /**
   * Creates a listener on the default channel, which reconnects without limit.
   *
   * @param dataSource the data source of the LISTEN connection
   * @param onNotification the callback run when notifications arrive
   */
  public PgNotificationListener(DataSource dataSource, Runnable onNotification) {
    this(dataSource, onNotification, DEFAULT_CHANNEL);
  }

  /**
   * Creates a listener on the given channel, which reconnects without limit.
   *
   * @param dataSource the data source of the LISTEN connection
   * @param onNotification the callback run when notifications arrive
   * @param channel the channel to listen on
   */
  public PgNotificationListener(DataSource dataSource, Runnable onNotification, String channel) {
    this(dataSource, onNotification, channel, UNBOUNDED_RECONNECTS, StreamRuneMetrics.NOOP);
  }

  /**
   * Full constructor.
   *
   * @param maxReconnectAttempts the number of consecutive connection failures at which the listener
   *     stops ({@code 0} and {@code 1} both stop it at the first one), or {@link
   *     #UNBOUNDED_RECONNECTS} to reconnect forever
   * @param metrics collector for the reconnect meter; {@link StreamRuneMetrics#NOOP} for none, not
   *     {@code null}
   * @param dataSource the data source of the LISTEN connection
   * @param onNotification the callback run when notifications arrive
   * @param channel the channel to listen on
   */
  public PgNotificationListener(
      DataSource dataSource,
      Runnable onNotification,
      String channel,
      int maxReconnectAttempts,
      StreamRuneMetrics metrics) {
    this(
        dataSource,
        onNotification,
        channel,
        maxReconnectAttempts,
        metrics,
        DEFAULT_INITIAL_BACKOFF_MS,
        DEFAULT_MAX_BACKOFF_MS,
        DEFAULT_LIVENESS_PROBE_INTERVAL_MS,
        DEFAULT_LIVENESS_PROBE_TIMEOUT_MS,
        DEFAULT_RECONNECT_GRACE_MS,
        DEFAULT_CLOSE_GRACE_MS,
        DEFAULT_CLOSE_JOIN_TIMEOUT_MS,
        () -> {});
  }

  private PgNotificationListener(
      DataSource dataSource,
      Runnable onNotification,
      String channel,
      int maxReconnectAttempts,
      StreamRuneMetrics metrics,
      long initialBackoffMs,
      long maxBackoffMs,
      long livenessProbeIntervalMs,
      long livenessProbeTimeoutMs,
      long reconnectGraceMs,
      long closeGraceMs,
      long closeJoinTimeoutMs,
      Runnable onListening) {
    if (dataSource == null) {
      throw new IllegalArgumentException("dataSource is required");
    }
    if (onNotification == null) {
      throw new IllegalArgumentException("onNotification is required");
    }
    if (channel == null || channel.isBlank()) {
      throw new IllegalArgumentException("channel is required");
    }
    if (!channel.matches(CHANNEL_PATTERN)) {
      throw new IllegalArgumentException(
          "channel must match pattern " + CHANNEL_PATTERN + ", got: " + channel);
    }
    if (maxReconnectAttempts < 0 && maxReconnectAttempts != UNBOUNDED_RECONNECTS) {
      throw new IllegalArgumentException(
          "maxReconnectAttempts must be positive or UNBOUNDED_RECONNECTS (-1), got: "
              + maxReconnectAttempts);
    }
    if (initialBackoffMs <= 0 || maxBackoffMs < initialBackoffMs) {
      throw new IllegalArgumentException(
          "backoff must satisfy 0 < initial <= max, got initial="
              + initialBackoffMs
              + " max="
              + maxBackoffMs);
    }
    if (reconnectGraceMs < 0) {
      throw new IllegalArgumentException(
          "reconnectGrace must not be negative, got: " + reconnectGraceMs);
    }
    if (closeGraceMs <= 0 || closeJoinTimeoutMs < closeGraceMs) {
      throw new IllegalArgumentException(
          "close bounds must satisfy 0 < grace <= join, got grace="
              + closeGraceMs
              + " join="
              + closeJoinTimeoutMs);
    }
    this.dataSource = dataSource;
    if (dataSource instanceof ListenDataSource handed) {
      this.dedicatedListenDataSource = handed;
    }
    this.onNotification = onNotification;
    this.channel = channel;
    this.maxReconnectAttempts = maxReconnectAttempts;
    this.initialBackoffMs = initialBackoffMs;
    this.maxBackoffMs = maxBackoffMs;
    this.probe = new ListenConnectionProbe(livenessProbeIntervalMs, livenessProbeTimeoutMs);
    this.reconnectGraceNanos = reconnectGraceMs * 1_000_000L;
    this.closeGraceMs = closeGraceMs;
    this.closeJoinTimeoutMs = closeJoinTimeoutMs;
    this.onListening = Objects.requireNonNull(onListening, "onListening is required");
    this.metrics =
        GuardedMetrics.of(
            Objects.requireNonNull(metrics, "metrics is required"),
            "PgNotificationListener[" + channel + "]");
  }

  /**
   * Starts the listener thread. Throws {@link IllegalStateException} if the listener was started
   * already or is closed.
   */
  public void start() {
    if (state.get() == State.NEW) {
      // The reconnect grace runs from the start, not from construction.
      notListeningSinceNanos = System.nanoTime();
    }
    // Under the lock, so that a concurrent close() sees either no start or the thread to wait for.
    synchronized (connectionLock) {
      State prev = state.compareAndExchange(State.NEW, State.RUNNING);
      if (prev != State.NEW) {
        throw new IllegalStateException(
            prev == State.CLOSED
                ? "Listener is closed and cannot be restarted; create a new instance"
                : "Listener already running");
      }
      listenerThread =
          Thread.ofPlatform().name("streamrune-pg-listener").daemon(true).start(this::listenLoop);
    }
  }

  /**
   * Returns {@code true} while the listener is running.
   *
   * @return {@code true} while the listener is running
   */
  public boolean isRunning() {
    return state.get() == State.RUNNING;
  }

  /**
   * Returns {@code true} while the listener holds a connection on which {@code LISTEN} is
   * registered and that has not failed since — not while it is connecting, reconnecting, or closed.
   * A connection whose server vanished silently counts as held until its liveness probe fails, at
   * most about 15 s after the last sign of life.
   *
   * @return {@code true} if the listener holds a LISTEN connection
   */
  public boolean isListening() {
    return state.get() == State.RUNNING && listening;
  }

  /**
   * Returns {@code true} while the push path can be counted on: the listener is running and either
   * {@link #isListening() listening}, or without a connection for less than the reconnect grace (30
   * s) — so a routine reconnect or the first connect after {@link #start()} does not read as an
   * outage, while a listener that cannot get a connection back does.
   */
  boolean isPushPathLive() {
    if (state.get() != State.RUNNING) {
      return false;
    }
    if (listening) {
      return true;
    }
    return System.nanoTime() - notListeningSinceNanos < reconnectGraceNanos;
  }

  /**
   * Stops the listener for good, waits for its thread to end and closes the dedicated LISTEN pool,
   * if there is one. Idempotent, and safe to call from several threads, each of which waits.
   *
   * <p>Returns within about half a second when the server answers, and within about 3 s when it
   * does not (see the class documentation). Only a callback that is still running or a connect that
   * ignores its interrupt is waited for longer, up to 30 s. Called from the callback itself, it
   * gives the connection back and does not wait: the thread ends when the callback returns.
   */
  @Override
  public void close() {
    // Terminal transition: CLOSED wins over NEW/RUNNING and can never be reversed, so a concurrent
    // or subsequent start() (including one racing the join below) sees CLOSED and refuses instead
    // of resurrecting a second listener thread.
    Thread t;
    synchronized (connectionLock) {
      state.set(State.CLOSED);
      t = listenerThread;
    }
    if (t == Thread.currentThread()) {
      windDown();
      releaseConnection();
    } else if (t != null && !stopAndJoin(t)) {
      return; // interrupted: the listen thread closes the dedicated pool when it ends
    }
    // An interrupt would cut the shutdown of a HikariCP pool short and leave its session open.
    boolean interrupted = Thread.interrupted();
    try {
      closeDedicatedListenDataSource();
    } finally {
      if (interrupted) {
        Thread.currentThread().interrupt();
      }
    }
  }

  /**
   * Ends the listen thread. The connection is not closed from here: the listen thread is in the
   * middle of a read on it, and a pool that takes a connection back resets its network timeout.
   * That replaces the timeout under the read, which then waits without one, holding the driver's
   * lock that the reset needs next. Only {@link Connection#abort} is safe to call meanwhile.
   *
   * @return {@code false} if the caller was interrupted while the thread was still running
   */
  private boolean stopAndJoin(Thread t) {
    synchronized (connectionLock) {
      if (!windingDown) {
        // Ends a backoff or a wait for a pooled connection; a read from the socket ignores it.
        t.interrupt();
      }
    }
    try {
      if (!t.join(Duration.ofMillis(closeGraceMs))) {
        abortConnection();
        if (!t.join(Duration.ofMillis(closeJoinTimeoutMs - closeGraceMs))) {
          log.warn(
              "The LISTEN thread on channel '{}' did not stop within {} ms after close(): its"
                  + " callback is still running, or it is still connecting",
              channel,
              closeJoinTimeoutMs);
        }
      }
      return true;
    } catch (InterruptedException _) {
      // The caller stops waiting, so the thread must not depend on a server that does not answer.
      abortConnection();
      Thread.currentThread().interrupt();
      return !t.isAlive();
    }
  }

  /**
   * Closes the socket of the connection the listen thread holds, so that whatever it waits for on
   * it fails at once. The driver's own connection is aborted, not the pool's handle: aborting the
   * handle would give the connection back to its pool from this thread. A thread in a callback
   * waits for nothing on its connection, and gives it back within a bounded time afterwards.
   */
  private void abortConnection() {
    synchronized (connectionLock) {
      if (driverConnection != null && !inCallback) {
        abort(driverConnection);
      }
    }
  }

  private static void abort(Connection conn) {
    try {
      conn.abort(CALLING_THREAD);
    } catch (SQLException | RuntimeException abortFailure) {
      log.debug("Aborting the LISTEN connection failed: {}", abortFailure.toString());
    }
  }

  private void listenLoop() {
    DataSource listenSource;
    try {
      listenSource = resolveListenSource();
    } catch (RuntimeException e) {
      log.error("Failed to create dedicated LISTEN data source; listener stopping", e);
      state.set(State.CLOSED);
      return;
    }

    try {
      listenUntilClosed(listenSource);
    } finally {
      // Every exit of the listen thread — close(), an exhausted reconnect cap, or an Error from
      // the driver or the callback — leaves the listener CLOSED, never RUNNING with no thread
      // behind it, and releases the dedicated pool. This also covers the race where close() ran
      // before the dedicated data source was assigned.
      state.set(State.CLOSED);
      windDown();
      closeDedicatedListenDataSource();
    }
  }

  /**
   * Closes the LISTEN data source this listener owns, if any. Both kinds are idempotent to close
   * ({@code HikariDataSource.close()} and {@link ListenDataSource#close()}), so the close of {@link
   * #close()} and the one at the exit of the listen thread may both run.
   */
  private void closeDedicatedListenDataSource() {
    AutoCloseable dedicated = dedicatedListenDataSource;
    if (dedicated == null) {
      return;
    }
    try {
      dedicated.close();
    } catch (Exception e) {
      log.warn("Could not close the dedicated LISTEN data source", e);
    }
  }

  private void listenUntilClosed(DataSource listenSource) {
    int consecutiveFailures = 0;
    long backoffMs = initialBackoffMs;
    while (state.get() == State.RUNNING) {
      try {
        Connection conn = connectionFrom(listenSource);
        synchronized (connectionLock) {
          connection = conn;
        }
        PGConnection pgConn = notificationsOf(conn);
        synchronized (connectionLock) {
          driverConnection = pgConn instanceof Connection driver ? driver : conn;
        }
        if (state.get() != State.RUNNING) {
          break; // closed while it connected
        }
        probe.listen(conn, channel);
        if (consecutiveFailures > 0) {
          log.info("Reconnected to PostgreSQL, listening on channel '{}'", channel);
        }
        consecutiveFailures = 0;
        backoffMs = initialBackoffMs;
        listening = true;
        // Notifications sent while no LISTEN was registered are gone: whoever listens reads now.
        runCallback(onListening);

        while (state.get() == State.RUNNING) {
          PGNotification[] notifications = pgConn.getNotifications(NOTIFICATION_WAIT_MS);
          if (notifications != null && notifications.length > 0) {
            probe.heard();
            runCallback(onNotification);
          } else {
            // A connection whose server vanished without closing it never fails the wait above;
            // only a probe that has to be answered can expose it.
            probe.probeIfQuiet(conn);
          }
        }
      } catch (SQLException | RuntimeException e) {
        if (state.get() != State.RUNNING) {
          break;
        }
        consecutiveFailures++;
        // Every reconnect attempt bumps the metric: a rising count is the signal that the push path
        // is flapping even while polling keeps delivering. A listener that has permanently died
        // stops incrementing it — pair the two to distinguish "flapping" from "dead".
        recordReconnect();
        // Only a finite, exhausted cap is terminal. With the default UNBOUNDED_RECONNECTS the
        // listener never gives up — a multi-second PG failover must not kill the push path forever.
        if (maxReconnectAttempts != UNBOUNDED_RECONNECTS
            && consecutiveFailures >= maxReconnectAttempts) {
          log.error(
              "LISTEN connection on channel '{}' failed; giving up after {} consecutive attempts"
                  + " (maxReconnectAttempts={})",
              channel,
              consecutiveFailures,
              maxReconnectAttempts,
              e);
          state.set(State.CLOSED);
          break;
        }
        // The stack trace once per outage; the attempts after it repeat the same cause.
        if (consecutiveFailures == 1) {
          log.warn(
              "LISTEN connection on channel '{}' lost (attempt {}{}); reconnecting in {} ms",
              channel,
              consecutiveFailures,
              maxReconnectAttempts == UNBOUNDED_RECONNECTS ? "" : "/" + maxReconnectAttempts,
              backoffMs,
              e);
        } else {
          log.warn(
              "LISTEN connection on channel '{}' lost (attempt {}{}); reconnecting in {} ms: {}",
              channel,
              consecutiveFailures,
              maxReconnectAttempts == UNBOUNDED_RECONNECTS ? "" : "/" + maxReconnectAttempts,
              backoffMs,
              e.toString());
        }
        // Before the wait, not after it: the connection is of no use, and nothing is listening.
        releaseConnection();
        if (!sleep(backoffMs)) {
          break;
        }
        backoffMs = Math.min(backoffMs * 2, maxBackoffMs);
      } finally {
        if (state.get() != State.RUNNING) {
          windDown();
        }
        releaseConnection();
      }
    }
  }

  /**
   * Runs a callback of the application. One that throws says nothing about the connection, so it is
   * logged and the listener goes on; the stack trace once until a callback returns again, because a
   * busy channel calls it for every notification.
   */
  private void runCallback(Runnable callback) {
    synchronized (connectionLock) {
      inCallback = true;
    }
    try {
      callback.run();
      callbackFailing = false;
    } catch (RuntimeException e) {
      if (callbackFailing) {
        log.warn("The callback of channel '{}' failed again: {}", channel, e.toString());
      } else {
        callbackFailing = true;
        log.warn(
            "The callback of channel '{}' failed; the listener keeps its connection and calls it"
                + " again on the next notification",
            channel,
            e);
      }
    } finally {
      synchronized (connectionLock) {
        inCallback = false;
      }
    }
  }

  /**
   * From here on {@link #close()} does not interrupt the listen thread. An interrupt it has already
   * sent has done its work: left pending, it would fail or disturb what the thread does last,
   * giving its connection back and closing the dedicated pool.
   */
  private void windDown() {
    synchronized (connectionLock) {
      windingDown = true;
      Thread.interrupted();
    }
  }

  /**
   * Gives the connection the listen thread holds back to its data source, without the LISTEN
   * registration; a connection that cannot remove it is aborted first, so that a pool does not lend
   * it on. Runs on the listen thread only, and does nothing once the connection is given back.
   */
  private void releaseConnection() {
    boolean registered = listening;
    if (registered) {
      notListeningSinceNanos = System.nanoTime();
      listening = false;
    }
    Connection conn;
    Connection driver;
    synchronized (connectionLock) {
      conn = connection;
      driver = driverConnection;
      connection = null;
      driverConnection = null;
    }
    if (conn == null) {
      return;
    }
    if (registered) {
      try {
        unlisten(conn, driver);
      } catch (SQLException | RuntimeException unlistenFailure) {
        log.debug(
            "The LISTEN connection is discarded, it could not remove its registration: {}",
            unlistenFailure.toString());
        abort(driver);
      }
    }
    try {
      conn.close();
    } catch (SQLException | RuntimeException closeFailure) {
      // Nothing uses this connection again; the loop reconnects on a fresh one.
      log.debug("Closing the LISTEN connection failed: {}", closeFailure.toString());
    }
  }

  /**
   * Removes the LISTEN registration and the notifications the driver has kept for it, waiting for
   * the server for a bounded time.
   */
  private void unlisten(Connection conn, Connection driver) throws SQLException {
    int networkTimeoutMs = conn.getNetworkTimeout();
    conn.setNetworkTimeout(CALLING_THREAD, UNLISTEN_TIMEOUT_MS);
    try (var stmt = conn.createStatement()) {
      stmt.execute("UNLISTEN \"" + channel + "\"");
    }
    if (!conn.getAutoCommit()) {
      conn.commit();
    }
    if (driver instanceof PGConnection notified) {
      notified.getNotifications();
    }
    conn.setNetworkTimeout(CALLING_THREAD, networkTimeoutMs);
  }

  /**
   * Draws a connection from {@code listenSource}; a data source that answers {@code null} fails the
   * attempt as a lost connection would, and the loop retries after its backoff.
   */
  private static Connection connectionFrom(DataSource listenSource) throws SQLException {
    Connection conn = listenSource.getConnection();
    if (conn == null) {
      throw new SQLException(
          "The LISTEN data source " + listenSource + " returned no connection", "08003");
    }
    return conn;
  }

  /**
   * The PostgreSQL connection behind {@code conn}, which delivers the notifications; a connection
   * that unwraps to {@code null} fails the attempt as a lost connection would.
   */
  private static PGConnection notificationsOf(Connection conn) throws SQLException {
    PGConnection pgConn = conn.unwrap(PGConnection.class);
    if (pgConn == null) {
      throw new SQLException(
          "The LISTEN connection " + conn + " unwraps to no PostgreSQL connection", "08003");
    }
    return pgConn;
  }

  /**
   * Returns the data source to draw the LISTEN connection from. A {@link HikariDataSource} gets a
   * dedicated single-connection pool so the long-lived LISTEN connection never occupies a shared
   * pool slot; a {@link ListenDataSource} is one already and any other data source is used directly
   * (see the class documentation).
   */
  private DataSource resolveListenSource() {
    if (dataSource instanceof HikariDataSource && !(dataSource instanceof ListenDataSource)) {
      HikariDataSource dedicated = PostgresNotificationSubscription.createListenPool(dataSource);
      dedicatedListenDataSource = dedicated;
      return dedicated;
    }
    return dataSource;
  }

  /**
   * Records a reconnect attempt; the metrics are guarded ({@link GuardedMetrics}), so a metrics
   * failure never disrupts the listen loop.
   */
  private void recordReconnect() {
    metrics.recordListenerReconnect(channel);
  }

  /** Returns {@code false} if interrupted, or closed already. */
  private boolean sleep(long ms) {
    if (state.get() != State.RUNNING) {
      return false;
    }
    try {
      Thread.sleep(ms);
      return true;
    } catch (InterruptedException _) {
      Thread.currentThread().interrupt();
      return false;
    }
  }

  // Builder
  /**
   * Returns a new builder for a listener.
   *
   * @return a new builder
   */
  public static Builder builder() {
    return new Builder();
  }

  /** Collects the settings of a PgNotificationListener. */
  public static final class Builder {
    private DataSource dataSource;
    private Runnable onNotification;
    private String channel = DEFAULT_CHANNEL;
    private int maxReconnectAttempts = UNBOUNDED_RECONNECTS;
    private StreamRuneMetrics metrics = StreamRuneMetrics.NOOP;
    private long initialBackoffMs = DEFAULT_INITIAL_BACKOFF_MS;
    private long maxBackoffMs = DEFAULT_MAX_BACKOFF_MS;
    private long livenessProbeIntervalMs = DEFAULT_LIVENESS_PROBE_INTERVAL_MS;
    private long livenessProbeTimeoutMs = DEFAULT_LIVENESS_PROBE_TIMEOUT_MS;
    private long reconnectGraceMs = DEFAULT_RECONNECT_GRACE_MS;
    private long closeGraceMs = DEFAULT_CLOSE_GRACE_MS;
    private long closeJoinTimeoutMs = DEFAULT_CLOSE_JOIN_TIMEOUT_MS;
    private Runnable onListening = () -> {};

    /** Creates a builder with the default settings. */
    public Builder() {}

    /**
     * Sets the data source of the LISTEN connection.
     *
     * @param ds the data source of the LISTEN connection
     * @return this builder
     */
    public Builder dataSource(DataSource ds) {
      this.dataSource = ds;
      return this;
    }

    /**
     * Sets the callback run when notifications arrive.
     *
     * @param r the callback run when notifications arrive
     * @return this builder
     */
    public Builder onNotification(Runnable r) {
      this.onNotification = r;
      return this;
    }

    /**
     * Sets the channel to listen on.
     *
     * @param channel the channel to listen on
     * @return this builder
     */
    public Builder channel(String channel) {
      this.channel = channel;
      return this;
    }

    /**
     * Sets the consecutive connection failures at which the listener stops. Defaults to {@link
     * #UNBOUNDED_RECONNECTS} — reconnect forever so a transient outage never kills the push path
     * permanently. Set a finite positive value for fail-fast/testing behavior.
     *
     * @param maxReconnectAttempts the number of consecutive connection failures at which the
     *     listener stops ({@code 0} and {@code 1} both stop it at the first one), or {@link
     *     #UNBOUNDED_RECONNECTS}
     * @return this builder
     */
    public Builder maxReconnectAttempts(int maxReconnectAttempts) {
      this.maxReconnectAttempts = maxReconnectAttempts;
      return this;
    }

    /**
     * Sets the metrics collector for the reconnect meter. Optional; defaults to {@link
     * StreamRuneMetrics#NOOP}, which records nothing.
     *
     * @param metrics the metrics; not {@code null}
     * @return this builder
     */
    public Builder metrics(StreamRuneMetrics metrics) {
      this.metrics = Objects.requireNonNull(metrics, "metrics is required");
      return this;
    }

    /**
     * Overrides the reconnect backoff bounds. Package-private: production uses the 500 ms → 10 s
     * defaults; tests use a small backoff so the resilience path can be exercised quickly.
     */
    Builder backoff(long initialMs, long maxMs) {
      this.initialBackoffMs = initialMs;
      this.maxBackoffMs = maxMs;
      return this;
    }

    /**
     * Overrides the liveness probe: the silence after which the LISTEN connection is probed and how
     * long the probe may wait for its answer. Package-private: production uses 10 s and 5 s; tests
     * use short values so a silent connection loss is detected quickly.
     */
    Builder livenessProbe(long intervalMs, long timeoutMs) {
      this.livenessProbeIntervalMs = intervalMs;
      this.livenessProbeTimeoutMs = timeoutMs;
      return this;
    }

    /**
     * Overrides the reconnect grace of {@link PgNotificationListener#isPushPathLive()}.
     * Package-private: production uses 30 s.
     */
    Builder reconnectGrace(long graceMs) {
      this.reconnectGraceMs = graceMs;
      return this;
    }

    /**
     * Overrides how long {@link PgNotificationListener#close()} lets the listen thread stop on its
     * own before it aborts the connection, and how long it waits in all. Package-private:
     * production uses 3 s and 30 s.
     */
    Builder closeBounds(long graceMs, long joinTimeoutMs) {
      this.closeGraceMs = graceMs;
      this.closeJoinTimeoutMs = joinTimeoutMs;
      return this;
    }

    /**
     * Runs {@code callback} on the listen thread each time a LISTEN takes effect, the first one and
     * every one after a reconnect: the notifications sent while none was registered are lost, so
     * the callback is where a listener that needs them reads instead. Package-private; the default
     * does nothing.
     */
    Builder onListening(Runnable callback) {
      this.onListening = callback;
      return this;
    }

    /**
     * Builds the listener. It is not started.
     *
     * @return the listener, not yet started
     * @throws IllegalArgumentException if the data source or the callback is missing, the channel
     *     is not a plain identifier, or {@code maxReconnectAttempts} is negative and not {@link
     *     #UNBOUNDED_RECONNECTS}
     */
    public PgNotificationListener build() {
      return new PgNotificationListener(
          dataSource,
          onNotification,
          channel,
          maxReconnectAttempts,
          metrics,
          initialBackoffMs,
          maxBackoffMs,
          livenessProbeIntervalMs,
          livenessProbeTimeoutMs,
          reconnectGraceMs,
          closeGraceMs,
          closeJoinTimeoutMs,
          onListening);
    }
  }
}
