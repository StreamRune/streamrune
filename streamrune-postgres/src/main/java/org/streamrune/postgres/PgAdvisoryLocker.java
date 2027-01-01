package org.streamrune.postgres;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import com.zaxxer.hikari.metrics.MetricsTrackerFactory;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import javax.sql.DataSource;
import org.streamrune.core.AggregateLocker;
import org.streamrune.core.LockException;
import org.streamrune.core.tracing.SpanAttributes;
import org.streamrune.core.tracing.SpanKind;
import org.streamrune.core.tracing.StreamRuneTracing;
import org.streamrune.core.tracing.TraceAttributes;
import org.streamrune.core.tracing.TraceScope;
import org.streamrune.core.tracing.TracingArea;
import org.streamrune.core.types.LogSanitizer;
import org.streamrune.core.types.StreamId;
import org.streamrune.runtime.GuardedTracing;
import org.streamrune.runtime.jdbc.Connections;

/**
 * PostgreSQL advisory-lock based {@link AggregateLocker}. Uses transaction-scoped advisory locks
 * ({@code pg_advisory_xact_lock}) to prevent concurrent modification of the same stream across
 * multiple application instances. The lock key is a 64-bit hash of the stream's {@code type:id}
 * text, so two aggregate types sharing an id value take independent locks.
 *
 * <p>Waiting happens <em>inside</em> PostgreSQL: the lock call blocks server-side and {@code SET
 * LOCAL lock_timeout} bounds the wait. This avoids the pathology of a client-side retry loop that
 * sleeps while holding both a pooled connection and an open transaction (pool exhaustion, vacuum
 * xmin hold-back) and wakes the waiter the moment the lock is released instead of on the next poll.
 * A {@link Duration#ZERO} timeout means "try once, do not wait" and uses {@code
 * pg_try_advisory_xact_lock}.
 *
 * <p>The returned {@link AutoCloseable} commits the transaction and closes the connection, which
 * releases the advisory lock.
 *
 * <p><b>Connection budgeting — use a dedicated lock pool.</b> The lock connection is held open for
 * the <em>entire</em> command, and inside that held lock the command bus calls {@code
 * eventStore.load()} and {@code eventStore.append()}, each of which borrows <em>another</em>
 * connection. So every in-flight command needs two connections concurrently. If the locker draws
 * its connection from the <em>same</em> pool the event store uses, then at ~half the pool size in
 * concurrent commands the pool deadlocks: each command holds a lock connection and all block
 * waiting for a second connection that no one can release (a hold-and-wait herd stall that surfaces
 * as connection-timeout failures under load). Prefer a dedicated pool — {@link
 * #withDedicatedPool(DataSource)} for a pool of any library the application builds, or the HikariCP
 * convenience {@link #withDedicatedPool(String, String, String, int)} — which backs the locker with
 * its own small pool so lock connections never compete with the event store's load/append
 * connections — the event-store pool then needs to cover only concurrent load/append (size ≈
 * concurrent commands), not 2× that. If you instead pass the shared event-store {@link DataSource}
 * to {@link #PgAdvisoryLocker(DataSource)}, size that pool for at least 2× the expected concurrent
 * command throughput. {@link #applicationPoolConnectionsPerLock()} reports which of the two a
 * locker is (1 over the application's {@code DataSource}, 0 with a dedicated pool), and the saga
 * connection budget reads it.
 *
 * <p><b>A nested dispatch on a DIFFERENT aggregate needs one more lock connection.</b> {@code
 * VirtualThreadCommandBus} is reentrant on the SAME thread for the SAME aggregate — a follow-up
 * command an INLINE process-manager projection dispatches from inside {@code after()} against the
 * aggregate it is already processing never calls this locker again, so it costs nothing extra. But
 * a follow-up against a DIFFERENT aggregate is a genuinely independent acquisition: it checks out a
 * SECOND lock connection while the outer one is still held for the whole duration of the outer
 * command (including its own {@code after()} phase), so that in-flight command now needs THREE
 * connections concurrently (two lock, one event-store), not the two the paragraph above budgets
 * for. Size the dedicated lock pool with that in mind for any deployment that dispatches
 * cross-aggregate commands from INLINE projections — or register those process managers
 * CONTINUOUS/SCHEDULED instead, where there is no held outer lock to nest under.
 *
 * <p>A locker built with {@link #withDedicatedPool} owns its pool and must be {@link #close()
 * closed} to release it. A locker built from a caller-supplied {@link DataSource} does not own that
 * pool, so {@link #close()} is a no-op.
 *
 * <p>{@link #traced(StreamRuneTracing)} returns the locker that starts the span {@value
 * TraceAttributes#LOCK_ACQUIRE} around each acquisition when the {@link TracingArea#LOCK} area is
 * on.
 */
public final class PgAdvisoryLocker implements AggregateLocker, AutoCloseable {

  /** PostgreSQL SQLSTATE for "lock_not_available" (raised when lock_timeout expires). */
  private static final String LOCK_NOT_AVAILABLE = "55P03";

  private static final Duration DEFAULT_TIMEOUT = Duration.ofSeconds(30);

  private final DataSource dataSource;

  /**
   * The pool this locker owns and closes, or {@code null} when the {@link DataSource} was supplied
   * by the caller (who owns its lifecycle) or is not {@link AutoCloseable}. Only set by {@link
   * #withDedicatedPool}.
   */
  private final AutoCloseable ownedPool;

  /** Whether the owned pool was closed; shared with the lockers {@link #traced} returns. */
  private final AtomicBoolean closed;

  private final StreamRuneTracing tracing;

  /** Whether {@link #tracing} records the lock area, read once. */
  private final boolean traced;

  /**
   * Whether the locker's connections come from a pool built for it alone, which is what {@link
   * #withDedicatedPool} says; not the same as owning the pool, which a pool that is not {@link
   * AutoCloseable} does not allow the locker to do.
   */
  private final boolean dedicatedPool;

  /**
   * Creates a locker on the data source.
   *
   * @param dataSource the data source of the locker
   */
  public PgAdvisoryLocker(DataSource dataSource) {
    this(dataSource, null, false);
  }

  private PgAdvisoryLocker(DataSource dataSource, AutoCloseable ownedPool, boolean dedicatedPool) {
    this(dataSource, ownedPool, dedicatedPool, new AtomicBoolean(), StreamRuneTracing.NOOP);
  }

  private PgAdvisoryLocker(
      DataSource dataSource,
      AutoCloseable ownedPool,
      boolean dedicatedPool,
      AtomicBoolean closed,
      StreamRuneTracing tracing) {
    if (dataSource == null) {
      throw new IllegalArgumentException("dataSource is required");
    }
    this.dataSource = dataSource;
    this.ownedPool = ownedPool;
    this.dedicatedPool = dedicatedPool;
    this.closed = closed;
    this.tracing = GuardedTracing.of(tracing);
    this.traced = this.tracing.enabled(TracingArea.LOCK);
  }

  /**
   * A locker on the same connections that starts the span {@value TraceAttributes#LOCK_ACQUIRE}
   * around each acquisition through {@code tracing}, when its {@link TracingArea#LOCK} area is on.
   * The span carries the stream and the outcome: {@code ACQUIRED}, or {@code TIMEOUT} when another
   * session holds the lock past the timeout (an expected outcome, not an error). Any other failure
   * records the exception.
   *
   * <p>The returned locker shares this locker's pool: it owns the pool when this one does, and
   * closing either of the two closes it once. Use the returned locker in place of this one:
   *
   * <pre>{@code
   * PgAdvisoryLocker locker =
   *     PgAdvisoryLocker.withDedicatedPool(jdbcUrl, user, password, 10).traced(tracing);
   * }</pre>
   *
   * <p>A tracing that throws never fails an acquisition: the failure is logged. It is counted in
   * {@code streamrune.tracing.failures} only when {@code tracing} already counts — the tracing bean
   * of an integration does; this method takes no metrics of its own.
   *
   * @param tracing the tracing; {@link StreamRuneTracing#NOOP} traces nothing
   * @return a locker that traces through {@code tracing}
   * @throws NullPointerException if {@code tracing} is {@code null}
   */
  public PgAdvisoryLocker traced(StreamRuneTracing tracing) {
    Objects.requireNonNull(tracing, "tracing is required");
    return new PgAdvisoryLocker(dataSource, ownedPool, dedicatedPool, closed, tracing);
  }

  /**
   * Creates a locker backed by a connection pool the application built for it alone, of any pool
   * library: the locker needs only connections. The pool is dedicated to the locker, separate from
   * the event store's pool, for the reason the class javadoc gives; size it for the expected
   * maximum number of concurrent in-flight commands, and let it fail a borrow after a bounded wait
   * rather than queue forever. A HikariCP pool serves a burst without growing only up to its {@code
   * minimumIdle}, whatever its maximum, as {@link #withDedicatedPool(String, String, String, int)}
   * explains: set {@code minimumIdle} to the burst that must not wait, or use a pool library whose
   * growth opens a connection for every waiting borrower.
   *
   * <p>The returned locker <em>owns</em> the pool: {@link #close()} closes it when it is {@link
   * AutoCloseable}. Hand it the application's own pool and that pool is closed with the locker; use
   * {@link #PgAdvisoryLocker(DataSource)} for a pool the locker must not close. A locker built by
   * that constructor is counted as holding its lock connection in the application's pool, whatever
   * pool it was given; build it with this method to be counted as dedicated.
   *
   * @param pool the dedicated pool, on the database the event store uses (required)
   * @return a locker backed by {@code pool}
   * @throws IllegalArgumentException if {@code pool} is null
   */
  public static PgAdvisoryLocker withDedicatedPool(DataSource pool) {
    if (pool == null) {
      throw new IllegalArgumentException("pool is required");
    }
    return new PgAdvisoryLocker(
        pool, pool instanceof AutoCloseable closeable ? closeable : null, true);
  }

  /**
   * Creates a locker backed by its <em>own</em> dedicated connection pool, separate from the event
   * store's pool, so lock connections never compete with load/append connections. This is the
   * recommended way to run {@code PgAdvisoryLocker} in a multi-instance deployment: with a
   * dedicated lock pool, the event-store pool needs to cover only concurrent load/append work
   * rather than 2× the concurrent command count.
   *
   * <p>The returned locker <em>owns</em> the pool and must be {@link #close() closed} to release
   * it. The pool reports to no metrics tracker; {@link #withDedicatedPool(String, String, String,
   * int, MetricsTrackerFactory)} takes one.
   *
   * <p>This overload and the next build a HikariCP pool, the pool library this module depends on,
   * as a convenience; {@link #withDedicatedPool(DataSource)} takes a pool built with any library.
   *
   * <p><b>A fixed-size pool.</b> The pool opens {@code maxPoolSize} connections and keeps them
   * open, whether commands hold locks or not: a replica holds {@code maxPoolSize} connections of
   * PostgreSQL's {@code max_connections} for its locks at rest as under load, so budget them in
   * full. The pool does not grow on demand because HikariCP cannot be relied on to grow it under a
   * burst. A pool below its maximum opens one connection per borrower that finds no idle one, and
   * decides whether to ask for it from a count of waiting borrowers each one read when it arrived,
   * against the connection requests already queued; when the borrowers of a burst ask in another
   * order than they arrived, the pool asks for fewer connections than they wait for. The borrower
   * left over gets a connection when a command returns one, when a later borrower asks for one, or
   * when the pool's housekeeping, every 30 seconds, tops the idle connections up to the minimum. If
   * none of these happens within the 10-second connection timeout, its acquisition fails with a
   * {@code LockException} while the pool is below its maximum; the command bus retries it under its
   * default retry policy, the retry opens the missing connection, and the command completes about
   * ten seconds late. A pool that keeps its maximum open never grows: it replaces a connection it
   * retires by its idle count, which this race does not touch.
   *
   * <p>To hold fewer connections at rest, pass a pool of your own to {@link
   * #withDedicatedPool(DataSource)}. A HikariCP pool serves a burst without growing only up to its
   * {@code minimumIdle}, and a larger {@code maximumPoolSize} does not change that: set {@code
   * minimumIdle} to the largest burst that must not wait and {@code maximumPoolSize} above it as
   * headroom, and a burst beyond {@code minimumIdle} can leave one command waiting as described
   * above. Or use a pool library whose growth opens a connection for every waiting borrower.
   *
   * <p><b>Keepalive.</b> The pool checks each idle connection once a minute, so a firewall or load
   * balancer that drops idle TCP connections (often after four minutes) does not leave dead ones
   * for a command to draw; that costs {@code maxPoolSize} short round trips a minute.
   *
   * @param jdbcUrl the JDBC URL of the same database the event store uses (required)
   * @param username the database username (may be null if encoded in the URL)
   * @param password the database password (may be null if encoded in the URL)
   * @param maxPoolSize the size of the dedicated lock pool, which keeps that many connections open;
   *     size it for the expected maximum number of concurrent in-flight commands (must be >= 1)
   * @return a locker backed by a dedicated pool
   */
  public static PgAdvisoryLocker withDedicatedPool(
      String jdbcUrl, String username, String password, int maxPoolSize) {
    return withDedicatedPool(jdbcUrl, username, password, maxPoolSize, null);
  }

  /**
   * {@link #withDedicatedPool(String, String, String, int)}, with the dedicated pool, named {@code
   * streamrune-advisory-lock}, reporting to {@code metricsTrackerFactory}, HikariCP's metrics SPI.
   * An application passes {@code new MicrometerMetricsTrackerFactory(registry)} to get {@code
   * hikaricp.connections.*} tagged with the pool name; without a tracker the lock pool's saturation
   * shows only as failed lock acquisitions (a {@code LockException} after the pool's 10-second
   * connection timeout).
   *
   * @param jdbcUrl the JDBC URL of the same database the event store uses (required)
   * @param username the database username (may be null if encoded in the URL)
   * @param password the database password (may be null if encoded in the URL)
   * @param maxPoolSize the size of the dedicated lock pool, which keeps that many connections open;
   *     size it for the expected maximum number of concurrent in-flight commands (must be >= 1)
   * @param metricsTrackerFactory the factory the pool creates its metrics tracker with, or {@code
   *     null} for none
   * @return a locker backed by a dedicated pool
   */
  public static PgAdvisoryLocker withDedicatedPool(
      String jdbcUrl,
      String username,
      String password,
      int maxPoolSize,
      MetricsTrackerFactory metricsTrackerFactory) {
    if (jdbcUrl == null || jdbcUrl.isBlank()) {
      throw new IllegalArgumentException("jdbcUrl is required");
    }
    if (maxPoolSize < 1) {
      throw new IllegalArgumentException("maxPoolSize must be >= 1, got " + maxPoolSize);
    }
    var config = new HikariConfig();
    config.setJdbcUrl(jdbcUrl);
    if (username != null) {
      config.setUsername(username);
    }
    if (password != null) {
      config.setPassword(password);
    }
    config.setMaximumPoolSize(maxPoolSize);
    // Fixed size: a HikariCP pool that grows on demand can open fewer connections than a burst of
    // borrowers waits for (see the method's javadoc), and a command that waits for the missing
    // one fails after the connection timeout below while the pool is under its maximum.
    config.setMinimumIdle(maxPoolSize);
    config.setPoolName("streamrune-advisory-lock");
    // Fail fast instead of queueing forever if the dedicated pool is itself exhausted.
    config.setConnectionTimeout(10_000);
    // A fixed-size pool keeps connections open that light traffic never touches, so check each one
    // every minute: a network device that drops idle connections must not leave dead ones behind.
    config.setKeepaliveTime(60_000);
    config.setMaxLifetime(1_800_000);
    if (metricsTrackerFactory != null) {
      config.setMetricsTrackerFactory(metricsTrackerFactory);
    }
    var pool = new HikariDataSource(config);
    return new PgAdvisoryLocker(pool, pool, true);
  }

  /**
   * {@inheritDoc}
   *
   * <p>1 for a locker over the application's {@link DataSource} ({@link
   * #PgAdvisoryLocker(DataSource)}): its lock connection comes from the pool the event store uses.
   * 0 for a locker built by {@link #withDedicatedPool}: its lock connections come from a pool of
   * its own. The constructor counts the pool it is given as the application's, even when it is a
   * pool the application built for locking alone. A {@link #traced} copy answers as its original.
   */
  @Override
  public int applicationPoolConnectionsPerLock() {
    return dedicatedPool ? 0 : 1;
  }

  /** The HikariCP pool this locker owns; for the tests of this package. */
  HikariDataSource dedicatedHikariPool() {
    if (!(ownedPool instanceof HikariDataSource pool)) {
      throw new IllegalStateException("this locker owns no HikariCP pool");
    }
    return pool;
  }

  /**
   * Closes the dedicated pool this locker owns, if any. A no-op for a locker built from a
   * caller-supplied {@link DataSource} (the caller owns that pool's lifecycle). Idempotent: the
   * pool is closed once.
   *
   * @throws IllegalStateException if closing the owned pool throws a checked exception (its cause)
   */
  @Override
  public void close() {
    if (ownedPool == null || !closed.compareAndSet(false, true)) {
      return;
    }
    try {
      ownedPool.close();
    } catch (RuntimeException e) {
      throw e;
    } catch (Exception e) {
      throw new IllegalStateException("could not close the dedicated lock pool", e);
    }
  }

  /**
   * {@inheritDoc}
   *
   * <p>A negative timeout replaced by a hardcoded 30-second default would BLOCK here, while {@code
   * LocalStripedLocker} — the auto-configured default — passes the same value to {@code tryLock}
   * and does not wait at all: one {@code streamrune.lock-timeout}, two behaviours, selected by
   * which locker happens to be wired. It is rejected here (before any connection is checked out, so
   * no pool slot can leak) and at boot by all three integrations. A {@code null} timeout still
   * falls back to that 30-second default: that is a programmatic-wiring omission, not an
   * operator-supplied value — no property binding can produce it.
   *
   * <p>A positive SUB-MILLISECOND timeout is rejected on the same terms, here and at boot.
   * Unchecked, it would survive every other test — positive, so not the negative arm; not {@code
   * isZero()}, so it would route to {@link #acquireBlocking} — where {@code toMillis()} truncates
   * it to {@code SET LOCAL lock_timeout = '0ms'}, PostgreSQL's spelling of DISABLED. A configured
   * 0.5 ms bound would become {@code pg_advisory_xact_lock} waiting forever, one pinned pool
   * connection per command thread, while the auto-configured {@code LocalStripedLocker} on the
   * identical value makes a single attempt. Rejection happens before {@code getConnection()} for
   * the same reason the negative arm does: nothing has been checked out, so no pool slot can leak.
   */
  @Override
  public AutoCloseable acquireLock(StreamId streamId, Duration timeout) {
    if (!traced || streamId == null) {
      return acquire(streamId, timeout, null);
    }
    TraceScope scope =
        tracing.start(
            TracingArea.LOCK,
            TraceAttributes.LOCK_ACQUIRE,
            SpanKind.INTERNAL,
            SpanAttributes.builder()
                .put(TraceAttributes.STREAM_ID, LogSanitizer.sanitizeForTrace(streamId.value()))
                .build());
    boolean[] timedOut = new boolean[1];
    AutoCloseable lock;
    try {
      lock = acquire(streamId, timeout, timedOut);
    } catch (Throwable notAcquired) {
      // Error exemption (trace then rethrow unchanged).
      // Nothing is held: acquire() returned the connection it checked out. The span ends with
      // the outcome, and the caller sees the acquisition's own failure whatever the span does.
      try {
        try {
          if (timedOut[0]) {
            scope.setAttribute(TraceAttributes.LOCK_OUTCOME, "TIMEOUT");
          } else {
            scope.recordError(notAcquired);
          }
        } finally {
          scope.close();
        }
      } catch (Throwable tracingFailure) {
        // Error exemption (trace then rethrow unchanged).
        if (tracingFailure != notAcquired) {
          notAcquired.addSuppressed(tracingFailure);
        }
      }
      throw notAcquired;
    }
    // The advisory lock is held from here on, on a connection of the lock pool in an open
    // transaction, and the caller does not have the handle yet: nothing below may leave this
    // method without either handing the handle over or closing it. A handle dropped here would
    // keep the stream locked for every replica and the connection out of the pool until this
    // process ends. The tracing is guarded: it throws nothing but a VirtualMachineError, which
    // reaches the caller; when anything is thrown here, the lock is released and the connection
    // returned first.
    try {
      try {
        scope.setAttribute(TraceAttributes.LOCK_OUTCOME, "ACQUIRED");
        scope.recordSuccess();
      } finally {
        scope.close();
      }
    } catch (Throwable afterAcquisition) {
      // Error exemption (cleanup then rethrow unchanged).
      releaseAfterFailure(lock, afterAcquisition);
      throw afterAcquisition;
    }
    return lock;
  }

  /** Releases {@code lock}, which the caller never received, before {@code failure} propagates. */
  private static void releaseAfterFailure(AutoCloseable lock, Throwable failure) {
    try {
      lock.close();
    } catch (Throwable releaseFailure) {
      // Error exemption (cleanup then rethrow unchanged).
      if (releaseFailure != failure) {
        failure.addSuppressed(releaseFailure);
      }
    }
  }

  /**
   * The acquisition. {@code timedOut}, when given, is set when the lock was not acquired because
   * another session holds it past the timeout.
   */
  private AutoCloseable acquire(StreamId streamId, Duration timeout, boolean[] timedOut) {
    if (timeout == null) {
      timeout = DEFAULT_TIMEOUT;
    }
    AggregateLocker.requireValidTimeout(timeout, "lock timeout");

    // Compute the hash BEFORE checking out a connection. It runs on the caller's
    // argument only, so a caller-bug NPE (null streamId) here can never leak a pool slot —
    // nothing has been checked out yet.
    long hash = hashStreamId(streamId.value());
    String sanitized = LogSanitizer.sanitizeForLog(streamId.value());

    Connection conn;
    try {
      conn = Connections.borrow(dataSource);
    } catch (SQLException e) {
      throw new LockException("Failed to acquire database connection for stream: " + sanitized, e);
    }
    // A single guard over EVERYTHING from setAutoCommit through the
    // successful lock releases the already-checked-out connection on ANY throwable, not just
    // SQLException — a RuntimeException from a proxying/instrumented pool's setAutoCommit (the arm
    // a catch of SQLException alone misses), or an Error (OOME, a lazy driver LinkageError)
    // from the lock attempt. Without this the pool slot leaks permanently and, after maxPoolSize
    // such events, the whole command path deadlocks long after the fault cleared.
    AutoCloseable handle;
    try {
      // The handle is built before the lock is asked for: nothing is allocated between the grant
      // of the lock and the return, so no Error there can drop a handle that holds the lock.
      handle = releaseHandle(conn);
      try {
        conn.setAutoCommit(false);
      } catch (SQLException e) {
        throw new LockException(
            "Failed to acquire database connection for stream: " + sanitized, e);
      }
      try {
        if (timeout.isZero()) {
          // Single non-blocking attempt — Duration.ZERO means "do not wait at all".
          if (!tryAcquireLock(conn, hash)) {
            markTimedOut(timedOut);
            throw new LockException(
                "Advisory lock for stream: " + sanitized + " is held by another session");
          }
        } else {
          acquireBlocking(conn, hash, timeout);
        }
      } catch (SQLException e) {
        if (LOCK_NOT_AVAILABLE.equals(e.getSQLState())) {
          markTimedOut(timedOut);
          throw new LockException(
              "Failed to acquire advisory lock for stream: "
                  + sanitized
                  + " within timeout: "
                  + timeout);
        }
        throw new LockException("Failed to execute advisory lock attempt", e);
      }
    } catch (Throwable t) {
      // Error exemption (cleanup then rethrow unchanged).
      // The connection was checked out; release it before propagating, whatever the throwable
      // (LockException from the inner catches, an escaped RuntimeException, or an Error).
      closeAfterFailure(conn, t);
      throw t;
    }

    return handle;
  }

  /**
   * The handle that releases the advisory lock: it commits the transaction that holds it, and when
   * the commit fails ends the transaction with a rollback. The connection goes back to the pool
   * however either fared. A rollback or close failure is suppressed on the commit failure, which
   * stays the one thrown.
   */
  private static AutoCloseable releaseHandle(Connection conn) {
    return () -> {
      try {
        conn.commit();
      } catch (Throwable commitFailure) {
        // Error exemption (cleanup then rethrow unchanged).
        endAfterCommitFailure(conn, commitFailure);
        throw commitFailure;
      }
      conn.close();
    };
  }

  /**
   * Ends the lock's transaction after its commit failed and returns the connection to the pool. The
   * transaction may still be open, and the lock with it, so it is rolled back here rather than left
   * to the pool. The connection is closed however the rollback fared; a rollback or close failure
   * is suppressed on {@code commitFailure}, which the caller rethrows.
   */
  private static void endAfterCommitFailure(Connection conn, Throwable commitFailure) {
    try {
      conn.rollback();
    } catch (Throwable rollbackFailure) {
      // Error exemption (cleanup then rethrow unchanged).
      if (rollbackFailure != commitFailure) {
        commitFailure.addSuppressed(rollbackFailure);
      }
    }
    try {
      conn.close();
    } catch (SQLException | RuntimeException closeFailure) {
      if (closeFailure != commitFailure) {
        commitFailure.addSuppressed(closeFailure);
      }
    }
  }

  private static void markTimedOut(boolean[] timedOut) {
    if (timedOut != null) {
      timedOut[0] = true;
    }
  }

  /**
   * Blocks server-side on {@code pg_advisory_xact_lock} with {@code lock_timeout} bounding the
   * wait. {@code SET LOCAL} scopes the timeout to this transaction only.
   *
   * <p>{@code lock_timeout = 0} means DISABLED to PostgreSQL, not "do not wait", so this method
   * must never emit it. The zero arm of the contract never reaches here (it routes to {@code
   * pg_try_advisory_xact_lock}) and {@link AggregateLocker#requireValidTimeout} has already
   * rejected everything positive below 1 ms, so {@code timeoutMs >= 1} holds — asserted rather than
   * clamped, because a clamp here would silently absorb a future caller that skipped the contract.
   * Package-private so that assertion can be exercised directly; it throws before touching {@code
   * conn}.
   */
  void acquireBlocking(Connection conn, long hash, Duration timeout) throws SQLException {
    long timeoutMs = Math.min(TimeUnit.MILLISECONDS.convert(timeout), Integer.MAX_VALUE);
    if (timeoutMs < AggregateLocker.MIN_TIMEOUT_MILLIS) {
      throw new IllegalStateException(
          "refusing to emit lock_timeout = '"
              + timeoutMs
              + "ms', which PostgreSQL reads as \"no timeout at all\"; the timeout contract"
              + " (AggregateLocker#requireValidTimeout) should have rejected "
              + timeout
              + " before this point");
    }
    try (Statement stmt = conn.createStatement()) {
      stmt.execute("SET LOCAL lock_timeout = '" + timeoutMs + "ms'");
    }
    try (PreparedStatement ps = conn.prepareStatement("SELECT pg_advisory_xact_lock(?)")) {
      ps.setLong(1, hash);
      ps.execute();
    }
  }

  /**
   * Attempts to acquire an advisory lock using pg_try_advisory_xact_lock without waiting. Returns
   * true if the lock was acquired, false otherwise.
   */
  private boolean tryAcquireLock(Connection conn, long hash) throws SQLException {
    try (PreparedStatement ps = conn.prepareStatement("SELECT pg_try_advisory_xact_lock(?)")) {
      ps.setLong(1, hash);
      try (ResultSet rs = ps.executeQuery()) {
        return rs.next() && rs.getBoolean(1);
      }
    }
  }

  /**
   * Rolls back and closes {@code conn} after {@code failure}, which the caller then throws. A
   * failure of either call, an {@code SQLException} or a runtime exception of a proxying or
   * instrumented pool, is suppressed on {@code failure} rather than thrown in its place.
   */
  private static void closeAfterFailure(Connection conn, Throwable failure) {
    if (conn == null) {
      return;
    }
    // close() must ALWAYS run, even when rollback() throws on a dead connection: a skipped close()
    // keeps the pool slot checked out until the process restarts. The finally returns the
    // connection to the pool however rollback() fares.
    try {
      conn.rollback(); // Release any held locks before closing
    } catch (SQLException | RuntimeException rollbackFailure) {
      // The connection is being discarded; a failed rollback is expected on a dead connection.
      suppressOn(failure, rollbackFailure);
    } finally {
      try {
        conn.close();
      } catch (SQLException | RuntimeException closeFailure) {
        // Best effort: the pool evicts a connection that fails to close.
        suppressOn(failure, closeFailure);
      }
    }
  }

  /** Suppresses {@code other} on {@code primary}, never a throwable on itself. */
  private static void suppressOn(Throwable primary, Throwable other) {
    if (other != primary) {
      primary.addSuppressed(other);
    }
  }

  /** FNV-1a 64-bit hash — better avalanche/collision resistance than polynomial hash. */
  private long hashStreamId(String text) {
    long hash = 0xcbf29ce484222325L;
    for (int i = 0; i < text.length(); i++) {
      hash ^= text.charAt(i);
      hash *= 0x100000001b3L;
    }
    return hash;
  }
}
