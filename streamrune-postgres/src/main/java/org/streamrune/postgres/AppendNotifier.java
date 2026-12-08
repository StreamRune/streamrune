package org.streamrune.postgres;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.time.Duration;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import java.util.function.LongSupplier;
import javax.sql.DataSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.streamrune.core.types.GlobalOffset;

/**
 * Sends the {@code NOTIFY streamrune_events} that wakes listeners after an append, at most once per
 * {@link #INTERVAL} per store and outside the append's latency.
 *
 * <p>A committed append records its last offset ({@link #committed}) and returns. One virtual
 * thread, the flusher, waits until the interval since the previous NOTIFY has passed (no wait when
 * it already has, so an idle store wakes its listeners at once), sends one {@code pg_notify} whose
 * payload is the newest recorded offset, and ends when nothing newer was recorded meanwhile. A
 * NOTIFY commits under a lock that is global to the PostgreSQL instance, and a channel with too
 * many of them keeps its listeners from catching up; the interval bounds both.
 *
 * <p><b>No commit is lost while sends succeed.</b> {@link #committed} records the offset first and
 * tries to take {@link #flushing} second; the flusher clears {@link #flushing} first and looks for
 * a newer offset second. So a commit that finds the flag taken is seen by that flusher, either by
 * its read before the send or by its look after the clear.
 *
 * <p><b>Best effort.</b> A failed attempt (no connection, a failed statement, a refused thread) is
 * dropped with one DEBUG line and not repeated: polling is the delivery guarantee, and the next
 * commit notifies again. Commits that arrived during the failed attempt get their own attempt, an
 * interval later, so a broken pool is tried at most once per interval. An {@link Error} of an
 * attempt ends the flusher's thread and reaches its uncaught exception handler; the next commit
 * starts another flusher.
 *
 * <p>There is nothing to close: a flusher runs on a daemon thread, ends when nothing is left to
 * send, holds no connection while it waits, and borrows one for each NOTIFY.
 */
final class AppendNotifier {

  /** The shortest time between two NOTIFYs of one store. */
  static final Duration INTERVAL = Duration.ofMillis(20);

  /** The name of the flusher's thread. */
  static final String THREAD_NAME = "streamrune-append-notify";

  private static final Logger log = LoggerFactory.getLogger(AppendNotifier.class);

  private static final String NOTIFY_NEW_EVENTS = "SELECT pg_notify('streamrune_events', ?)";

  private final DataSource dataSource;
  private final StatementTimeout timeout;
  private final long intervalNanos;
  private final LongSupplier nanoTime;
  private final Consumer<Duration> sleep;
  private final Executor starter;

  /** The highest committed offset recorded; only grows. */
  private final AtomicLong newest = new AtomicLong();

  /** Whether a flusher is running or about to start. */
  private final AtomicBoolean flushing = new AtomicBoolean();

  /**
   * When the last attempt ended. Only the holder of {@link #flushing} reads and writes it; volatile
   * because the JVM may still run a flusher whose start it reported as failed.
   */
  private volatile long lastAttempt;

  AppendNotifier(DataSource dataSource, StatementTimeout timeout) {
    this(dataSource, timeout, INTERVAL.toNanos(), System::nanoTime, AppendNotifier::sleep);
  }

  AppendNotifier(
      DataSource dataSource,
      StatementTimeout timeout,
      long intervalNanos,
      LongSupplier nanoTime,
      Consumer<Duration> sleep) {
    this(dataSource, timeout, intervalNanos, nanoTime, sleep, AppendNotifier::startThread);
  }

  /** As the five-argument constructor, with {@code starter} in place of a new virtual thread. */
  AppendNotifier(
      DataSource dataSource,
      StatementTimeout timeout,
      long intervalNanos,
      LongSupplier nanoTime,
      Consumer<Duration> sleep,
      Executor starter) {
    this.dataSource = dataSource;
    this.timeout = timeout;
    this.intervalNanos = intervalNanos;
    this.nanoTime = nanoTime;
    this.sleep = sleep;
    this.starter = starter;
    this.lastAttempt = nanoTime.getAsLong() - intervalNanos;
  }

  /**
   * Records that an append committed up to {@code last} and starts a flusher unless one is running.
   * Called once the append has given its connection back.
   *
   * <p>It makes no call that can block, and a refused thread start is dropped, the {@link
   * OutOfMemoryError} of a JVM that can start no thread included: the append is committed and is
   * not reported as failed for a wake-up. Any other {@link Error} propagates, as an {@code Error}
   * of the append's own cleanup after the commit does.
   *
   * @param last the last global offset of the append
   */
  void committed(GlobalOffset last) {
    newest.accumulateAndGet(last.value(), Math::max);
    if (!flushing.compareAndSet(false, true)) {
      return;
    }
    boolean started = false;
    try {
      starter.execute(this::flush);
      started = true;
    } catch (RuntimeException | OutOfMemoryError refused) {
      // Error exemption (post-commit signal isolation, OutOfMemoryError included).
      dropped(refused);
    } finally {
      if (!started) {
        flushing.set(false);
      }
    }
  }

  /** The flusher: one wait and one attempt per round, until a round finds nothing newer. */
  private void flush() {
    long attempted;
    do {
      attempted = attempt();
    } while (newest.get() > attempted && flushing.compareAndSet(false, true));
  }

  /**
   * Waits out the interval, sends the newest offset and gives {@link #flushing} back.
   *
   * @return the offset the attempt was for, sent or not
   */
  private long attempt() {
    long offset = newest.get();
    try {
      long wait = intervalNanos - (nanoTime.getAsLong() - lastAttempt);
      if (wait > 0L) {
        sleep.accept(Duration.ofNanos(wait));
      }
      offset = newest.get();
      send(offset);
    } catch (Exception failure) {
      dropped(failure);
    } finally {
      lastAttempt = nanoTime.getAsLong();
      flushing.set(false);
    }
    return offset;
  }

  /**
   * Sends one NOTIFY in autocommit. A connection handed out in manual commit is switched, and put
   * back before it is returned.
   */
  private void send(long offset) throws SQLException {
    try (Connection conn = dataSource.getConnection()) {
      boolean autoCommit = conn.getAutoCommit();
      if (!autoCommit) {
        conn.setAutoCommit(true);
      }
      try (PreparedStatement ps = conn.prepareStatement(NOTIFY_NEW_EVENTS)) {
        timeout.applyTo(ps);
        ps.setString(1, Long.toString(offset));
        ps.execute();
      } finally {
        if (!autoCommit) {
          restoreManualCommit(conn);
        }
      }
    }
  }

  /** Restores manual commit; a failure is dropped, so it cannot replace what the send threw. */
  private static void restoreManualCommit(Connection conn) {
    try {
      conn.setAutoCommit(false);
    } catch (SQLException | RuntimeException failure) {
      dropped(failure);
    }
  }

  private static void dropped(Throwable failure) {
    log.debug(
        "A NOTIFY for new events failed; the next commit notifies again, and polling delivers: {}",
        failure.toString());
  }

  /**
   * Starts {@code flusher} on a virtual thread that inherits nothing from the appending thread: no
   * inheritable thread locals, and the context class loader of the framework, not the caller's.
   */
  private static void startThread(Runnable flusher) {
    Thread thread =
        Thread.ofVirtual()
            .name(THREAD_NAME)
            .inheritInheritableThreadLocals(false)
            .unstarted(flusher);
    thread.setContextClassLoader(AppendNotifier.class.getClassLoader());
    thread.start();
  }

  /** Sleeps; an interrupt of the flusher's thread ends the wait early and is consumed. */
  static void sleep(Duration duration) {
    try {
      Thread.sleep(duration);
    } catch (InterruptedException _) {
      // Nobody else owns this thread, and a socket call with the flag set would fail at once: the
      // NOTIFY goes out early instead of not at all.
    }
  }
}
