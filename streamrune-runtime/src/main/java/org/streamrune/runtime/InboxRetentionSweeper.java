package org.streamrune.runtime;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.streamrune.core.CommandInbox;
import org.streamrune.core.StopSignal;
import org.streamrune.core.StreamRuneMetrics;
import org.streamrune.runtime.health.RelayComponentNames;

/**
 * Background sweeper that prunes command-inbox rows processed before a configured retention window.
 *
 * <p>Runs on a virtual thread ({@link Thread#ofVirtual()}). Call {@link #start()} to begin sweeping
 * and {@link #close()} to stop the thread.
 *
 * <p>If {@code maxAge} is zero or negative, retention is disabled: {@link #start()} is a no-op and
 * {@link CommandInbox#deleteProcessedBefore} is never called.
 *
 * <p>The retention window must exceed the maximum at-least-once redelivery horizon so a pruned key
 * cannot re-admit a duplicate. The recommended default is 7 days — comfortably beyond typical
 * broker redelivery and subscription replay windows.
 *
 * <p><b>Resilience:</b> a failure of the sweep cycle is logged and retried with capped exponential
 * backoff — it never silently kills the sweeper thread. An {@link Error} does end the thread; it is
 * logged by the poll loop, and this sweeper's {@link RetentionSweeper} liveness reports it DOWN
 * through {@link BackgroundRelayHealthContributor#registerRetentionSweeper}.
 *
 * <p><b>Testing:</b> {@link #sweepOnce(StopSignal)} is package-private to allow tests to invoke one
 * sweep cycle synchronously without starting a background thread.
 */
public final class InboxRetentionSweeper implements RetentionSweeper {

  private static final Logger LOG = LoggerFactory.getLogger(InboxRetentionSweeper.class);

  /** Component and thread name; also what {@link #name()} reports. */
  private static final String NAME = RelayComponentNames.INBOX_RETENTION_SWEEPER;

  private final CommandInbox inbox;
  private final Duration maxAge;
  private final Clock clock;
  private final StreamRuneMetrics metrics;
  private final RetentionSweepLoop loop;

  /**
   * Creates a retention sweeper. Its {@link #close()} waits up to 30 seconds for a sweep in flight.
   *
   * @param inbox the command inbox to prune (required)
   * @param maxAge how far back to keep processed entries; zero or negative disables retention
   * @param interval how often to sweep; must be positive
   * @param clock the clock the cutoff instant is computed from (required)
   * @param metrics metrics collector (required; pass {@link StreamRuneMetrics#NOOP} to disable)
   */
  public InboxRetentionSweeper(
      CommandInbox inbox,
      Duration maxAge,
      Duration interval,
      Clock clock,
      StreamRuneMetrics metrics) {
    this(inbox, maxAge, interval, clock, metrics, StopTimeouts.DEFAULT);
  }

  /**
   * Creates a retention sweeper.
   *
   * @param inbox the command inbox to prune (required)
   * @param maxAge how far back to keep processed entries; zero or negative disables retention
   * @param interval how often to sweep; must be positive
   * @param clock the clock the cutoff instant is computed from (required)
   * @param metrics metrics collector (required; pass {@link StreamRuneMetrics#NOOP} to disable)
   * @param stopTimeout how long {@link #close()} waits for a sweep in flight before it gives up
   *     with a WARN
   * @throws IllegalArgumentException if {@code interval} is not positive, or if {@code stopTimeout}
   *     is {@code null} or less than one millisecond
   */
  public InboxRetentionSweeper(
      CommandInbox inbox,
      Duration maxAge,
      Duration interval,
      Clock clock,
      StreamRuneMetrics metrics,
      Duration stopTimeout) {
    Objects.requireNonNull(inbox, "inbox is required");
    Objects.requireNonNull(maxAge, "maxAge is required");
    Objects.requireNonNull(interval, "interval is required");
    Objects.requireNonNull(clock, "clock is required");
    Objects.requireNonNull(metrics, "metrics is required");
    if (interval.isZero() || interval.isNegative()) {
      throw new IllegalArgumentException(
          "interval must be positive (Duration.ZERO causes a tight spin loop)");
    }
    this.inbox = inbox;
    this.maxAge = maxAge;
    this.clock = clock;
    this.metrics = GuardedMetrics.of(metrics, "InboxRetentionSweeper");
    this.loop =
        new RetentionSweepLoop(
            InboxRetentionSweeper.class.getSimpleName(),
            NAME,
            interval,
            stopTimeout,
            this::sweepOnce);
  }

  /**
   * Starts the background virtual thread. start()/close() pairs are repeatable; may be restarted
   * after close(). When a sweep has closed the sweeper itself and a close() from another thread
   * waits for that sweep, start() waits for that close(), for up to its stop timeout.
   *
   * <p>If retention is disabled ({@code maxAge} is zero or negative) this method logs a message and
   * returns immediately without starting a thread.
   *
   * @throws IllegalStateException if already started, or if called on the sweep thread while
   *     another thread closes the sweeper
   */
  @Override
  public void start() {
    boolean retentionEnabled = !maxAge.isZero() && !maxAge.isNegative();
    if (!loop.start(retentionEnabled)) {
      LOG.info(
          "Command inbox retention is disabled (maxAge={}); deleteProcessedBefore will never be"
              + " called",
          maxAge);
    }
  }

  /** {@inheritDoc} */
  @Override
  public String name() {
    return NAME;
  }

  /**
   * {@inheritDoc}
   *
   * <p>{@code false} when retention is disabled: {@link #start()} then launches no thread, and a
   * sweeper that never had a thread must not read as a dead one.
   */
  @Override
  public boolean isStarted() {
    return loop.isStarted();
  }

  /** What the health check reads of the loop, at one moment. */
  BackgroundLoop.State loopState() {
    return loop.state();
  }

  /** {@inheritDoc} */
  @Override
  public boolean isAlive() {
    return loop.isAlive();
  }

  /** {@inheritDoc} */
  @Override
  public int consecutiveFailures() {
    return loop.consecutiveFailures();
  }

  /**
   * Executes one sweep cycle synchronously. Package-private for testing; production code uses
   * {@link #start()}.
   *
   * @param stop passed to the store's retention delete, which stops before its next batch once the
   *     signal turns {@code true}; the rows already deleted are counted and recorded
   */
  void sweepOnce(StopSignal stop) {
    Instant cutoff = clock.instant().minus(maxAge);
    int deleted = inbox.deleteProcessedBefore(cutoff, stop);
    if (deleted > 0) {
      LOG.info(
          "Command inbox retention swept {} processed rows{}",
          deleted,
          RetentionSweepLoop.stoppedSuffix(stop));
      // The metrics are guarded: the delete already committed, and a metrics failure must not
      // escape sweepOnce(StopSignal) and kill the periodic driver that calls it.
      metrics.recordInboxSwept(deleted);
    }
  }

  /**
   * Stops the background thread and waits for a sweep in flight to return; start() may be called
   * again afterwards. A retention delete in flight stops before its next batch: its store consults
   * the sweep's {@link StopSignal}, so the wait covers the batch in flight, not the rest of the
   * purge. It returns once the sweep thread has ended, so nothing of this sweeper touches the store
   * any more, with two exceptions:
   *
   * <ul>
   *   <li>The wait ends after the stop timeout the constructor names (30 seconds by default), or by
   *       an interrupt of the closing thread. Both log a WARN, and the sweep may still be running.
   *       The sweeper stays started, so start() is refused until a later close() finds the thread
   *       ended. The timeout counts from the first close(); a later one waits for what is left of
   *       it, but for 1 s at least.
   *   <li>A close() on the sweep thread itself, from a store calling back, returns at once without
   *       a WARN while that sweep finishes, and the sweeper reads as stopped. A close() from
   *       another thread waits for that sweep, and the sweeps of a start() begin once it has ended.
   * </ul>
   *
   * <p>A close() that runs while another one waits, waits as well.
   */
  @Override
  public void close() {
    loop.close();
  }

  /** Asks for the stop that {@link #close()} asks for, and returns at once; a close() follows. */
  void askToStop() {
    loop.askToStop();
  }

  /** How long a close waits for the work in flight. */
  Duration stopTimeout() {
    return loop.stopTimeout();
  }

  /** Lowers the bound on the wait for a sweep in flight; for tests. */
  void closeJoinTimeoutMs(long millis) {
    loop.closeJoinTimeoutMs(millis);
  }
}
