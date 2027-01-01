package org.streamrune.runtime;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicBoolean;
import org.streamrune.core.StopSignal;

/**
 * What the retention sweepers share: the lifecycle of a {@link BackgroundLoop}, a start that
 * launches no thread while retention is disabled, and the stop signal of a sweep.
 *
 * <p>Each sweeper owns one and delegates its lifecycle methods to it; what a sweep does, whether
 * retention is enabled and what the sweeper logs stay in the sweeper. The thread and the poll
 * loop's failure and backoff log lines carry the sweeper's component name.
 *
 * <p><b>Stop:</b> every sweep receives a {@link StopSignal} that turns {@code true} once {@link
 * #close()} asks its thread to stop, or the thread is interrupted. The sweeper passes it to its
 * store's retention delete, which consults it before every batch, so a close during a long purge
 * waits for at most the batch in flight, not for the rest of the purge. A store that swallows the
 * interrupt (a connection pool that catches it while it waits for a connection, retries and clears
 * the flag) still sees the stop.
 *
 * <p><b>Resilience:</b> a {@link RuntimeException} from a sweep is retried with capped exponential
 * backoff, starting at the interval and capped at the larger of the interval and {@link
 * #MAX_FAILURE_BACKOFF}. An {@link Error} ends the thread, which {@link #isStarted()} and {@link
 * #isAlive()} then report as started but not alive.
 */
final class RetentionSweepLoop {

  /** The cap on the failure backoff, unless the interval is longer. */
  static final Duration MAX_FAILURE_BACKOFF = Duration.ofSeconds(60);

  private final BackgroundLoop loop;
  private volatile Duration stopTimeout;

  /** Whether a start with retention disabled holds the started guard. */
  private final AtomicBoolean startedDisabled = new AtomicBoolean(false);

  /**
   * Creates the loop of one sweeper; nothing runs until {@link #start(boolean)}.
   *
   * @param ownerClassName the sweeper's simple class name, for the message of a second start
   * @param name the component name: the thread's name and the poll loop's name in its log lines
   * @param interval the sleep between sweeps and the first failure backoff; validated positive by
   *     the sweeper
   * @param stopTimeout how long a close waits for a sweep in flight
   * @param sweep one sweep cycle, run on the loop's thread
   * @throws IllegalArgumentException if {@code stopTimeout} is {@code null} or less than one
   *     millisecond
   */
  RetentionSweepLoop(
      String ownerClassName, String name, Duration interval, Duration stopTimeout, Sweep sweep) {
    this.stopTimeout = StopTimeouts.require(stopTimeout);
    Duration maxBackoff =
        interval.compareTo(MAX_FAILURE_BACKOFF) > 0 ? interval : MAX_FAILURE_BACKOFF;
    this.loop =
        new BackgroundLoop(
            ownerClassName,
            name,
            "The " + name + " did not end its sweep",
            this::stopTimeout,
            goesOn -> new ResilientPollLoop(name, goesOn, () -> interval, interval, maxBackoff),
            run -> sweep.run(run::stopRequested));
  }

  /**
   * Claims the started guard and, when {@code retentionEnabled}, starts the sweep thread. A
   * disabled sweeper still holds the guard, so a second start fails the same way, and launches no
   * thread, so it never reads as started for health.
   *
   * @param retentionEnabled whether to launch the sweep thread
   * @return whether a thread was launched; {@code false} means retention is disabled
   * @throws IllegalStateException if already started, also while a close waits for the sweep
   */
  boolean start(boolean retentionEnabled) {
    loop.refuseIfStarted();
    if (retentionEnabled ? startedDisabled.get() : !startedDisabled.compareAndSet(false, true)) {
      throw loop.alreadyStarted();
    }
    if (retentionEnabled) {
      loop.start();
    }
    return retentionEnabled;
  }

  /**
   * Whether a sweep thread was launched and {@link #close()} has not seen it end; {@code false}
   * when disabled.
   */
  boolean isStarted() {
    return loop.isStarted();
  }

  /** What the health check reads of the loop, at one moment. */
  BackgroundLoop.State state() {
    return loop.state();
  }

  /** Whether the sweep thread is alive. */
  boolean isAlive() {
    return loop.isAlive();
  }

  /** The sweeps that failed in a row. */
  int consecutiveFailures() {
    return loop.pollLoop().consecutiveFailures();
  }

  /** Stops the sweep thread by the rules of {@link BackgroundLoop}, or ends a disabled start. */
  void close() {
    startedDisabled.set(false);
    loop.close();
  }

  /** Asks the sweep thread to stop, and returns at once; a close() follows. */
  void askToStop() {
    loop.askToStop();
  }

  /** How long a close waits for the work in flight. */
  Duration stopTimeout() {
    return stopTimeout;
  }

  /** Lowers the bound on the wait for a sweep in flight; for tests. */
  void closeJoinTimeoutMs(long millis) {
    this.stopTimeout = Duration.ofMillis(millis);
  }

  /**
   * The end of a sweeper's "swept" log line: names a purge that the stop signal may have cut short,
   * so an operator reading it knows the next sweep continues with the rest.
   *
   * @param stop the sweep's signal, read after the purge returned
   * @return {@code " before the sweeper stopped"} once the signal asks to stop, else empty
   */
  static String stoppedSuffix(StopSignal stop) {
    return stop.stopRequested() ? " before the sweeper stopped" : "";
  }

  /** One sweep cycle of a sweeper. */
  @FunctionalInterface
  interface Sweep {

    /**
     * Runs one sweep, passing {@code stop} to every store retention delete it calls.
     *
     * @param stop turns {@code true} once the sweeper is closed
     */
    void run(StopSignal stop);
  }
}
