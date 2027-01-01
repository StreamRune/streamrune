package org.streamrune.runtime;

import java.util.OptionalLong;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import org.slf4j.Logger;

/**
 * {@code start()}, {@code stop()} and {@code reset()} of a runner that gives each projection a
 * thread, called from any thread in any order. A stop ends every thread of the start it meets, and
 * releases no later one.
 *
 * <p>Nothing of the application runs under the lock that a stop takes. A start asks its clock, its
 * processors and its metrics while it prepares the threads, and each of them can wait for a thread
 * that stops the runner, or stop it itself.
 */
final class ProjectionRunnerLifecycle {

  private final String runner;
  private final Logger logger;

  // Held by reset() for its whole rewind, and by start() for its claim: a start waits for a reset.
  private final Object resetLock = new Object();

  // Guards what follows. start() takes it inside resetLock; nothing takes them the other way round.
  private final Object lock = new Object();
  private volatile boolean started;
  // Counts the starts. A stop releases only the one whose threads it ended: another stop can have
  // ended them too, and the runner can run again by then.
  private long starts;
  private Start starting; // null: none in progress

  ProjectionRunnerLifecycle(String runner, Logger logger) {
    this.runner = runner;
    this.logger = logger;
  }

  /** A {@code start()} in progress. */
  final class Start {
    private final Thread by = Thread.currentThread();
    private final CountDownLatch over = new CountDownLatch(1);
    private boolean stopRequested;

    /**
     * Runs {@code begin}, which makes the thread of a projection known and starts it, unless a stop
     * has been requested.
     *
     * @return {@code false} when it has: the start begins nothing more
     */
    boolean launch(Runnable begin) {
      synchronized (lock) {
        if (stopRequested) {
          return false;
        }
        begin.run();
        return true;
      }
    }
  }

  /** Whether the runner is claimed: from its start until a stop has ended all of its threads. */
  boolean isStarted() {
    return started;
  }

  /**
   * Claims the runner and runs {@code launching}. When that fails, or a stop was requested
   * meanwhile, {@code stop} ends what it has begun.
   *
   * @throws IllegalStateException if the runner is started
   */
  void start(Consumer<Start> launching, Runnable stop) {
    Start start;
    synchronized (resetLock) {
      synchronized (lock) {
        if (started) {
          throw new IllegalStateException(runner + " already started");
        }
        started = true;
        starts++;
        start = new Start();
        starting = start;
      }
    }
    boolean complete = false;
    try {
      launching.accept(start);
      complete = true;
    } finally {
      boolean ends;
      synchronized (lock) {
        starting = null;
        ends = start.stopRequested || !complete;
      }
      start.over.countDown();
      if (ends) {
        stop.run();
      }
    }
  }

  /**
   * Begins a stop. One that meets a start in progress waits for it, at most {@code timeoutMs}; the
   * start launches nothing more and stops the runner itself when it ends. A stop from inside the
   * start, such as from a clock of the application, leaves it to that.
   *
   * @param take takes the threads of the start, all of them; runs under the lock
   * @return the start to {@link #release}; empty when there is nothing for this stop to end
   */
  OptionalLong beginStop(long timeoutMs, Runnable take) {
    Start inProgress;
    long toStop;
    synchronized (lock) {
      if (!started) {
        return OptionalLong.empty();
      }
      toStop = starts;
      inProgress = starting;
      if (inProgress == null) {
        take.run();
        return OptionalLong.of(toStop);
      }
      inProgress.stopRequested = true;
    }
    if (inProgress.by == Thread.currentThread() || !isOver(inProgress, timeoutMs)) {
      return OptionalLong.empty();
    }
    synchronized (lock) {
      if (!started || starts != toStop) {
        return OptionalLong.empty(); // the start has stopped the runner
      }
      take.run();
      return OptionalLong.of(toStop);
    }
  }

  private boolean isOver(Start inProgress, long timeoutMs) {
    try {
      if (inProgress.over.await(timeoutMs, TimeUnit.MILLISECONDS)) {
        return true;
      }
      logger.warn(
          "{} was stopped while it starts, and the start has not ended within {} ms; it begins no"
              + " further projection and stops the others when it ends",
          runner,
          timeoutMs);
    } catch (InterruptedException _) {
      Thread.currentThread().interrupt();
      logger.warn(
          "Interrupted while waiting for the start of {} to end; it begins no further projection"
              + " and stops the others when it ends",
          runner);
    }
    return false;
  }

  /**
   * Releases the runner for the next start, unless it has been started again since.
   *
   * @param stopped what {@link #beginStop} returned
   * @param cleanUp runs before, under the lock
   */
  void release(long stopped, Runnable cleanUp) {
    synchronized (lock) {
      if (started && starts == stopped) {
        cleanUp.run();
        started = false;
      }
    }
  }

  /**
   * Runs {@code reset} on a runner that is not started, and holds a start back meanwhile.
   *
   * @throws IllegalStateException with {@code refusal} if the runner is started
   */
  void whileStopped(Runnable reset, String refusal) {
    synchronized (resetLock) {
      if (started) {
        throw new IllegalStateException(refusal);
      }
      reset.run();
    }
  }
}
