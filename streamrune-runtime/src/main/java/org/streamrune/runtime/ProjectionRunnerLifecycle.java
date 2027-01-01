package org.streamrune.runtime;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import org.slf4j.Logger;

/**
 * {@code start()}, {@code stop()} and {@code reset()} of a runner that gives each projection a
 * thread, called from any thread in any order. A stop ends every thread of the start it meets, and
 * neither ends nor releases a later one.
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
  private volatile Start claimedBy; // null: released

  ProjectionRunnerLifecycle(String runner, Logger logger) {
    this.runner = runner;
    this.logger = logger;
  }

  /**
   * One {@code start()} and the projections it has begun, from its claim of the runner until a stop
   * has ended all of them. Every stop is bound to one: by the time it ends, another stop can have
   * ended the same threads, and the runner can run again.
   */
  final class Start {
    private final Thread by = Thread.currentThread();
    private final CountDownLatch over = new CountDownLatch(1);
    private boolean stopRequested;

    /**
     * Runs {@code publish}, which makes the prepared thread of a projection known to a stop, unless
     * one has been requested. The caller starts the thread next, outside the lock: the JDK can make
     * a thread of its own for that, which copies an {@code InheritableThreadLocal} of the
     * application. A stop in between tells the run to end before it begins, and waits for it once
     * the start is over.
     *
     * @return {@code false} when a stop has been requested: the start begins nothing more
     */
    boolean admit(Runnable publish) {
      synchronized (lock) {
        if (stopRequested) {
          return false;
        }
        publish.run();
        return true;
      }
    }

    /**
     * Requests a stop, after which the start begins nothing more, and takes what it has begun.
     *
     * @param take takes the threads, all there will be; runs under the lock
     * @return {@code false} when the runner is released from this start: there is nothing to end
     */
    boolean requestStop(Runnable take) {
      synchronized (lock) {
        if (claimedBy != this) {
          return false;
        }
        stopRequested = true;
        take.run();
        return true;
      }
    }

    /**
     * Whether the calling thread is inside the start, in a clock of the application for example.
     */
    boolean isInProgressHere() {
      return by == Thread.currentThread() && over.getCount() > 0;
    }

    /**
     * Waits until the start has returned or failed.
     *
     * @return {@code false} when it goes on after {@code timeoutMs}, or the wait was interrupted:
     *     it stops the runner itself when it ends
     */
    boolean awaitOver(long timeoutMs) {
      if (over.getCount() == 0) {
        return true; // also on an interrupted thread, where the wait would fail
      }
      try {
        if (over.await(timeoutMs, TimeUnit.MILLISECONDS)) {
          return true;
        }
        logger.warn(
            "{} was stopped while it starts, and the start has not ended within {} ms; it begins no"
                + " further projection and stops the runner itself when it ends",
            runner,
            timeoutMs);
      } catch (InterruptedException _) {
        Thread.currentThread().interrupt();
        logger.warn(
            "Interrupted while waiting for the start of {} to end; it begins no further projection"
                + " and stops the runner itself when it ends",
            runner);
      }
      return false;
    }

    /**
     * Releases the runner for the next start, unless another stop has. To be called once the start
     * is over and, after that, its threads have ended: one it has published can start until then.
     *
     * @param cleanUp runs before, under the lock
     */
    void release(Runnable cleanUp) {
      synchronized (lock) {
        if (claimedBy == this) {
          cleanUp.run();
          claimedBy = null;
        }
      }
    }
  }

  /** Whether the runner is claimed: from its start until a stop has ended all of its threads. */
  boolean isStarted() {
    return claimedBy != null;
  }

  /**
   * Claims the runner and runs {@code launching}. When that fails, or a stop was requested
   * meanwhile, {@code stop} ends what it has begun.
   *
   * @throws IllegalStateException if the runner is started
   */
  void start(Consumer<Start> launching, Consumer<Start> stop) {
    Start start;
    synchronized (resetLock) {
      synchronized (lock) {
        if (claimedBy != null) {
          throw new IllegalStateException(runner + " already started");
        }
        start = new Start();
        claimedBy = start;
      }
    }
    boolean complete = false;
    try {
      launching.accept(start);
      complete = true;
    } finally {
      boolean ends;
      synchronized (lock) {
        ends = start.stopRequested || !complete;
        start.over.countDown(); // a stop requested from here on does not need this one
      }
      if (ends) {
        stop.accept(start);
      }
    }
  }

  /** Runs {@code stop} on the start that the runner is claimed by, if any. */
  void stop(Consumer<Start> stop) {
    Start start = claimedBy;
    if (start != null) {
      stop.accept(start);
    }
  }

  /**
   * Runs {@code reset} on a runner that is not started, and holds a start back meanwhile.
   *
   * @throws IllegalStateException with {@code refusal} if the runner is started
   */
  void whileStopped(Runnable reset, String refusal) {
    synchronized (resetLock) {
      if (isStarted()) {
        throw new IllegalStateException(refusal);
      }
      reset.run();
    }
  }
}
