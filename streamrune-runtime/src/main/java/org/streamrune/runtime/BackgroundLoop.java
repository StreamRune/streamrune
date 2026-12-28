package org.streamrune.runtime;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BooleanSupplier;
import java.util.function.Function;
import java.util.function.Supplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The lifecycle of a background component: one named virtual thread that repeats a round of work
 * through a {@link ResilientPollLoop}, started and closed any number of times.
 *
 * <p>Every start is a {@link Run} of its own. Nothing that decides about a stop is shared between
 * two runs, so a thread that is still ending cannot stop the run after it, or go on beside it.
 *
 * <ul>
 *   <li><b>Start</b> and a <b>close</b> from outside exclude each other: whichever comes second
 *       waits. A component that refuses a start during a close calls {@link #refuseIfStarted()}
 *       first.
 *   <li><b>A close from outside</b> asks the run to stop, interrupts its thread and waits for the
 *       thread to end, at most for the stop timeout. A thread that is still alive then is logged at
 *       WARN and stays the current run: a start is refused, and the next close waits again.
 *   <li><b>A close on a thread of the loop</b> asks the current run to stop and returns at once,
 *       and the loop reads as stopped from then on.
 *   <li><b>A start after such a close</b> is accepted while the old thread is still ending. The new
 *       thread waits for the old one, so two runs never work at the same time.
 *   <li><b>A thread that ends without being asked to</b> leaves the loop started and not alive: an
 *       {@link Error} of the work, which the poll loop logs, or an interrupt that is no stop, which
 *       is logged here at WARN.
 * </ul>
 *
 * <p>Whoever ends the thread, {@link Work#ended()} runs on it last.
 */
final class BackgroundLoop {

  private static final Logger LOG = LoggerFactory.getLogger(BackgroundLoop.class);

  private final String owner;
  private final String threadName;
  private final String stopFailure;
  private final Supplier<Duration> stopTimeout;
  private final ResilientPollLoop pollLoop;
  private final Work work;

  /** Held by a start and by a close from outside; a thread of the loop never waits for it. */
  private final ReentrantLock lifecycle = new ReentrantLock();

  /**
   * The run that makes the loop started, or {@code null}. A close on a thread of the loop clears it
   * without the lock, so everybody clears it only from the run that was closed.
   */
  private final AtomicReference<Run> current = new AtomicReference<>();

  /** The run of the last start, closed or not: the head of the runs that may still be ending. */
  private volatile Run latest;

  /** The run whose rounds the poll loop repeats; written by the thread of that run. */
  private volatile Run polling;

  /**
   * Creates a loop; nothing runs until {@link #start()}.
   *
   * @param owner the component's simple class name, for the message of a refused start
   * @param threadName the name of the thread
   * @param stopFailure what a WARN says when a stop gives up, up to the word "within", such as
   *     "OutboxPoller poll thread did not stop"
   * @param stopTimeout how long a close waits for the thread; read by each close
   * @param pollLoop builds the poll loop from the condition under which it goes on
   * @param work what the thread does
   */
  BackgroundLoop(
      String owner,
      String threadName,
      String stopFailure,
      Supplier<Duration> stopTimeout,
      Function<BooleanSupplier, ResilientPollLoop> pollLoop,
      Work work) {
    this.owner = owner;
    this.threadName = threadName;
    this.stopFailure = stopFailure;
    this.stopTimeout = stopTimeout;
    this.pollLoop = pollLoop.apply(() -> !polling.stopRequested());
    this.work = work;
  }

  /**
   * Starts the thread. Waits for a close in progress, except on a thread of the loop, which that
   * close may be waiting for: there the start is refused.
   *
   * @throws IllegalStateException if already started, or if called on a thread of the loop while
   *     another thread starts or closes it
   */
  void start() {
    if (!isOnAThreadOfTheLoop()) {
      lifecycle.lock();
    } else if (!lifecycle.tryLock()) {
      throw new IllegalStateException(owner + " is being closed or started by another thread");
    }
    try {
      refuseIfStarted();
      Run stillEnding = latest;
      while (stillEnding != null && !stillEnding.thread.isAlive()) {
        stillEnding = stillEnding.previous;
      }
      Run run = new Run(stillEnding);
      latest = run;
      // Stored before the thread starts: a close on the thread itself must find its run.
      current.set(run);
      run.thread.start();
    } finally {
      lifecycle.unlock();
    }
  }

  /**
   * Throws what a second start throws while the loop is started, also while a close waits.
   *
   * @throws IllegalStateException if already started
   */
  void refuseIfStarted() {
    if (isStarted()) {
      throw alreadyStarted();
    }
  }

  /** The exception of a second start. */
  IllegalStateException alreadyStarted() {
    return new IllegalStateException(owner + " already started — call start() exactly once");
  }

  /** Stops the current run, as the class comment describes; does nothing when there is none. */
  void close() {
    if (isOnAThreadOfTheLoop()) {
      Run run = current.get();
      if (run != null) {
        run.requestStop();
        current.compareAndSet(run, null);
      }
      return;
    }
    lifecycle.lock();
    try {
      Run run = current.get();
      if (run != null) {
        run.requestStop();
        if (hasEndedInTime(run.thread)) {
          current.compareAndSet(run, null);
        }
      }
    } finally {
      lifecycle.unlock();
    }
  }

  /** Waits for {@code thread} to end, and logs a WARN when it is still alive after the wait. */
  private boolean hasEndedInTime(Thread thread) {
    Duration timeout = stopTimeout.get();
    boolean interrupted = false;
    try {
      thread.join(timeout);
    } catch (InterruptedException _) {
      Thread.currentThread().interrupt();
      interrupted = true;
    }
    if (!thread.isAlive()) {
      return true;
    }
    String consequence =
        "it may still be at work, and cannot be started again until a later close() finds its"
            + " thread ended";
    if (interrupted) {
      LOG.warn(
          "{} before the thread that called close() was interrupted, which ended the wait; {}",
          stopFailure,
          consequence);
    } else {
      LOG.warn("{} within {}ms of close(); {}", stopFailure, timeout.toMillis(), consequence);
    }
    return false;
  }

  /** Whether the loop was started and not stopped since; also true once its thread has died. */
  boolean isStarted() {
    return current.get() != null;
  }

  /** Whether the thread of the current run is alive. */
  boolean isAlive() {
    Run run = current.get();
    return run != null && run.thread.isAlive();
  }

  /** The rounds that failed in a row. */
  int consecutiveFailures() {
    return pollLoop.consecutiveFailures();
  }

  /** Whether the caller is the thread of the last run, or of one before it that is still ending. */
  private boolean isOnAThreadOfTheLoop() {
    for (Run run = latest; run != null; run = run.previous) {
      if (run.thread == Thread.currentThread()) {
        return true;
      }
    }
    return false;
  }

  private void runThread(Run run) {
    if (!previousRunsHaveEnded(run)) {
      // It has done no work, and what the work holds, a lease for one, is still in use.
      warnUnlessAskedToStop(run);
      return;
    }
    boolean returned = false;
    try {
      polling = run;
      pollLoop.run(() -> work.round(run));
      returned = true;
    } finally {
      try {
        run.held(work::ended);
      } catch (RuntimeException e) {
        LOG.warn("The thread {} has ended, and its last step failed", threadName, e);
      }
      if (returned) {
        warnUnlessAskedToStop(run);
      }
    }
  }

  /**
   * Waits until the threads of all runs before {@code run} have ended.
   *
   * @return {@code false} when a stop or another interrupt ended the wait
   */
  private boolean previousRunsHaveEnded(Run run) {
    try {
      for (Run before = run.previous; before != null; before = before.previous) {
        // The flag, not only the interrupt: one sent before this thread was started is lost.
        if (run.askedToStop) {
          return false;
        }
        Duration patience = stopTimeout.get();
        if (!before.thread.join(patience)) {
          LOG.warn(
              "The thread {} was started again {}ms ago and does no work yet: the thread before it,"
                  + " which was closed from inside its own work, has not ended",
              threadName,
              patience.toMillis());
          before.thread.join();
        }
      }
      run.previous = null;
      return true;
    } catch (InterruptedException _) {
      Thread.currentThread().interrupt();
      return false;
    }
  }

  private void warnUnlessAskedToStop(Run run) {
    if (!run.askedToStop) {
      LOG.warn(
          "The thread {} has ended because something interrupted it, and that was not a close():"
              + " it does no work until {} is closed and started again",
          threadName,
          owner);
    }
  }

  /** What the thread of a loop does. */
  @FunctionalInterface
  interface Work {

    /**
     * One round. An exception is retried by the poll loop; an {@link Error} ends the thread.
     *
     * @param run the run the round belongs to, which tells whether to stop
     */
    void round(Run run);

    /**
     * The last step of a thread that has worked, whatever ended it, with the interrupt held back:
     * the place to give back what the rounds hold. The next run begins after it.
     */
    default void ended() {}
  }

  /** One start of the loop, and its thread. */
  final class Run {

    private final Thread thread =
        Thread.ofVirtual().name(threadName).unstarted(() -> runThread(this));
    private final InterruptDeferral interrupts = new InterruptDeferral();
    private volatile boolean askedToStop;

    /** The run before this one while its thread may be alive; its own run before it follows. */
    private volatile Run previous;

    private Run(Run previous) {
      this.previous = previous;
    }

    private void requestStop() {
      // Before the interrupt: work that swallows the interrupt still finds the stop.
      askedToStop = true;
      interrupts.interrupt(thread);
    }

    /**
     * Whether the run has been asked to stop, or its thread is interrupted. Any thread may ask. An
     * answer that comes from a stop stays {@code true} when the work clears the interrupt.
     */
    boolean stopRequested() {
      return askedToStop || thread.isInterrupted();
    }

    /**
     * Runs {@code write} with an interrupt of this run held back until it returns. Only for the
     * thread of the run, and not nested.
     */
    void held(Runnable write) {
      interrupts.defer();
      try {
        write.run();
      } finally {
        interrupts.resume();
      }
    }
  }
}
