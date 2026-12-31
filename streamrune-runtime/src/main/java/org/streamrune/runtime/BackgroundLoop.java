package org.streamrune.runtime;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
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
 *       WARN and stays the current run: a start is refused, and the next close interrupts and waits
 *       again. The stop timeout counts from the first request to stop the run, and a later close
 *       waits for what is left of it, but for {@link #LATER_CLOSE} at least. So closing twice, as a
 *       container does that stops a component and then destroys it, takes hardly longer than
 *       closing once.
 *   <li><b>A request to stop without a close</b>, {@link #askToStop()}, makes several loops end
 *       side by side: whoever closes them asks them all first. The close that follows waits for
 *       what is left of the stop timeout, which may be nothing. A loop whose thread has ended
 *       before that close reads as stopped.
 *   <li><b>A close on a thread of the loop</b> asks the current run to stop and returns at once,
 *       and the loop reads as stopped from then on. A close from outside that follows waits for
 *       that thread all the same.
 *   <li><b>A start after such a close</b> is accepted while the old thread is still ending. The new
 *       thread waits for the old one, so two runs never work at the same time.
 *   <li><b>The helpers of a round</b>, threads the work hands parts of it to, are threads of the
 *       loop as long as {@link Work#helpers()} names them: a stop interrupts them too, each through
 *       its own {@link InterruptDeferral}, and a close or a start on one of them neither waits for
 *       the run nor for another close.
 *   <li><b>A thread that ends without being asked to</b> leaves the loop started and not alive: an
 *       {@link Error} of the work, which the poll loop logs, or an interrupt that is no stop, which
 *       is logged here at WARN.
 * </ul>
 *
 * <p>{@link Work#begins()} runs first on the thread, and {@link Work#ended()} last, whoever ends
 * it. What the rounds hold, a lease for one, is given back there and not after a close: the work
 * may outlast a close that gave up, and a start may follow a close at once.
 */
final class BackgroundLoop {

  private static final Logger LOG = LoggerFactory.getLogger(BackgroundLoop.class);

  /** What a close waits at least, unless the stop timeout is shorter. */
  static final Duration LATER_CLOSE = Duration.ofSeconds(1);

  private final String owner;
  private final String threadName;
  private final String stopFailure;
  private final Supplier<Duration> stopTimeout;
  private final ResilientPollLoop pollLoop;
  private final Work work;

  /** Held by a start and by a close from outside; a thread of the loop waits for a start only. */
  private final ReentrantLock lifecycle = new ReentrantLock();

  /** Whether a close from outside holds the lock; it may be waiting for a thread of the loop. */
  private volatile boolean closing;

  /**
   * The run that makes the loop started, or {@code null}. A close on a thread of the loop clears it
   * without the lock, so everybody clears it only from the run that was closed.
   */
  private final AtomicReference<Run> current = new AtomicReference<>();

  /** The run of the last start, closed or not: the head of the runs that may still be ending. */
  private volatile Run latest;

  /** The run whose rounds the poll loop repeats; written by the thread of that run. */
  private volatile Run polling;

  private volatile Consumer<Thread> threadStarter = Thread::start;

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
   *     another thread closes it
   */
  void start() {
    if (!isOnAThreadOfTheLoop()) {
      lifecycle.lock();
    } else {
      lockOnAThreadOfTheLoop();
    }
    try {
      refuseIfStarted();
      Run stillEnding = latest;
      while (stillEnding != null && !stillEnding.thread.isAlive()) {
        stillEnding = stillEnding.previous;
      }
      Run run = new Run(stillEnding);
      boolean threadStarted = false;
      try {
        // Stored before the thread starts: a close on the thread itself must find its run.
        latest = run;
        current.set(run);
        threadStarter.accept(run.thread);
        threadStarted = true;
      } finally {
        if (!threadStarted) {
          current.set(null);
          latest = stillEnding;
        }
      }
    } finally {
      lifecycle.unlock();
    }
  }

  /**
   * Takes the lock from a start, which never waits for a thread of the loop, and refuses while a
   * close has it. Not by {@link ReentrantLock#lock()}: a close that waits in front of the caller
   * would get the lock first, and would wait for the caller.
   */
  private void lockOnAThreadOfTheLoop() {
    while (!lifecycle.tryLock()) {
      if (closing) {
        throw new IllegalStateException(owner + " is being closed by another thread");
      }
      Thread.yield();
    }
  }

  /** Replaces {@link Thread#start()}; for tests. */
  void threadStarter(Consumer<Thread> starter) {
    this.threadStarter = starter;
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

  /**
   * Asks the current run to stop, and returns at once: the close that has to follow does the
   * waiting. Does nothing when the loop is not started or its thread has died, and on a thread of
   * the loop, whose own close waits for nothing.
   */
  void askToStop() {
    Run run = current.get();
    if (run != null
        && run.thread.getState() != Thread.State.TERMINATED
        && !isOnAThreadOfTheLoop()) {
      run.requestStop(true);
    }
  }

  /**
   * Stops the current run, as the class comment describes, and waits for every thread of the loop
   * that is still ending; does nothing when there is none.
   *
   * @return whether no thread of the loop is alive any more, so that nothing the work holds is in
   *     use; {@code false} on a thread of the loop, and when the wait gave up
   */
  boolean close() {
    if (isOnAThreadOfTheLoop()) {
      Run run = current.get();
      if (run != null) {
        run.requestStop(false);
        current.compareAndSet(run, null);
      }
      return false;
    }
    lifecycle.lock();
    closing = true;
    try {
      if (latest == null) {
        detached().held(work::closedUnstarted);
        return true;
      }
      // The current run is the latest one. Those before it were closed from inside.
      for (Run run = latest; run != null; run = run.previous) {
        if (!hasEndedInTime(run, run.requestStopForAClose())) {
          return false;
        }
        current.compareAndSet(run, null);
      }
      return true;
    } finally {
      closing = false;
      lifecycle.unlock();
    }
  }

  /**
   * Waits for the thread of {@code run} to end; logs a WARN when it is alive after the wait.
   *
   * @param before the request to stop that this close has found, or {@code null}
   */
  private boolean hasEndedInTime(Run run, StopRequest before) {
    Thread thread = run.thread;
    boolean askedAhead = before != null && before.awaitsItsClose();
    Duration wait = stopTimeout.get();
    if (before != null) {
      Duration sinceTheFirst = Duration.ofNanos(System.nanoTime() - before.at());
      // Not positive when the time is up: the join then only looks whether the thread has ended.
      wait = askedAhead ? wait.minus(sinceTheFirst) : waitOfAClose(wait, sinceTheFirst);
    }
    boolean interrupted = false;
    try {
      thread.join(wait);
    } catch (InterruptedException _) {
      Thread.currentThread().interrupt();
      interrupted = true;
    }
    if (!thread.isAlive()) {
      return true;
    }
    String consequence =
        isStarted()
            ? "it may still be at work, and cannot be started again until a later close() finds its"
                + " thread ended"
            : "it may still be at work, and does no new work after a start() until its thread has"
                + " ended";
    if (interrupted) {
      LOG.warn(
          "{} before the thread that called close() was interrupted, which ended the wait; {}",
          stopFailure,
          consequence);
    } else if (askedAhead) {
      LOG.warn(
          "{} within {}ms of the request to stop; {}",
          stopFailure,
          Duration.ofNanos(System.nanoTime() - before.at()).toMillis(),
          consequence);
    } else {
      LOG.warn("{} within {}ms of close(); {}", stopFailure, wait.toMillis(), consequence);
    }
    return false;
  }

  /** How long a close waits when the run was first asked to stop {@code sinceTheFirst} ago. */
  static Duration waitOfAClose(Duration timeout, Duration sinceTheFirst) {
    Duration left = timeout.minus(sinceTheFirst);
    Duration least = timeout.compareTo(LATER_CLOSE) < 0 ? timeout : LATER_CLOSE;
    return left.compareTo(least) < 0 ? least : left;
  }

  /**
   * What others may know of the loop at one moment.
   *
   * @param started whether the loop was started and not stopped since; also {@code true} once its
   *     thread has died
   * @param alive whether the thread of the current run is alive, or is being started
   * @param waiting whether that thread has waited longer than the stop timeout for a run before it,
   *     and does no work until that one has ended
   */
  record State(boolean started, boolean alive, boolean waiting) {

    private static final State STOPPED = new State(false, false, false);
  }

  /**
   * The state of one run, read at once. Two calls, of {@link #isStarted()} and {@link #isAlive()},
   * can see a start or a close between them, and take it for a thread that has died.
   */
  State state() {
    while (true) {
      Run run = current.get();
      if (run == null) {
        return State.STOPPED;
      }
      if (run.thread.getState() != Thread.State.TERMINATED) {
        return new State(true, true, run.waitsForLong);
      }
      // Asked in this order: a close that takes the first back has set the second.
      StopRequest stop = run.stop.get();
      if ((stop != null && stop.awaitsItsClose()) || closing) {
        // The close says so itself in a moment, unless the thread had died before.
        return State.STOPPED;
      }
      if (current.get() == run) {
        return new State(true, false, false);
      }
    }
  }

  /**
   * Whether the loop was started and not stopped since; also true once its thread has died, but not
   * when it has ended after {@link #askToStop()}.
   */
  boolean isStarted() {
    return state().started();
  }

  /** Whether the thread of the current run is alive, or is being started. */
  boolean isAlive() {
    return state().alive();
  }

  /**
   * The poll loop that repeats the rounds: it counts the failures, and a round reports progress.
   */
  ResilientPollLoop pollLoop() {
    return pollLoop;
  }

  /**
   * A run on the calling thread, for one round that the caller runs itself. No close stops it; an
   * interrupt of the caller does.
   */
  Run detached() {
    return new Run(Thread.currentThread());
  }

  /**
   * The run the calling thread works for: its own on a thread of the loop, and a {@linkplain
   * #detached() detached} one on any other. For work deep inside a round that other threads do too.
   */
  Run runOfTheCaller() {
    Run own = ownRun();
    return own != null ? own : detached();
  }

  /**
   * Whether the caller is the thread of the last run, or of one before it that is still ending, or
   * a helper of the round at work.
   */
  private boolean isOnAThreadOfTheLoop() {
    return ownRun() != null;
  }

  /** The run whose thread or helper the caller is, or {@code null}. */
  private Run ownRun() {
    for (Run run = latest; run != null; run = run.previous) {
      if (run.thread == Thread.currentThread()) {
        return run;
      }
    }
    return work.helpers().containsKey(Thread.currentThread()) ? polling : null;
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
      step("first", work::begins, "The first step of the thread {} failed; it goes on to its work");
      pollLoop.run(() -> work.round(run));
      returned = true;
    } finally {
      step(
          "last", () -> run.held(work::ended), "The thread {} has ended, and its last step failed");
      if (returned) {
        warnUnlessAskedToStop(run);
      }
    }
  }

  /** Runs a step around the rounds, whose failure nothing else would log. */
  private void step(String which, Runnable step, String failure) {
    try {
      step.run();
    } catch (RuntimeException e) {
      LOG.warn(failure, threadName, e);
    } catch (Error e) {
      LOG.error(
          "The {} step of the thread {} failed on an unrecoverable error, which ends the thread",
          which,
          threadName,
          e);
      throw e;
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
        // The flag, not only the interrupt: Thread.interrupt() promises no effect on a thread that
        // was not started yet.
        if (run.stop.get() != null) {
          return false;
        }
        Duration patience = stopTimeout.get();
        if (!before.thread.join(patience)) {
          LOG.warn(
              "The thread {} has waited for more than {}ms and does no work yet: the thread before"
                  + " it, which was closed from inside its own work, has not ended",
              threadName,
              patience.toMillis());
          run.waitsForLong = true;
          before.thread.join();
        }
      }
      run.previous = null;
      return true;
    } catch (InterruptedException _) {
      Thread.currentThread().interrupt();
      return false;
    } finally {
      run.waitsForLong = false;
    }
  }

  private void warnUnlessAskedToStop(Run run) {
    if (run.stop.get() == null) {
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
     * The first step of a thread, before its rounds and after the end of every run before it: the
     * place to forget what those left behind. A {@link RuntimeException} is logged, and the rounds
     * follow. An {@link Error} is logged too, and ends the thread after {@link #ended()}.
     */
    default void begins() {}

    /**
     * One round. An exception is retried by the poll loop; an {@link Error} ends the thread.
     *
     * @param run the run the round belongs to, which tells whether to stop
     */
    void round(Run run);

    /**
     * The threads at work for the round of the loop's thread at this moment, each with what may
     * hold its interrupt back ({@link Run#interruptsOfTheCaller()}); not those of a {@linkplain
     * #detached() detached} round. A stop interrupts them after it has set the flag, so a helper
     * that joins them and then asks {@link Run#stopRequested()} never misses it. The loop's own
     * thread may be among them. Any thread may ask.
     */
    default Map<Thread, InterruptDeferral> helpers() {
      return Map.of();
    }

    /**
     * The last step of a thread that has worked, whatever ended it, with the interrupt held back:
     * the place to give back what the rounds hold. The next run begins after it. What it throws is
     * logged.
     */
    default void ended() {}

    /**
     * What a close from outside does when no thread was ever started: the place to give back what a
     * {@linkplain #detached() detached} round took. Runs on the closing thread with its interrupt
     * held back, and no start overlaps it. An exception leaves that close.
     */
    default void closedUnstarted() {}
  }

  /**
   * That a run has been asked to stop. One value, so whoever sees the request sees who asked.
   *
   * @param at the {@link System#nanoTime()} of the first request
   * @param awaitsItsClose whether {@link #askToStop()} was the first to ask, and no close from
   *     outside has followed yet
   */
  private record StopRequest(long at, boolean awaitsItsClose) {}

  /** One start of the loop, and its thread. */
  final class Run {

    private final Thread thread;
    private final InterruptDeferral interrupts = new InterruptDeferral();

    /**
     * The request to stop the run, or {@code null}. {@link InterruptDeferral#stopRequested()} is
     * also true for a foreign interrupt that was held back, and that one is to be reported.
     */
    private final AtomicReference<StopRequest> stop = new AtomicReference<>();

    /** Whether the thread has waited longer than the stop timeout for the run before it. */
    private volatile boolean waitsForLong;

    /** The run before this one while its thread may be alive; its own run before it follows. */
    private volatile Run previous;

    private Run(Run previous) {
      this.thread = Thread.ofVirtual().name(threadName).unstarted(() -> runThread(this));
      this.previous = previous;
    }

    /** A {@linkplain #detached() detached} run. */
    private Run(Thread caller) {
      this.thread = caller;
    }

    /** Asks the run to stop, unless that was done before, and interrupts its threads. */
    private void requestStop(boolean aheadOfItsClose) {
      stop.compareAndSet(null, new StopRequest(System.nanoTime(), aheadOfItsClose));
      interruptItsThreads();
    }

    /**
     * Asks the run to stop for a close from outside, and interrupts its threads; answers with the
     * request before this one, or {@code null}.
     */
    private StopRequest requestStopForAClose() {
      long now = System.nanoTime();
      StopRequest before =
          stop.getAndUpdate(first -> new StopRequest(first == null ? now : first.at(), false));
      interruptItsThreads();
      return before;
    }

    /**
     * Interrupts the helpers and then the thread. After the request is set: work that swallows the
     * interrupt still finds the stop.
     */
    private void interruptItsThreads() {
      if (polling == this) { // the helpers of a run before it are not its own
        work.helpers()
            .forEach(
                (helper, itsInterrupts) -> {
                  if (helper != thread) { // which comes last
                    itsInterrupts.interrupt(helper);
                  }
                });
      }
      interrupts.interrupt(thread);
    }

    /**
     * Whether the run has been asked to stop, or its thread is interrupted. Any thread may ask. An
     * answer that comes from a stop stays {@code true} when the work clears the interrupt. Inside
     * {@link #held(Supplier)} an interrupt that is held back counts.
     */
    boolean stopRequested() {
      return stop.get() != null || interrupts.stopRequested() || thread.isInterrupted();
    }

    /**
     * What holds the interrupts of the calling thread back while it works for this run: the run's
     * own on its thread, and a new one on any other, for a helper to use for one piece of work.
     */
    InterruptDeferral interruptsOfTheCaller() {
      return Thread.currentThread() == thread ? interrupts : new InterruptDeferral();
    }

    /**
     * Runs {@code write} with an interrupt of this run held back until it returns. Only for the
     * thread of the run, and not nested.
     */
    void held(Runnable write) {
      held(
          () -> {
            write.run();
            return null;
          });
    }

    /** As {@link #held(Runnable)}, for a call with an answer. */
    <T> T held(Supplier<T> call) {
      interrupts.defer();
      try {
        return call.get();
      } finally {
        interrupts.resume();
      }
    }
  }
}
