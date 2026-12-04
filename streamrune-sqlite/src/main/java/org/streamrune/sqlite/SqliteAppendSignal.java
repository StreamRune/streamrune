package org.streamrune.sqlite;

import java.time.Duration;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.LockSupport;
import java.util.function.Consumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.streamrune.core.subscription.AppendSignal;

/**
 * The append signal of one database file: a count of the signalled appends and the threads that
 * wait for it to change.
 *
 * <p>{@link #signal()} counts, then unparks the waiting threads; {@link #awaitChange} enters itself
 * among them, then looks at the count, then parks. Both the count and the list are volatile, so of
 * a signal and a wait that overlap either the wait sees the new count or the signal sees the
 * waiting thread: no signal falls between the look and the park.
 *
 * <p>The appending thread takes no lock and runs no code of a subscription. With nobody waiting a
 * signal is one increment and one volatile read.
 */
final class SqliteAppendSignal implements AppendSignal {

  private static final Logger log = LoggerFactory.getLogger(SqliteAppendSignal.class);

  private final AtomicLong appends = new AtomicLong();

  /**
   * The waiting threads: one per idle subscription, so few, and changed only when one goes idle.
   */
  private final CopyOnWriteArrayList<Thread> waiting = new CopyOnWriteArrayList<>();

  private final Consumer<Thread> unpark;

  SqliteAppendSignal() {
    this(LockSupport::unpark);
  }

  /** For tests, which make the unpark of a thread fail. */
  SqliteAppendSignal(Consumer<Thread> unpark) {
    this.unpark = unpark;
  }

  /**
   * Counts one committed append and wakes the waiting threads. Never throws a failure of its own
   * (the append it follows is committed and must not be reported as failed): a thread that cannot
   * be woken reads at its polling interval.
   */
  void signal() {
    try {
      appends.incrementAndGet();
      for (Thread thread : waiting) {
        unpark.accept(thread);
      }
    } catch (RuntimeException | LinkageError | VirtualMachineError e) {
      reportQuietly(e);
    }
  }

  /** Logs what kept a signal from its waiters; a log that fails too (no memory) is let go. */
  private static void reportQuietly(Throwable failure) {
    try {
      log.warn(
          "Could not signal a committed append; the subscriptions read it at their polling interval",
          failure);
    } catch (RuntimeException | LinkageError | VirtualMachineError _) {
      // Nothing may follow the commit as a failure of the append.
    }
  }

  @Override
  public long current() {
    return appends.get();
  }

  @Override
  public boolean awaitChange(long seen, Duration timeout) throws InterruptedException {
    if (Thread.interrupted()) {
      throw new InterruptedException();
    }
    if (appends.get() != seen) {
      return true;
    }
    long deadline = System.nanoTime() + TimeUnit.NANOSECONDS.convert(timeout);
    Thread self = Thread.currentThread();
    waiting.add(self);
    try {
      while (appends.get() == seen) {
        long left = deadline - System.nanoTime();
        if (left <= 0) {
          return false;
        }
        LockSupport.parkNanos(this, left);
        if (Thread.interrupted()) {
          throw new InterruptedException();
        }
      }
      return true;
    } finally {
      waiting.remove(self);
    }
  }

  /** How many threads wait now; for tests. */
  int waiters() {
    return waiting.size();
  }
}
