package org.streamrune.runtime;

import java.time.Duration;
import java.util.concurrent.TimeUnit;
import org.streamrune.core.subscription.AppendSignal;

/**
 * An append signal the test gives by hand, which also tells who waits on it: a test waits for the
 * subscription to be idle instead of sleeping until it probably is.
 */
final class ManualAppendSignal implements AppendSignal {

  /** The minimum idle wait of a signal that names none, in milliseconds. */
  static final long MIN_IDLE_MS = 10;

  private long value;
  private int waiting;
  private int waits;

  synchronized void signal() {
    value++;
    notifyAll();
  }

  @Override
  public synchronized long current() {
    return value;
  }

  @Override
  public synchronized boolean awaitChange(long seen, Duration timeout) throws InterruptedException {
    if (timeout.isNegative()) {
      throw new AssertionError("a negative wait: " + timeout);
    }
    waiting++;
    waits++;
    notifyAll();
    try {
      long deadline = System.nanoTime() + timeout.toNanos();
      while (value == seen) {
        long left = deadline - System.nanoTime();
        if (left <= 0) {
          return false;
        }
        TimeUnit.NANOSECONDS.timedWait(this, left);
      }
      return true;
    } finally {
      waiting--;
    }
  }

  /** Blocks until {@code count} subscriptions wait on this signal. */
  synchronized void awaitIdle(int count) throws InterruptedException {
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
    while (waiting != count) {
      long left = TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime());
      if (left <= 0) {
        throw new AssertionError(waiting + " subscriptions wait on the signal, not " + count);
      }
      wait(left);
    }
  }

  /** How many subscriptions wait now. */
  synchronized int waiting() {
    return waiting;
  }

  /** How many waits were ever started. */
  synchronized int waits() {
    return waits;
  }
}
