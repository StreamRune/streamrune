package org.streamrune.postgres;

import java.time.Duration;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import org.streamrune.core.subscription.AppendSignal;

/**
 * The notifications a {@link HybridEventSubscription} hears, as the {@link AppendSignal} of the
 * polling subscription inside it: each notification changes the value, and the polling thread,
 * waiting between two polls, reads at once. The notifying thread only counts and wakes; it reads
 * nothing and delivers nothing, so it never runs the listener and never shortens the backoff of a
 * failed page, which the polling thread sleeps without looking at this signal.
 *
 * <p>Its {@link #minWakeInterval()} is zero: a notification wakes the polling thread at once, with
 * no minimum idle time after the poll that last caught up. The notifications pace themselves — each
 * event store sends at most one every 20 ms — and the driver hands over all pending ones at once.
 */
final class NotificationSignal implements AppendSignal {

  private final ReentrantLock lock = new ReentrantLock();
  private final Condition changed = lock.newCondition();
  private long notifications;

  /** Counts one notification and wakes the thread that waits, if one does. */
  void signal() {
    lock.lock();
    try {
      notifications++;
      changed.signalAll();
    } finally {
      lock.unlock();
    }
  }

  @Override
  public long current() {
    lock.lock();
    try {
      return notifications;
    } finally {
      lock.unlock();
    }
  }

  @Override
  public Duration minWakeInterval() {
    return Duration.ZERO;
  }

  @Override
  public boolean awaitChange(long seen, Duration timeout) throws InterruptedException {
    if (Thread.interrupted()) {
      throw new InterruptedException();
    }
    long left = TimeUnit.NANOSECONDS.convert(timeout);
    lock.lockInterruptibly();
    try {
      while (notifications == seen) {
        if (left <= 0) {
          return false;
        }
        left = changed.awaitNanos(left);
      }
      return true;
    } finally {
      lock.unlock();
    }
  }
}
