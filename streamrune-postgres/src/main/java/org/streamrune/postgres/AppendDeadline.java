package org.streamrune.postgres;

import java.util.concurrent.TimeUnit;

/**
 * The one deadline of an append: the statement bound, counted from the start of its first wait for
 * a permit. It limits the store's own waits: no wait starts after it. The borrow of the connection
 * is bounded by the pool's own timeout, so a slow one can send the flight later, and a flight keeps
 * its own bound. With the statement bound disabled there is no deadline.
 */
final class AppendDeadline {

  private final long millis;

  /** {@link System#nanoTime()} at the deadline; unused without one. */
  private final long end;

  private AppendDeadline(long millis, long end) {
    this.millis = millis;
    this.end = end;
  }

  /** The deadline of an append that starts to wait now. */
  static AppendDeadline start(StatementTimeout bound) {
    return new AppendDeadline(
        bound.millis(), System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(bound.millis()));
  }

  /** The length of the deadline in milliseconds; {@code 0} when there is none. */
  long millis() {
    return millis;
  }

  /** The time left, {@code 0} once expired; {@link Long#MAX_VALUE} when there is no deadline. */
  long remainingNanos() {
    return millis == 0L ? Long.MAX_VALUE : Math.max(0L, end - System.nanoTime());
  }

  /** Whether the deadline has passed. */
  boolean expired() {
    return remainingNanos() == 0L;
  }
}
