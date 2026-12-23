package org.streamrune.runtime;

import java.time.Duration;
import org.streamrune.core.subscription.AppendSignal;

/**
 * The idle wait of a poll loop that a committed append ends: the one of {@link
 * PollingEventSubscription} and of {@link OutboxPoller}.
 */
final class AppendWait {

  /**
   * The shortest idle wait a signal leaves, in milliseconds (the poll interval where that is
   * shorter). What a poll finds is written back (a projection batch, a saga step, the checkpoint,
   * the claim and the outcome of an outbox batch), and the event store whose appends wake the loop
   * may have one writer: a poll per append would spend that writer on one-event batches.
   */
  static final long MIN_IDLE_MS = 10;

  private static final Duration MIN_IDLE = Duration.ofMillis(MIN_IDLE_MS);

  private AppendWait() {}

  /**
   * Waits for {@code interval}, or until {@code signal} differs from {@code seen} but at least
   * {@link #MIN_IDLE_MS} — no minimum for an {@link ImmediateWakeSignal}, whose source paces
   * itself, and the signal's own for a {@link PacedWakeSignal}. With {@link AppendSignal#NOOP} it
   * sleeps the interval.
   *
   * @param seen the signal's value before the last read that found everything delivered
   * @return whether an append ended the wait
   * @throws InterruptedException if the thread is interrupted before or during the wait
   */
  static boolean await(AppendSignal signal, long seen, Duration interval)
      throws InterruptedException {
    if (signal == AppendSignal.NOOP) {
      Thread.sleep(interval);
      return false;
    }
    Duration floor = floorOf(signal, interval);
    if (floor.isPositive()) {
      Thread.sleep(floor);
    }
    return signal.awaitChange(seen, interval.minus(floor));
  }

  /**
   * The shortest idle wait {@code signal} leaves: none for an {@link ImmediateWakeSignal}, the
   * longer of {@link #MIN_IDLE_MS} and its own for a {@link PacedWakeSignal}; never more than
   * {@code interval}.
   */
  static Duration floorOf(AppendSignal signal, Duration interval) {
    if (signal instanceof ImmediateWakeSignal) {
      return Duration.ZERO;
    }
    Duration floor = MIN_IDLE;
    if (signal instanceof PacedWakeSignal paced) {
      Duration own = paced.minWakeInterval();
      floor = own.compareTo(floor) > 0 ? own : floor;
    }
    return interval.compareTo(floor) < 0 ? interval : floor;
  }
}
