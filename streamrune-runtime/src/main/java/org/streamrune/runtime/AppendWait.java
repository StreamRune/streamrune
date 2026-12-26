package org.streamrune.runtime;

import java.time.Duration;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import org.streamrune.core.subscription.AppendSignal;
import org.streamrune.core.subscription.SubscriptionConfig;

/**
 * The idle wait of a poll loop that a committed append ends: the one of {@link
 * PollingEventSubscription} and of {@link OutboxPoller}.
 */
final class AppendWait {

  private AppendWait() {}

  /**
   * Waits for {@code interval}, or until {@code signal} differs from {@code seen} but at least
   * {@link AppendSignal#minWakeInterval()}. With {@link AppendSignal#NOOP} it sleeps the interval.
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
   * The polling interval with its jitter added. An interval longer than a {@code long} of
   * milliseconds counts as that long, for a subscription that relies on the signal alone.
   */
  static Duration withJitter(SubscriptionConfig config) {
    long intervalMs = TimeUnit.MILLISECONDS.convert(config.pollingInterval());
    long jitterMs = TimeUnit.MILLISECONDS.convert(config.pollingJitter());
    long jitter = jitterMs > 0 ? ThreadLocalRandom.current().nextLong(jitterMs) : 0;
    return Duration.ofMillis(intervalMs + Math.min(jitter, Long.MAX_VALUE - intervalMs));
  }

  /** The shortest idle wait {@code signal} leaves: its own, never more than {@code interval}. */
  static Duration floorOf(AppendSignal signal, Duration interval) {
    Duration floor = signal.minWakeInterval();
    if (!floor.isPositive()) {
      return Duration.ZERO;
    }
    return interval.compareTo(floor) < 0 ? interval : floor;
  }
}
