package org.streamrune.runtime;

import java.time.Duration;
import java.util.concurrent.TimeUnit;
import org.streamrune.core.subscription.AppendSignal;
import org.streamrune.core.subscription.SubscriptionConfig;

/**
 * What a {@link ProjectionConsumer} does once it has read to the end of the stream, and when it
 * asks for a lease again.
 */
sealed interface Pacing {

  /**
   * The projection goes live: events are applied as they are appended.
   *
   * @param signal wakes the live phase at an append; {@link AppendSignal#NOOP} leaves it to the
   *     polling interval
   * @param config the polling interval and its jitter; may be {@code null}
   * @param live delivers the events of the live phase
   */
  record OnAppend(AppendSignal signal, SubscriptionConfig config, HostedLivePhase live)
      implements Pacing {

    private static final Duration DEFAULT_STANDBY_POLL = Duration.ofSeconds(5);

    /** The milliseconds between two requests for the lease: the polling interval. */
    long standbyPollMillis() {
      Duration interval = config != null ? config.pollingInterval() : null;
      if (interval == null || !interval.isPositive()) {
        interval = DEFAULT_STANDBY_POLL;
      }
      return TimeUnit.MILLISECONDS.convert(interval);
    }
  }

  /**
   * The projection sleeps to the next fire of a cron, and reads to the end of the stream again. A
   * standby asks for the lease at each fire.
   *
   * @param cron the times of the fires
   */
  record OnCron(CronExpression cron) implements Pacing {}
}
