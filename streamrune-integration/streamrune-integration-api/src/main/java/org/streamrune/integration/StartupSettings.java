package org.streamrune.integration;

import java.time.Duration;
import org.streamrune.core.Internal;

/**
 * The start-up checks of single property values that the Spring, Quarkus and Micronaut integrations
 * run alike, with the message each refuses the start with.
 *
 * @hidden
 */
@Internal
public final class StartupSettings {

  /** The property of the interval between two keepalive frames of a Server-Sent Events stream. */
  public static final String SSE_KEEP_ALIVE_INTERVAL = "streamrune.sse.keep-alive-interval";

  /** The property of the lag at which a running subscription reads {@code DEGRADED}. */
  public static final String LAG_THRESHOLD = "streamrune.subscription.health.lag-threshold";

  /**
   * The property of how long a stop waits for the work in flight of each background loop: the
   * outbox relay, the dead-letter retry, the saga timeouts, the compensation retry and the
   * retention sweepers.
   */
  public static final String BACKGROUND_STOP_TIMEOUT = "streamrune.background.stop-timeout";

  /** The value of {@link #BACKGROUND_STOP_TIMEOUT} when it is not set. */
  public static final Duration BACKGROUND_STOP_TIMEOUT_DEFAULT = Duration.ofSeconds(30);

  private static final Duration ONE_MILLISECOND = Duration.ofMillis(1);

  private StartupSettings() {}

  /**
   * Refuses a positive keepalive interval below one millisecond: the frames are scheduled in whole
   * milliseconds, and an interval of none has no schedule. Zero and a negative value write no
   * frame.
   *
   * @param interval the value of {@link #SSE_KEEP_ALIVE_INTERVAL}, {@code null} for none
   * @throws IllegalStateException naming the property and the value
   */
  public static void requireSseKeepAliveInterval(Duration interval) {
    if (interval != null && interval.isPositive() && interval.compareTo(ONE_MILLISECOND) < 0) {
      throw new IllegalStateException(
          SSE_KEEP_ALIVE_INTERVAL
              + " must be at least 1ms, or zero or negative for no keepalive; got: "
              + interval);
    }
  }

  /**
   * Refuses a lag threshold below one event.
   *
   * @param lagThreshold the value of {@link #LAG_THRESHOLD}
   * @throws IllegalStateException naming the property and the value
   */
  public static void requireLagThreshold(long lagThreshold) {
    if (lagThreshold < 1) {
      throw new IllegalStateException(LAG_THRESHOLD + " must be at least 1, got: " + lagThreshold);
    }
  }

  /**
   * Returns the stop timeout of the background loops, and refuses one below a millisecond, zero and
   * a negative one included: no loop takes it.
   *
   * @param stopTimeout the value of {@link #BACKGROUND_STOP_TIMEOUT}
   * @return the same value
   * @throws IllegalStateException naming the property and the value
   */
  public static Duration requireBackgroundStopTimeout(Duration stopTimeout) {
    if (stopTimeout == null || stopTimeout.compareTo(ONE_MILLISECOND) < 0) {
      throw new IllegalStateException(
          BACKGROUND_STOP_TIMEOUT + " must be at least 1ms, got: " + stopTimeout);
    }
    return stopTimeout;
  }
}
