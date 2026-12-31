package org.streamrune.runtime;

import java.time.Duration;

/** The default and the check of how long a stop waits for the work in flight. */
final class StopTimeouts {

  /** How long a stop waits unless a builder, a constructor or a deployment names another value. */
  static final Duration DEFAULT = Duration.ofSeconds(30);

  static final Duration LEAST = Duration.ofMillis(1);

  private StopTimeouts() {}

  /**
   * Returns {@code stopTimeout}, and refuses one below a millisecond. A value is never rounded up:
   * a stop honours the bound the caller wrote.
   *
   * @param stopTimeout the value a builder or a constructor was given
   * @return the same value
   * @throws IllegalArgumentException if it is {@code null} or less than one millisecond
   */
  static Duration require(Duration stopTimeout) {
    if (stopTimeout == null || stopTimeout.compareTo(LEAST) < 0) {
      throw new IllegalArgumentException(
          "stopTimeout must be non-null and at least 1ms, got: " + stopTimeout);
    }
    return stopTimeout;
  }
}
