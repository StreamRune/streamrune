package org.streamrune.core.projection;

import java.time.Instant;

/**
 * Half-open time interval {@code [start, end)} used for windowed projections.
 *
 * @param start the inclusive start of the window
 * @param end the exclusive end of the window
 * @deprecated it belongs to {@code WindowedProjection}, which is deprecated: keep a read model with
 *     the window in its id.
 */
@Deprecated(since = "1.1.0")
public record Window(Instant start, Instant end) {

  /** Checks that the start and the end are set and that the end is after the start. */
  public Window {
    if (start == null) {
      throw new IllegalArgumentException("start is required");
    }
    if (end == null) {
      throw new IllegalArgumentException("end is required");
    }
    if (!end.isAfter(start)) {
      throw new IllegalArgumentException("end must be > start");
    }
  }

  /**
   * Returns true iff {@code start <= t < end}.
   *
   * @param t the instant to test
   * @return {@code true} if {@code start <= t < end}
   */
  public boolean contains(Instant t) {
    if (t == null) {
      throw new IllegalArgumentException("t is required");
    }
    return !t.isBefore(start) && t.isBefore(end);
  }
}
