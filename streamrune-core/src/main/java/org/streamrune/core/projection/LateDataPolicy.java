package org.streamrune.core.projection;

/**
 * Policy for handling events whose event-time falls in a window that has already closed past its
 * grace period.
 *
 * @deprecated it belongs to {@code WindowedProjection}, which is deprecated: keep a read model with
 *     the window in its id.
 */
@Deprecated(since = "1.1.0")
public enum LateDataPolicy {
  /** Drop late events; do not re-open the window or re-emit. */
  DROP,
  /**
   * Re-open the window state, accumulate the late event, and re-emit with {@code isFinal=false}.
   */
  REOPEN
}
