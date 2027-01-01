package org.streamrune.runtime;

/** State of a projection managed by {@link ScheduledProjectionRunner}. */
public enum ScheduledProjectionState {
  /** Registered, and its run has not begun. */
  PENDING,
  /**
   * Waiting: for the next fire of the cron, for the lease, or for the start of the projection to be
   * recorded.
   */
  SLEEPING,
  /** Leading, and reading and applying events towards the end of the stream. */
  RUNNING,
  /** The run ended without a failure. */
  STOPPED,
  /** The projection has failed for good. */
  ERROR
}
