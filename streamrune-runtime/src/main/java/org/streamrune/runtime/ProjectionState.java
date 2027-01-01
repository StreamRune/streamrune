package org.streamrune.runtime;

/** State of a projection managed by {@link MultiProjectionRunner}. */
public enum ProjectionState {
  /** Not yet started. */
  PENDING,
  /** The runner leads and reads from its checkpoint towards the end of the stream. */
  CATCHING_UP,
  /** The runner leads, has read to the end of the stream and applies what is appended. */
  LIVE,
  /**
   * The runner is a standby: another instance holds single-active-consumer leadership for this
   * projection name, so this runner does not read, process, or advance the offset. It periodically
   * retries to become leader and takes over when the current leader dies.
   */
  STANDBY,
  /** The projection has failed for good. */
  ERROR,
  /** The run ended without a failure. */
  STOPPED
}
