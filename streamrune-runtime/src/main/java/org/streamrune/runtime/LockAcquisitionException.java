package org.streamrune.runtime;

import org.streamrune.core.LockException;
import org.streamrune.core.types.StreamId;

/**
 * Thrown by {@link LocalStripedLocker} when lock acquisition fails, carrying the contended {@link
 * StreamId}. A subtype of the canonical {@link LockException} so callers (e.g. the command bus'
 * retryable-failure classification) treat every locker's acquisition failure uniformly, while this
 * variant still exposes the stream for diagnostics.
 */
public class LockAcquisitionException extends LockException {

  /** The stream whose lock could not be acquired. */
  private final StreamId streamId;

  /**
   * Creates the exception for a lock that could not be acquired.
   *
   * @param streamId the stream whose lock is not acquired
   * @param message the detail message
   */
  public LockAcquisitionException(StreamId streamId, String message) {
    super(message);
    this.streamId = streamId;
  }

  /**
   * Creates the exception for a lock that could not be acquired, with its cause.
   *
   * @param streamId the stream whose lock is not acquired
   * @param message the detail message
   * @param cause the cause
   */
  public LockAcquisitionException(StreamId streamId, String message, Throwable cause) {
    super(message, cause);
    this.streamId = streamId;
  }

  /**
   * The stream whose lock could not be acquired; its id is {@code streamId().aggregateId()}.
   *
   * @return the stream whose lock could not be acquired
   */
  public StreamId streamId() {
    return streamId;
  }

  @Override
  public String toString() {
    return "LockAcquisitionException{streamId=" + streamId + ", message=" + getMessage() + "}";
  }
}
