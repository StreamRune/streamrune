package org.streamrune.core.saga;

import java.time.Duration;
import org.streamrune.core.types.LogSanitizer;

/**
 * Thrown when a saga exceeds its configured {@link SagaDecider#timeout() timeout} duration. Passed
 * to {@link SagaDecider#compensate} as the {@code failure} argument on the timeout path.
 *
 * <p>This is diagnostic only — see {@link SagaDecider#compensate}'s contract: implementations must
 * ignore the {@code failure} argument entirely and compute compensation purely from {@code state},
 * not by branching on whether this exception (vs. a real command failure, vs. an internal
 * crash-resume marker) was passed in.
 */
public final class SagaTimeoutException extends RuntimeException {

  /** The ID of the saga that timed out. */
  private final SagaId sagaId;

  /** The timeout the saga exceeded. */
  private final Duration timeout;

  /**
   * Creates the exception for a saga that timed out.
   *
   * @param sagaId the ID of the saga that timed out
   * @param timeout the timeout the saga exceeded
   */
  public SagaTimeoutException(SagaId sagaId, Duration timeout) {
    super(
        "Saga '%s' timed out after %s"
            .formatted(LogSanitizer.sanitizeForLog(sagaId.value()), timeout));
    this.sagaId = sagaId;
    this.timeout = timeout;
  }

  /**
   * Returns the ID of the saga that timed out.
   *
   * @return the ID of the saga that timed out
   */
  public SagaId sagaId() {
    return sagaId;
  }

  /**
   * Returns the timeout the saga exceeded.
   *
   * @return the timeout the saga exceeded
   */
  public Duration timeout() {
    return timeout;
  }
}
