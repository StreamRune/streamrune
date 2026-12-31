package org.streamrune.runtime;

import java.time.Duration;
import java.util.Collection;
import org.streamrune.core.Internal;

/**
 * How the integrations bring {@code streamrune.background.stop-timeout} to the {@link
 * SagaTimeoutRunner} beans of an application ({@link
 * SagaTimeoutRunner.Builder#stopTimeout(Duration)}), and the read side of the setting for every
 * background loop.
 *
 * <p>The integrations build the other background loops and pass them the configured value. A {@code
 * SagaTimeoutRunner} is the application's: the integrations discover the beans at startup and apply
 * the value then, to each runner whose builder named none. Each close() reads the value, so it does
 * not matter whether the runner was started before.
 *
 * @hidden
 */
@Internal
public final class BackgroundStopTimeout {

  private BackgroundStopTimeout() {}

  /**
   * Applies {@code stopTimeout} to every runner whose builder named no stop timeout.
   *
   * @param timeoutRunners the discovered timeout runners; {@code null}/empty is a no-op
   * @param stopTimeout the configured value, at least one millisecond
   * @return how many runners took the value
   * @throws IllegalArgumentException if {@code stopTimeout} is {@code null} or less than one
   *     millisecond
   */
  public static int applyDefault(
      Collection<? extends SagaTimeoutRunner<?>> timeoutRunners, Duration stopTimeout) {
    StopTimeouts.require(stopTimeout);
    if (timeoutRunners == null) {
      return 0;
    }
    int applied = 0;
    for (SagaTimeoutRunner<?> runner : timeoutRunners) {
      if (runner != null && runner.applyStopTimeoutDefault(stopTimeout)) {
        applied++;
      }
    }
    return applied;
  }

  /**
   * How long the next first close() of {@code loop} waits for the work in flight, for a test or a
   * diagnostic.
   *
   * @param loop a background loop of this package
   * @return its stop timeout
   * @throws IllegalArgumentException if {@code loop} is no background loop with a stop timeout
   */
  public static Duration effectiveOf(AutoCloseable loop) {
    return switch (loop) {
      case OutboxPoller poller -> poller.stopTimeout();
      case DeadLetterRetryRunner runner -> runner.stopTimeout();
      case SagaTimeoutRunner<?> runner -> runner.stopTimeout();
      case SagaCompensationRetrySweeper<?> sweeper -> sweeper.stopTimeout();
      case InboxRetentionSweeper sweeper -> sweeper.stopTimeout();
      case OutboxRetentionSweeper sweeper -> sweeper.stopTimeout();
      case DeadLetterRetentionSweeper sweeper -> sweeper.stopTimeout();
      case SagaDeadLetterRetentionSweeper sweeper -> sweeper.stopTimeout();
      default ->
          throw new IllegalArgumentException(loop.getClass().getName() + " has no stop timeout");
    };
  }
}
