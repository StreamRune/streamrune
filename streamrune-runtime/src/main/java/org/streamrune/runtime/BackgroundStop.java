package org.streamrune.runtime;

import java.util.Collection;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.streamrune.core.Internal;

/**
 * How the integrations stop their background loops side by side: they ask all of them to stop, and
 * then close them one after another. The stop timeout of each loop counts from the request, so
 * loops that hang take one stop timeout together and not one each.
 *
 * <p>For the loops the integrations close. A {@link SagaTimeoutRunner} is the application's, which
 * decides when it stops.
 *
 * @hidden
 */
@Internal
public final class BackgroundStop {

  private static final Logger LOG = LoggerFactory.getLogger(BackgroundStop.class);

  private BackgroundStop() {}

  /**
   * Asks every loop to stop and returns at once. Each has to be closed afterwards. A loop that is
   * not started is left alone, and one that fails is logged and keeps no other from being asked.
   *
   * @param loops the loops an integration closes; a {@code null} element is skipped
   */
  public static void askToStop(Collection<? extends AutoCloseable> loops) {
    for (AutoCloseable loop : loops) {
      try {
        askToStop(loop);
      } catch (RuntimeException e) {
        LOG.warn(
            "Asking a {} to stop failed; its close() asks it again",
            loop.getClass().getSimpleName(),
            e);
      }
    }
  }

  private static void askToStop(AutoCloseable loop) {
    switch (loop) {
      case null -> {
        // not configured
      }
      case OutboxPoller poller -> poller.askToStop();
      case DeadLetterRetryRunner runner -> runner.askToStop();
      case SagaCompensationRetrySweeper<?> sweeper -> sweeper.askToStop();
      case InboxRetentionSweeper sweeper -> sweeper.askToStop();
      case OutboxRetentionSweeper sweeper -> sweeper.askToStop();
      case DeadLetterRetentionSweeper sweeper -> sweeper.askToStop();
      case SagaDeadLetterRetentionSweeper sweeper -> sweeper.askToStop();
      default ->
          throw new IllegalArgumentException(
              loop.getClass().getName() + " is no background loop of an integration");
    }
  }
}
