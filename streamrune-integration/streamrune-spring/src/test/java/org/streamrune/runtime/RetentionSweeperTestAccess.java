package org.streamrune.runtime;

import java.time.Duration;

/** Lowers how long a retention sweeper's {@code close()} waits, for the shutdown tests. */
public final class RetentionSweeperTestAccess {

  private RetentionSweeperTestAccess() {}

  public static void stopTimeout(DeadLetterRetentionSweeper sweeper, Duration timeout) {
    sweeper.closeJoinTimeoutMs(timeout.toMillis());
  }
}
