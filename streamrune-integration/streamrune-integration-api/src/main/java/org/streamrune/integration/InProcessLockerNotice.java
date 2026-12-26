package org.streamrune.integration;

import org.slf4j.Logger;
import org.streamrune.core.Internal;
import org.streamrune.core.subscription.SubscriptionLeadership;

/**
 * The start-up line of an application that is set up for several instances, by a
 * single-active-consumer lease, and whose command bus locks aggregates in the memory of one
 * instance.
 *
 * <p>Such an application is correct: two instances that write one aggregate at the same time meet
 * at the version check of the append, and one of them retries. An aggregate written by several
 * instances often enough runs out of attempts, and its commands fail or are dead-lettered. The line
 * is a {@code WARN} when the application itself switches the lease on, which says that it runs
 * several instances, and an {@code INFO} when the lease is on by the default of PostgreSQL, which
 * says nothing about the number of instances.
 *
 * @hidden
 */
@Internal
public final class InProcessLockerNotice {

  /** The line. */
  public static final String TEXT =
      "StreamRune: a single-active-consumer lease is configured, and the command bus locks"
          + " aggregates with LocalStripedLocker, inside this instance only. With several"
          + " instances, commands on one aggregate that meet are kept apart by the version check"
          + " of the append and the command retry alone, and a busy aggregate can run out of"
          + " attempts. Declare a PgAdvisoryLocker bean as the AggregateLocker to lock across"
          + " instances. With one instance there is nothing to do.";

  private InProcessLockerNotice() {}

  /**
   * Logs the line where it applies.
   *
   * @param leaseSwitch the text of {@link SingleActiveConsumerSetting#PROPERTY}, {@code null} or
   *     blank when the application does not set it
   * @param leadership the leadership the integration's runners take, {@code null} for none
   * @param inProcessLocker whether the command bus takes the in-process {@code LocalStripedLocker}
   * @param log the integration's logger
   */
  public static void log(
      String leaseSwitch, SubscriptionLeadership leadership, boolean inProcessLocker, Logger log) {
    if (leadership == null || leadership == SubscriptionLeadership.NOOP || !inProcessLocker) {
      return;
    }
    if (leaseSwitch != null && !leaseSwitch.isBlank()) {
      log.warn(TEXT);
    } else {
      log.info(TEXT);
    }
  }
}
