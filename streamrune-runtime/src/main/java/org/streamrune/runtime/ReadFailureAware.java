package org.streamrune.runtime;

/**
 * A subscription that can say how many of its reads of the event stream failed in a row. {@link
 * SubscriptionHealthContributor} reads it the way it reads {@link LeaseRoleAware}: it counts the
 * failed reads as errors of the subscription's entry, so a subscription that cannot read the next
 * page reports {@code DEGRADED} while it retries, as one whose listener fails does. A registration
 * that does not implement it reports the errors recorded for it alone.
 *
 * <p>{@link PollingEventSubscription} and {@code HybridEventSubscription} implement it, and so do
 * the health entries of the projection runners: a {@link ContinuousProjectionRunner}'s counts the
 * failed reads of its catch-up and, once it is live, those of a live subscription that counts them
 * (the polling subscription the runner builds, a {@code HybridEventSubscription}, or a
 * factory-built one that implements this interface); a {@link ScheduledProjectionRunner}'s counts
 * those of its drains, across the retries of a drain.
 */
public interface ReadFailureAware {

  /**
   * The reads of the event stream that failed in a row at the subscription's checkpoint. A
   * subscription that finds, at its next poll, that it stands by for its lease ends the count, as a
   * read that succeeds does; until that poll the count of its last run of failures may remain.
   * {@link SubscriptionHealthContributor} counts no failed read for a subscription whose role is
   * {@code STANDBY}, whatever this returns.
   *
   * @return the count; {@code 0} once a read succeeds, whether or not it found events
   */
  int consecutiveReadFailures();
}
