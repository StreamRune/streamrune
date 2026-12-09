package org.streamrune.runtime;

/**
 * A subscription that can say how many of its reads of the event stream failed in a row. {@link
 * SubscriptionHealthContributor} reads it the way it reads {@link LeaseRoleAware}: it counts the
 * failed reads as errors of the subscription's entry, so a subscription that cannot read the next
 * page reports {@code DEGRADED} while it retries, as one whose listener fails does. A registration
 * that does not implement it reports the errors recorded for it alone.
 *
 * <p>{@link PollingEventSubscription} and {@code HybridEventSubscription} implement it.
 */
public interface ReadFailureAware {

  /**
   * The reads of the event stream that failed in a row at the subscription's checkpoint.
   *
   * @return the count; {@code 0} once a read succeeds, whether or not it found events, and while
   *     the subscription stands by for its lease
   */
  int consecutiveReadFailures();
}
