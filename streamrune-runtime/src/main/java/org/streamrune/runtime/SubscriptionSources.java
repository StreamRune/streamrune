package org.streamrune.runtime;

import org.streamrune.core.Internal;
import org.streamrune.core.subscription.EventListener;
import org.streamrune.core.subscription.SubscriptionLeadership;
import org.streamrune.core.types.SubscriptionName;

/**
 * The rules a subscription builder applies to the sources of its listener and its lease: a saga
 * runner sets both, so it refuses a listener, a lease or a leadership named beside it, and a lease
 * refuses a leadership named beside it. {@link PollingEventSubscription.Builder} and the PostgreSQL
 * subscription builders share them, each refusal message starting with the builder's own prefix.
 *
 * @hidden
 */
@Internal
public final class SubscriptionSources {

  private SubscriptionSources() {}

  /**
   * Refuses one setting named twice: a saga runner sets the listener and the lease.
   *
   * @param prefix the start of each refusal message, the builder that refuses
   * @param sagaRunner the saga runner named, or {@code null}
   * @param listener the listener named, or {@code null}
   * @param lease the lease named, or {@code null}
   * @param leadership the leadership named, {@link SubscriptionLeadership#NOOP} for none
   * @throws IllegalArgumentException when two of the settings name one thing: {@code sagaRunner}
   *     with {@code listener}, {@code lease} or {@code leadership}; {@code lease} with {@code
   *     leadership}
   */
  public static void refuseTwoSources(
      String prefix,
      SagaRunner<?> sagaRunner,
      EventListener listener,
      SubscriptionLease lease,
      SubscriptionLeadership leadership) {
    if (sagaRunner != null && listener != null) {
      throw new IllegalArgumentException(
          prefix
              + ": sagaRunner(...) and listener(...) are both set — sagaRunner(runner) delivers"
              + " to runner.asEventListener(); name one of them");
    }
    if (sagaRunner != null && lease != null) {
      throw new IllegalArgumentException(
          prefix
              + ": sagaRunner(...) and lease(...) are both set — sagaRunner(runner) takes"
              + " runner.lease(); name one of them");
    }
    if (sagaRunner != null && leadership != SubscriptionLeadership.NOOP) {
      throw new IllegalArgumentException(
          prefix
              + ": sagaRunner(...) and leadership(...) are both set — sagaRunner(runner) takes"
              + " runner.lease(); name one of them");
    }
    if (lease != null && leadership != SubscriptionLeadership.NOOP) {
      throw new IllegalArgumentException(
          prefix
              + ": lease(...) and leadership(...) are both set — leadership(l) is"
              + " lease(SubscriptionLease.of(l, subscriptionName)); name one of them");
    }
  }

  /**
   * The saga runner's lease, else the one named, else one over the leadership, else none.
   *
   * @param sagaRunner the saga runner named, or {@code null}
   * @param lease the lease named, or {@code null}
   * @param leadership the leadership named, {@link SubscriptionLeadership#NOOP} for none
   * @param subscriptionName the subscription's name, or {@code null} when it is not set
   * @return the lease the subscription delivers under; {@link SubscriptionLease#ungated()} when
   *     none is named or the leadership has no name to lease under
   */
  public static SubscriptionLease resolvedLease(
      SagaRunner<?> sagaRunner,
      SubscriptionLease lease,
      SubscriptionLeadership leadership,
      SubscriptionName subscriptionName) {
    if (sagaRunner != null) {
      return sagaRunner.lease();
    }
    if (lease != null) {
      return lease;
    }
    if (leadership != SubscriptionLeadership.NOOP && subscriptionName != null) {
      return SubscriptionLease.of(leadership, subscriptionName);
    }
    return SubscriptionLease.ungated();
  }
}
