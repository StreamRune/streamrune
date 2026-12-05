package org.streamrune.runtime;

import java.util.Collection;
import java.util.Objects;
import org.streamrune.core.Internal;
import org.streamrune.core.subscription.AppendSignal;

/**
 * Supplies the event store's {@link AppendSignal} to application-constructed {@link SagaRunner}
 * beans, so that a saga's subscription is woken by an append as the integrations' own projection
 * subscriptions are.
 *
 * <p>The framework never builds a {@code SagaRunner} or its subscription: applications do, and the
 * integrations only discover the runner beans at startup. A {@link PollingEventSubscription} built
 * with {@link PollingEventSubscription.Builder#sagaRunner} takes the signal of its runner when its
 * builder names none ({@link PollingEventSubscription.Builder#appendSignal} wins).
 *
 * <p><b>Late application is safe.</b> The subscription reads the runner's signal before every idle
 * wait, so a subscription that started before the startup hook is woken from its next wait on.
 *
 * @hidden
 */
@Internal
public final class SagaAppendSignal {

  private SagaAppendSignal() {}

  /**
   * Supplies {@code signal} to every runner.
   *
   * @param sagaRunners the discovered saga runners
   * @param signal the signal of the event store the sagas' subscriptions read; not {@code null}
   */
  public static void supply(Collection<? extends SagaRunner<?>> sagaRunners, AppendSignal signal) {
    Objects.requireNonNull(signal, "signal is required");
    for (SagaRunner<?> runner : sagaRunners) {
      runner.appendSignal(signal);
    }
  }
}
