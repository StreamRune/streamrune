package org.streamrune.quarkus;

import jakarta.enterprise.inject.Instance;
import org.streamrune.core.subscription.AppendSignal;

/** Resolves the one {@link AppendSignal} bean the framework's polling subscriptions wait on. */
final class AppendSignalInstances {

  private AppendSignalInstances() {}

  /**
   * The resolvable append-signal bean, or {@link AppendSignal#NOOP} when there is none.
   *
   * @throws jakarta.enterprise.inject.AmbiguousResolutionException with two or more and none the
   *     default
   */
  static AppendSignal resolve(Instance<AppendSignal> instance) {
    return instance.isUnsatisfied() ? AppendSignal.NOOP : instance.get();
  }
}
