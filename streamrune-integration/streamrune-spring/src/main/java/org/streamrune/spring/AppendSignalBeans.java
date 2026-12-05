package org.streamrune.spring;

import org.springframework.beans.factory.ObjectProvider;
import org.streamrune.core.subscription.AppendSignal;

/** Resolves the one {@link AppendSignal} bean the framework's polling subscriptions wait on. */
final class AppendSignalBeans {

  private AppendSignalBeans() {}

  /**
   * The append-signal bean: the only one, or the {@code @Primary} one of several; {@link
   * AppendSignal#NOOP} when there is none.
   *
   * @throws org.springframework.beans.factory.NoUniqueBeanDefinitionException with two or more and
   *     none {@code @Primary}
   */
  static AppendSignal resolve(ObjectProvider<AppendSignal> provider) {
    return provider.getIfAvailable(() -> AppendSignal.NOOP);
  }
}
