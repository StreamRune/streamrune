package org.streamrune.spring;

import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.SmartInitializingSingleton;
import org.springframework.core.env.Environment;
import org.streamrune.runtime.BackgroundStopTimeout;
import org.streamrune.runtime.SagaTimeoutRunner;

/**
 * Applies {@code streamrune.background.stop-timeout} to every {@link SagaTimeoutRunner} bean whose
 * builder names no stop timeout. The beans are the application's; the framework builds the other
 * background loops with the value.
 */
final class SagaTimeoutStopConfigurer implements SmartInitializingSingleton {

  private final ObjectProvider<SagaTimeoutRunner<?>> timeoutRunners;
  private final Environment environment;

  SagaTimeoutStopConfigurer(
      ObjectProvider<SagaTimeoutRunner<?>> timeoutRunners, Environment environment) {
    this.timeoutRunners = timeoutRunners;
    this.environment = environment;
  }

  @Override
  public void afterSingletonsInstantiated() {
    BackgroundStopTimeout.applyDefault(
        timeoutRunners.orderedStream().toList(), BackgroundProperties.stopTimeout(environment));
  }
}
