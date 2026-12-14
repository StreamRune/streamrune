package org.streamrune.spring;

import java.util.List;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.SmartInitializingSingleton;
import org.streamrune.core.saga.SagaDeadLetterStore;
import org.streamrune.core.saga.SagaStore;
import org.streamrune.core.subscription.SubscriptionLeadership;
import org.streamrune.runtime.SagaRunner;
import org.streamrune.runtime.SagaTimeoutRunner;
import org.streamrune.runtime.SagaTypeOwnership;

/**
 * Refuses a start while the saga stores hold sagas that are not over, or saga dead letters, of a
 * saga type no {@link SagaRunner} bean drives ({@link SagaTypeOwnership#requireNoUnclaimedRows}),
 * unless {@code streamrune.saga.other-service-types} lists the type or another holder holds its
 * lease live; and reports a {@link SagaTimeoutRunner} bean whose saga type no {@code SagaRunner}
 * bean drives ({@link SagaTypeOwnership#reportTimeoutRunnersWithoutASagaRunner}).
 *
 * <p>Runs after all singletons are instantiated, so every runner bean is visible, and before {@code
 * SmartLifecycle} starts any subscription. With {@code streamrune.saga.enabled=false}, or without a
 * {@link SagaStore} bean, the process keeps no sagas and runs no check.
 */
public class SagaTypeOwnershipValidator implements SmartInitializingSingleton {

  private final ObjectProvider<SagaRunner<?>> sagaRunners;
  private final ObjectProvider<SagaTimeoutRunner<?>> timeoutRunners;
  private final ObjectProvider<SagaStore> sagaStore;
  private final ObjectProvider<SagaDeadLetterStore> deadLetterStore;
  private final ObjectProvider<SubscriptionLeadership> leadership;
  private final StreamRuneProperties properties;

  public SagaTypeOwnershipValidator(
      ObjectProvider<SagaRunner<?>> sagaRunners,
      ObjectProvider<SagaTimeoutRunner<?>> timeoutRunners,
      ObjectProvider<SagaStore> sagaStore,
      ObjectProvider<SagaDeadLetterStore> deadLetterStore,
      ObjectProvider<SubscriptionLeadership> leadership,
      StreamRuneProperties properties) {
    this.sagaRunners = sagaRunners;
    this.timeoutRunners = timeoutRunners;
    this.sagaStore = sagaStore;
    this.deadLetterStore = deadLetterStore;
    this.leadership = leadership;
    this.properties = properties;
  }

  @Override
  public void afterSingletonsInstantiated() {
    List<SagaRunner<?>> runners = sagaRunners.orderedStream().toList();
    List<SagaTimeoutRunner<?>> timeouts = timeoutRunners.orderedStream().toList();
    SagaTypeOwnership.reportTimeoutRunnersWithoutASagaRunner(runners, timeouts);
    if (!properties.saga().enabled()) {
      return;
    }
    SagaTypeOwnership.requireNoUnclaimedRows(
        runners,
        timeouts,
        sagaStore.getIfUnique(),
        deadLetterStore.getIfUnique(),
        LeadershipBeans.resolve(leadership),
        properties.saga().otherServiceTypes());
  }
}
