package org.streamrune.spring;

import java.util.List;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.SmartInitializingSingleton;
import org.streamrune.core.EventStore;
import org.streamrune.core.saga.SagaDeadLetterStore;
import org.streamrune.core.saga.SagaStore;
import org.streamrune.core.subscription.SubscriptionLeadership;
import org.streamrune.runtime.BackgroundRelayHealthContributor;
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
 * SmartLifecycle} starts any subscription. It reads the stores after the schema migration: it
 * obtains the {@link EventStore} bean first, whose creation applies the migration of the selected
 * backend ({@code streamrune.event-store.schema.auto-initialize}), so a first start on a fresh
 * database reads empty tables. A store whose saga types cannot be read refuses the start. With
 * {@code streamrune.saga.enabled=false}, or without a {@link SagaStore} bean, the process keeps no
 * sagas and runs no check. With two {@code SagaStore} beans and none primary the check cannot tell
 * which one to read: it is skipped with a WARN.
 *
 * <p>After the check passes it registers the watch over the same rows ({@link
 * SagaTypeOwnership#watchUnclaimedRows}) as the health component {@code saga-types}: a type another
 * release's process drove at the start is reported once that process stops.
 */
public class SagaTypeOwnershipValidator implements SmartInitializingSingleton {

  private static final Logger LOG = LoggerFactory.getLogger(SagaTypeOwnershipValidator.class);

  private final ObjectProvider<SagaRunner<?>> sagaRunners;
  private final ObjectProvider<SagaTimeoutRunner<?>> timeoutRunners;
  private final ObjectProvider<SagaStore> sagaStore;
  private final ObjectProvider<SagaDeadLetterStore> deadLetterStore;
  private final ObjectProvider<SubscriptionLeadership> leadership;
  private final ObjectProvider<EventStore> eventStore;
  private final ObjectProvider<BackgroundRelayHealthContributor> relayHealth;
  private final StreamRuneProperties properties;

  public SagaTypeOwnershipValidator(
      ObjectProvider<SagaRunner<?>> sagaRunners,
      ObjectProvider<SagaTimeoutRunner<?>> timeoutRunners,
      ObjectProvider<SagaStore> sagaStore,
      ObjectProvider<SagaDeadLetterStore> deadLetterStore,
      ObjectProvider<SubscriptionLeadership> leadership,
      ObjectProvider<EventStore> eventStore,
      ObjectProvider<BackgroundRelayHealthContributor> relayHealth,
      StreamRuneProperties properties) {
    this.sagaRunners = sagaRunners;
    this.timeoutRunners = timeoutRunners;
    this.sagaStore = sagaStore;
    this.deadLetterStore = deadLetterStore;
    this.leadership = leadership;
    this.eventStore = eventStore;
    this.relayHealth = relayHealth;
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
    // The event store's creation applies the schema migration: the stores are read after it.
    eventStore.getIfAvailable();
    SagaStore store = sagaStore.getIfUnique();
    if (store == null) {
      if (sagaStore.stream().findAny().isPresent()) {
        LOG.warn(
            "Two SagaStore beans and none primary: the startup check for sagas of a saga type no"
                + " SagaRunner drives cannot tell which one to read and is skipped. Mark one"
                + " @Primary, or call SagaTypeOwnership.requireNoUnclaimedRows for each store.");
      }
      return;
    }
    SagaDeadLetterStore deadLetters = deadLetterStore.getIfUnique();
    SubscriptionLeadership lead = LeadershipBeans.resolve(leadership);
    List<String> otherServiceTypes = properties.saga().otherServiceTypes();
    SagaTypeOwnership.requireNoUnclaimedRows(
        runners, timeouts, store, deadLetters, lead, otherServiceTypes);
    BackgroundRelayHealthContributor health = relayHealth.getIfAvailable();
    if (health != null) {
      health.registerSagaTypeWatch(
          SagaTypeOwnership.watchUnclaimedRows(
              runners, timeouts, store, deadLetters, lead, otherServiceTypes));
    }
  }
}
