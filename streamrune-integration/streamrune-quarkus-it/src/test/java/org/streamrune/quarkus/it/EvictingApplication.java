package org.streamrune.quarkus.it;

import io.quarkus.arc.properties.IfBuildProperty;
import jakarta.enterprise.inject.Produces;
import jakarta.inject.Singleton;
import org.streamrune.core.EventTypeRegistry;
import org.streamrune.integration.tck.ContractBeans.ContractCommand;
import org.streamrune.integration.tck.ContractBeans.ContractCommandExecuted;
import org.streamrune.integration.tck.ContractBeans.ContractCommandRegistration;
import org.streamrune.integration.tck.ContractBeans.ContractCommandState;
import org.streamrune.integration.tck.ContractBeans.ContractEventTypes;
import org.streamrune.integration.tck.ContractBeans.EvictingProjection;
import org.streamrune.runtime.DeciderRegistration;

/**
 * The projection and the command of {@link QuarkusQueryCacheEvictionTest}, built with the cache.
 */
@Singleton
@IfBuildProperty(name = "streamrune.query-cache.enabled", stringValue = "true")
class EvictingApplication {

  @Produces
  @Singleton
  EvictingProjection evictingProjection() {
    return new EvictingProjection();
  }

  @Produces
  @Singleton
  DeciderRegistration<ContractCommand, ContractCommandState, ContractCommandExecuted>
      contractCommand() {
    return new ContractCommandRegistration().get();
  }

  @Produces
  @Singleton
  EventTypeRegistry eventTypes() {
    return new ContractEventTypes().get();
  }
}
