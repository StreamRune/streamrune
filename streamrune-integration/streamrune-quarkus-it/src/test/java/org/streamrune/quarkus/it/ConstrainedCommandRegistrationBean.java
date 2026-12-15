package org.streamrune.quarkus.it;

import io.quarkus.arc.properties.IfBuildProperty;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Produces;
import jakarta.inject.Singleton;
import org.streamrune.core.EventTypeRegistry;
import org.streamrune.integration.tck.ContractBeans;
import org.streamrune.runtime.DeciderRegistration;

/**
 * Registers {@link ContractBeans.ConstrainedCommand}, a command with a Jakarta constraint compiled
 * in a module that ships no Jandex index and no {@code META-INF/beans.xml}, and its event types,
 * when the configuration sets {@link #REGISTER} (for {@link QuarkusCommandIndexTest}).
 */
@ApplicationScoped
@IfBuildProperty(name = ConstrainedCommandRegistrationBean.REGISTER, stringValue = "true")
public class ConstrainedCommandRegistrationBean {

  /** The build-time key that registers the command. */
  static final String REGISTER = "bootstrap-test.register-constrained-command";

  @Produces
  @Singleton
  DeciderRegistration<
          ContractBeans.ConstrainedCommand,
          ContractBeans.ContractCommandState,
          ContractBeans.ContractCommandExecuted>
      constrainedCommand() {
    return new ContractBeans.ConstrainedCommandRegistration().get();
  }

  /** The command's event types, which the command bus names its events with. */
  @Produces
  @Singleton
  EventTypeRegistry eventTypes() {
    return new ContractBeans.ContractEventTypes().get();
  }
}
