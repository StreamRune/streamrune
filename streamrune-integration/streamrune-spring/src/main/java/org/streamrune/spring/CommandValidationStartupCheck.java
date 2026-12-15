package org.streamrune.spring;

import java.util.ArrayList;
import java.util.List;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.SmartInitializingSingleton;
import org.streamrune.runtime.CommandConstraints;
import org.streamrune.runtime.VirtualThreadCommandBus;

/**
 * With {@code streamrune.validation-enabled} on and no Bean Validation provider to build the
 * command validation interceptor with: refuses the start when a registered command declares Jakarta
 * constraints, which nothing would check, and names the provider's bootstrap failure. Without such
 * a command it logs one WARN naming the registered interfaces and abstract classes that are not
 * sealed, whose subtypes the check cannot see ({@link CommandConstraints#uninspectedCommandTypes}),
 * or, when there is none, one INFO line that command validation has nothing to check.
 *
 * <p>The interceptor's factory reports the missing provider through {@link
 * #providerMissing(String)}. A {@code BeanValidationInterceptor} or {@code Validator} bean of the
 * application takes the provider's place, so this check then has nothing to do. The command types
 * are those registered with every {@link VirtualThreadCommandBus} bean, read through {@link
 * CommandConstraints}. Resolving the buses here creates a bus nothing has created yet (lazy
 * initialization), and with it the interceptor, so the check runs on what the application
 * dispatches through.
 *
 * <p>Runs after all singletons are instantiated, beside the other startup validators.
 */
final class CommandValidationStartupCheck implements SmartInitializingSingleton {

  private static final Logger logger = LoggerFactory.getLogger(CommandValidationStartupCheck.class);

  /** The providers a Spring application adds, as the refusal names them. */
  static final String PROVIDERS =
      "spring-boot-starter-validation, or hibernate-validator with a Jakarta EL implementation";

  private final ObjectProvider<VirtualThreadCommandBus> commandBuses;
  private volatile boolean providerMissing;
  private volatile String cause;

  /**
   * @param commandBuses every command bus of the application context
   */
  CommandValidationStartupCheck(ObjectProvider<VirtualThreadCommandBus> commandBuses) {
    this.commandBuses = commandBuses;
  }

  /**
   * Records that the command validation interceptor could not be built for want of a provider.
   *
   * @param cause the bootstrap failure's message; the first one reported is kept
   */
  void providerMissing(String cause) {
    if (!providerMissing) {
      this.cause = cause;
      providerMissing = true;
    }
  }

  @Override
  public void afterSingletonsInstantiated() {
    List<Class<?>> registered = new ArrayList<>();
    for (VirtualThreadCommandBus bus : commandBuses.orderedStream().toList()) {
      registered.addAll(bus.registeredCommandTypes());
    }
    if (!providerMissing) {
      return;
    }
    List<Class<?>> constrained = CommandConstraints.constrainedCommandTypes(registered);
    if (!constrained.isEmpty()) {
      throw new IllegalStateException(
          CommandConstraints.noProviderRefusal(constrained, PROVIDERS, cause));
    }
    List<Class<?>> uninspected = CommandConstraints.uninspectedCommandTypes(registered);
    if (!uninspected.isEmpty()) {
      logger.warn(CommandConstraints.uninspectedSubtypesWarning(uninspected, PROVIDERS));
      return;
    }
    logger.info(CommandConstraints.NOTHING_TO_VALIDATE);
  }
}
