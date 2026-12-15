package org.streamrune.quarkus;

import io.quarkus.runtime.StartupEvent;
import jakarta.annotation.Priority;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.event.Observes;
import jakarta.enterprise.inject.Any;
import jakarta.enterprise.inject.Instance;
import jakarta.interceptor.Interceptor;
import java.util.ArrayList;
import java.util.List;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.streamrune.runtime.CommandConstraints;
import org.streamrune.runtime.VirtualThreadCommandBus;

/**
 * With {@code streamrune.validation-enabled} on and no Bean Validation provider to build the
 * command validation interceptor with: refuses the start when a registered command declares Jakarta
 * constraints, which nothing would check, and otherwise logs one INFO line that command validation
 * has nothing to check.
 *
 * <p>The interceptor's producer reports the missing provider through {@link #providerMissing()}. A
 * {@code BeanValidationInterceptor} or {@code Validator} bean of the application takes the
 * provider's place, so this check then has nothing to do. The command types are those registered
 * with every {@link VirtualThreadCommandBus} bean, read through {@link CommandConstraints}. The bus
 * is a lazily created singleton, so resolving it here builds it, and with it the interceptor,
 * before the flag is read.
 */
@ApplicationScoped
public class CommandValidationStartupCheck {

  private static final Logger logger = LoggerFactory.getLogger(CommandValidationStartupCheck.class);

  /** The providers a Quarkus application adds, as the refusal names them. */
  static final String PROVIDERS = "quarkus-hibernate-validator, or hibernate-validator";

  private final Instance<VirtualThreadCommandBus> commandBuses;
  private volatile boolean providerMissing;

  /**
   * @param commandBuses every command bus of the application, whatever its qualifiers
   */
  @jakarta.inject.Inject
  public CommandValidationStartupCheck(@Any Instance<VirtualThreadCommandBus> commandBuses) {
    this.commandBuses = commandBuses;
  }

  /**
   * Client-proxy constructor — see {@link StreamRuneConfigValidator#StreamRuneConfigValidator()}
   * for the rationale. Never used for a real instance.
   */
  protected CommandValidationStartupCheck() {
    this.commandBuses = null;
  }

  /** Records that the command validation interceptor could not be built for want of a provider. */
  public void providerMissing() {
    providerMissing = true;
  }

  /**
   * Runs the check. {@code @Priority} sits on the EVENT PARAMETER, at {@code LIBRARY_BEFORE}, so
   * the check runs before {@link StreamRuneLifecycle} starts any runner; {@code public} for the
   * cross-classloader reason given on {@link StreamRuneConfigValidator#validate}.
   *
   * @param event the Quarkus startup event
   * @throws IllegalStateException when a registered command declares constraints nothing checks
   */
  public void validate(
      @Observes @Priority(Interceptor.Priority.LIBRARY_BEFORE) StartupEvent event) {
    List<Class<?>> registered = new ArrayList<>();
    for (VirtualThreadCommandBus bus : commandBuses) {
      registered.addAll(bus.registeredCommandTypes());
    }
    if (!providerMissing) {
      return;
    }
    List<Class<?>> constrained = CommandConstraints.constrainedCommandTypes(registered);
    if (!constrained.isEmpty()) {
      throw new IllegalStateException(CommandConstraints.noProviderRefusal(constrained, PROVIDERS));
    }
    logger.info(CommandConstraints.NOTHING_TO_VALIDATE);
  }
}
