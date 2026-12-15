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
import org.streamrune.core.Internal;
import org.streamrune.runtime.BeanValidationInterceptor;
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
 * <p>The provider is missing when no {@code Validator} bean exists and the default provider does
 * not bootstrap, which is when {@link StreamRuneProducers#beanValidationInterceptor} produces no
 * interceptor. A {@code BeanValidationInterceptor} bean of the application takes the producer's
 * place, so this check then has nothing to do. The command types are those registered with every
 * {@link VirtualThreadCommandBus} bean, read through {@link CommandConstraints}.
 *
 * @hidden
 */
@Internal
@ApplicationScoped
public class CommandValidationStartupCheck {

  private static final Logger logger = LoggerFactory.getLogger(CommandValidationStartupCheck.class);

  /** The providers a Quarkus application adds, as the refusal names them. */
  static final String PROVIDERS = "quarkus-hibernate-validator";

  private final Instance<VirtualThreadCommandBus> commandBuses;
  private final StreamRuneQuarkusProperties properties;
  private final Instance<jakarta.validation.Validator> validators;
  private final Instance<BeanValidationInterceptor> interceptors;

  /**
   * @param commandBuses every command bus of the application, whatever its qualifiers
   * @param properties the StreamRune configuration
   * @param validators the application's {@code Validator} bean, if any
   * @param interceptors the command validation interceptor: the producer's, or the application's
   */
  @jakarta.inject.Inject
  public CommandValidationStartupCheck(
      @Any Instance<VirtualThreadCommandBus> commandBuses,
      StreamRuneQuarkusProperties properties,
      Instance<jakarta.validation.Validator> validators,
      Instance<BeanValidationInterceptor> interceptors) {
    this.commandBuses = commandBuses;
    this.properties = properties;
    this.validators = validators;
    this.interceptors = interceptors;
  }

  /**
   * Client-proxy constructor — see {@link StreamRuneConfigValidator#StreamRuneConfigValidator()}
   * for the rationale. Never used for a real instance.
   */
  protected CommandValidationStartupCheck() {
    this.commandBuses = null;
    this.properties = null;
    this.validators = null;
    this.interceptors = null;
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
    if (!properties.validationEnabled() || !validators.isUnsatisfied()) {
      return;
    }
    String cause = bootstrapFailure();
    if (cause == null || applicationInterceptor()) {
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

  /** The default provider's bootstrap failure, or {@code null} when it bootstraps. */
  private static String bootstrapFailure() {
    try (var factory = jakarta.validation.Validation.buildDefaultValidatorFactory()) {
      return null;
    } catch (jakarta.validation.ValidationException e) {
      return e.getMessage();
    }
  }

  /** Whether a {@code BeanValidationInterceptor} of the application replaces the producer's. */
  private boolean applicationInterceptor() {
    if (!interceptors.isResolvable()) {
      return false;
    }
    Instance.Handle<BeanValidationInterceptor> handle = interceptors.getHandle();
    try {
      return handle.get() != null;
    } finally {
      handle.destroy();
    }
  }
}
