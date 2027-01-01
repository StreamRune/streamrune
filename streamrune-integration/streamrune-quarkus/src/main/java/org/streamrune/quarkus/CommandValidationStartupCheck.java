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
 * place, and the check then reads that interceptor's validator, as below. The command types are
 * those registered with every {@link VirtualThreadCommandBus} bean, read through {@link
 * CommandConstraints}.
 *
 * <p>With a command validation interceptor, the producer's or the application's, the check refuses
 * the start when a registered command declares constraints the validator that interceptor holds
 * does not know of ({@link CommandConstraints#constrainedTypesUnknownTo}). {@code
 * quarkus-hibernate-validator} builds its validator over the classes of Quarkus' index, so a
 * command compiled in a module Quarkus does not index would pass every dispatch unchecked; the
 * refusal names the commands and how to index their module.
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
   * Creates the check over the command buses, the validators and the interceptors.
   *
   * @param commandBuses every command bus of the application, whatever its qualifiers
   * @param properties the StreamRune configuration
   * @param validators the application's {@code Validator} bean, if any: the one the producer's
   *     interceptor validates with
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
   * @throws IllegalStateException when a registered command declares constraints nothing checks or
   *     the interceptor's validator does not know of
   */
  public void validate(
      @Observes @Priority(Interceptor.Priority.LIBRARY_BEFORE) StartupEvent event) {
    List<Class<?>> registered = new ArrayList<>();
    for (VirtualThreadCommandBus bus : commandBuses) {
      registered.addAll(bus.registeredCommandTypes());
    }
    if (!properties.validationEnabled()) {
      return;
    }
    if (interceptors.isResolvable()) {
      Instance.Handle<BeanValidationInterceptor> handle = interceptors.getHandle();
      try {
        BeanValidationInterceptor interceptor = handle.get();
        if (interceptor != null) {
          List<Class<?>> unknown =
              CommandConstraints.constrainedTypesUnknownTo(interceptor, registered);
          if (!unknown.isEmpty()) {
            throw new IllegalStateException(unknownConstraintsRefusal(unknown));
          }
          return;
        }
      } finally {
        handle.destroy();
      }
    }
    if (!validators.isUnsatisfied()) {
      return;
    }
    String cause = bootstrapFailure();
    if (cause == null) {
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

  static String unknownConstraintsRefusal(List<Class<?>> unknown) {
    return "StreamRune: "
        + CommandConstraints.declare(unknown.size())
        + " Jakarta constraints that the command validation interceptor's Validator does not know"
        + " of: "
        + CommandConstraints.names(unknown.stream().map(Class::getName).toList())
        + ". Command validation is enabled (streamrune.validation-enabled), and that Validator"
        + " would pass these commands unchecked. quarkus-hibernate-validator knows the constraints"
        + " of the classes in Quarkus' index only: index the module that compiles these commands,"
        + " and that of each supertype that declares their constraints"
        + " (quarkus.index-dependency.<name>.group-id and quarkus.index-dependency.<name>.artifact-id"
        + " in application.properties, or a Jandex index or META-INF/beans.xml in each module), or"
        + " set streamrune.validation-enabled=false to run these commands without their constraints"
        + " checked.";
  }

  /** The default provider's bootstrap failure, or {@code null} when it bootstraps. */
  private static String bootstrapFailure() {
    try (var _ = jakarta.validation.Validation.buildDefaultValidatorFactory()) {
      return null;
    } catch (jakarta.validation.ValidationException e) {
      return e.getMessage();
    }
  }
}
