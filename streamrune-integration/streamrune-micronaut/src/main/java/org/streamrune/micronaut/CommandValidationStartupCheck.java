package org.streamrune.micronaut;

import io.micronaut.context.BeanProvider;
import io.micronaut.context.event.ApplicationEventListener;
import io.micronaut.context.event.StartupEvent;
import io.micronaut.core.order.Ordered;
import jakarta.inject.Singleton;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import org.streamrune.core.CommandInterceptor;
import org.streamrune.runtime.CommandConstraints;
import org.streamrune.runtime.VirtualThreadCommandBus;

/**
 * Refuses the start when a command bus validates through the module's command validation
 * interceptor over Micronaut's validator, and a command registered with that bus declares Jakarta
 * constraints that validator would not check:
 *
 * <ul>
 *   <li>the command has no Micronaut bean introspection, so the validator cannot read it;
 *   <li>its introspection holds a constraint or a cascade on a type argument ({@code List<@NotBlank
 *       String>}) without the marker {@code micronaut-validation-processor} writes, so the
 *       validator does not descend into the container;
 *   <li>it declares a constraint on a field or getter its introspection exposes as no readable
 *       property, such as a field without a getter.
 * </ul>
 *
 * <p>A command without constraints needs no introspection, and a bus that validates through a
 * {@code BeanValidationInterceptor} of the application (over Hibernate Validator, for example) is
 * not checked.
 *
 * <p>Checks every {@link VirtualThreadCommandBus} bean, the module-built one or the application's
 * own, against the command types registered with that bus and the chain that bus runs. The bus is a
 * lazily created singleton, so resolving it here builds it at startup; the refusal therefore fails
 * startup rather than the first command.
 */
@Singleton
final class CommandValidationStartupCheck
    implements ApplicationEventListener<StartupEvent>, Ordered {

  private final BeanProvider<VirtualThreadCommandBus> commandBuses;

  /**
   * @param commandBuses every command bus of the application
   */
  CommandValidationStartupCheck(BeanProvider<VirtualThreadCommandBus> commandBuses) {
    this.commandBuses = commandBuses;
  }

  /**
   * The validators' tier, ahead of {@link StreamRuneLifecycle}; see {@link
   * StreamRuneAuthorizationValidator#getOrder()}.
   */
  @Override
  public int getOrder() {
    return 1000;
  }

  @Override
  public void onApplicationEvent(StartupEvent event) {
    Set<Class<?>> unintrospected = new LinkedHashSet<>();
    Set<Class<?>> needingTheProcessor = new LinkedHashSet<>();
    Set<Class<?>> unexposed = new LinkedHashSet<>();
    for (VirtualThreadCommandBus bus : commandBuses) {
      for (CommandInterceptor interceptor : bus.interceptors()) {
        if (interceptor instanceof IntrospectingBeanValidationInterceptor validating) {
          IntrospectionSafeValidator validator = validating.safeValidator();
          unintrospected.addAll(validator.uncheckedConstrainedTypes(bus.registeredCommandTypes()));
          needingTheProcessor.addAll(
              validator.typesNeedingTheValidationProcessor(bus.registeredCommandTypes()));
          unexposed.addAll(validator.typesWithUnexposedConstraints(bus.registeredCommandTypes()));
        }
      }
    }
    List<String> reasons = new ArrayList<>();
    if (!unintrospected.isEmpty()) {
      reasons.add(refusal(List.copyOf(unintrospected)));
    }
    if (!needingTheProcessor.isEmpty()) {
      reasons.add(processorRefusal(List.copyOf(needingTheProcessor)));
    }
    if (!unexposed.isEmpty()) {
      reasons.add(unexposedRefusal(List.copyOf(unexposed)));
    }
    if (!reasons.isEmpty()) {
      throw new IllegalStateException(
          String.join(" ", reasons)
              + " Or set streamrune.validation-enabled=false to run these commands without their"
              + " constraints checked.");
    }
  }

  static String refusal(List<Class<?>> unchecked) {
    return "StreamRune: "
        + CommandConstraints.declare(unchecked.size())
        + " Jakarta constraints that would not be checked: "
        + CommandConstraints.names(unchecked.stream().map(Class::getName).toList())
        + ". Command validation is enabled (streamrune.validation-enabled), and Micronaut's"
        + " validator checks only classes with a bean introspection, which these lack. Annotate"
        + " each with @Introspected (or list it in @Introspected(classes = ...)), or declare a"
        + " BeanValidationInterceptor bean over a validator that reads classes by reflection, such"
        + " as Hibernate Validator.";
  }

  static String processorRefusal(List<Class<?>> types) {
    return "StreamRune: "
        + CommandConstraints.declare(types.size())
        + " Jakarta constraints or cascades on type arguments (such as List<@NotBlank String>)"
        + " that would not be checked: "
        + CommandConstraints.names(types.stream().map(Class::getName).toList())
        + ". Command validation is enabled (streamrune.validation-enabled), and Micronaut's"
        + " validator descends into a type argument only when micronaut-validation-processor"
        + " compiled the command. Add"
        + " annotationProcessor(\"io.micronaut.validation:micronaut-validation-processor\") to the"
        + " build of the module that compiles these commands.";
  }

  static String unexposedRefusal(List<Class<?>> types) {
    return "StreamRune: "
        + CommandConstraints.declare(types.size())
        + " Jakarta constraints on fields or getters that their bean introspection exposes as no"
        + " readable property, which would not be checked: "
        + CommandConstraints.names(types.stream().map(Class::getName).toList())
        + ". Command validation is enabled (streamrune.validation-enabled), and Micronaut's"
        + " validator checks the properties of the introspection only. Give each constrained field"
        + " a public getter (getName(), or isActive() for a boolean), or declare the command as a"
        + " record.";
  }
}
