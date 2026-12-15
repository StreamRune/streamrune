package org.streamrune.micronaut;

import io.micronaut.context.BeanProvider;
import io.micronaut.context.event.ApplicationEventListener;
import io.micronaut.context.event.StartupEvent;
import io.micronaut.core.order.Ordered;
import jakarta.inject.Singleton;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import org.streamrune.core.CommandInterceptor;
import org.streamrune.runtime.CommandConstraints;
import org.streamrune.runtime.VirtualThreadCommandBus;

/**
 * Refuses the start when a command bus validates through the module's command validation
 * interceptor over Micronaut's validator, and a command registered with that bus declares Jakarta
 * constraints but has no Micronaut bean introspection: Micronaut's validator cannot read such a
 * class, so its constraints would not be checked. A command without constraints needs no
 * introspection, and a bus that validates through a {@code BeanValidationInterceptor} of the
 * application (over Hibernate Validator, for example) is not checked.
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
    Set<Class<?>> unchecked = new LinkedHashSet<>();
    for (VirtualThreadCommandBus bus : commandBuses) {
      for (CommandInterceptor interceptor : bus.interceptors()) {
        if (interceptor instanceof IntrospectingBeanValidationInterceptor validating) {
          unchecked.addAll(
              validating.validator().uncheckedConstrainedTypes(bus.registeredCommandTypes()));
        }
      }
    }
    if (!unchecked.isEmpty()) {
      throw new IllegalStateException(refusal(List.copyOf(unchecked)));
    }
  }

  static String refusal(List<Class<?>> unchecked) {
    return "StreamRune: "
        + CommandConstraints.declare(unchecked.size())
        + " Jakarta constraints that would not be checked: "
        + CommandConstraints.names(unchecked.stream().map(Class::getName).toList())
        + ". Command validation is enabled (streamrune.validation-enabled), and Micronaut's"
        + " validator checks only classes with a bean introspection, which these lack. Annotate"
        + " each with @Introspected (or list it in @Introspected(classes = ...)), declare a"
        + " BeanValidationInterceptor bean over a validator that reads classes by reflection, such"
        + " as Hibernate Validator, or set streamrune.validation-enabled=false to run these"
        + " commands without their constraints checked.";
  }
}
