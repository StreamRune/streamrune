package org.streamrune.micronaut;

import io.micronaut.context.BeanProvider;
import io.micronaut.context.event.ApplicationEventListener;
import io.micronaut.context.event.StartupEvent;
import io.micronaut.core.order.Ordered;
import jakarta.inject.Singleton;
import java.util.ArrayList;
import java.util.List;
import org.streamrune.core.CommandNames;
import org.streamrune.core.CommandTypeRegistry;
import org.streamrune.integration.CommandNamesWiring;
import org.streamrune.runtime.VirtualThreadCommandBus;

/**
 * Fails application startup when the application's command names would not be the names its command
 * buses store. Delegates to {@code CommandNamesWiring}, whose checks the three integrations share:
 * two {@link CommandNames} beans or two {@link CommandTypeRegistry} beans, a bean of each, a bean
 * that a {@link VirtualThreadCommandBus} bean was not built with, a bus built with another instance
 * of the bean (a bean that is not a singleton, or a copy given to the bus's builder), a {@code
 * CommandNames} bean without any bus, and two buses that give one command class two names or one
 * name to two classes.
 *
 * <p>Checks every {@link VirtualThreadCommandBus} bean — the module-built one or the application's
 * own. A bus the application defines itself takes the place of the module's, so a {@code
 * CommandNames} bean the application declares reaches it only through its own builder; without this
 * check such a bean would be silently unused, and the bus would store the default names. The bus is
 * a lazily created singleton, so resolving it here builds it at startup; the refusal therefore
 * fails startup rather than the first command. Every bus is read, qualified or not. A {@code
 * CommandNames} bean is compared by instance: declare it {@code @Singleton}, and hand a bus the
 * injected bean, not the result of calling the factory's method again.
 */
@Singleton
public class StreamRuneCommandNamesValidator
    implements ApplicationEventListener<StartupEvent>, Ordered {

  private final BeanProvider<VirtualThreadCommandBus> commandBuses;
  private final BeanProvider<CommandNames> commandNames;
  private final BeanProvider<CommandTypeRegistry> commandTypeRegistries;

  /**
   * Creates the validator.
   *
   * @param commandBuses every command bus of the application
   * @param commandNames every {@code CommandNames} bean
   * @param commandTypeRegistries every {@code CommandTypeRegistry} bean
   */
  public StreamRuneCommandNamesValidator(
      BeanProvider<VirtualThreadCommandBus> commandBuses,
      BeanProvider<CommandNames> commandNames,
      BeanProvider<CommandTypeRegistry> commandTypeRegistries) {
    this.commandBuses = commandBuses;
    this.commandNames = commandNames;
    this.commandTypeRegistries = commandTypeRegistries;
  }

  /**
   * Orders this listener in the validators' tier, ahead of {@link StreamRuneLifecycle}: see {@link
   * StreamRuneAuthorizationValidator#getOrder()}.
   */
  @Override
  public int getOrder() {
    return 1000;
  }

  /**
   * Runs the checks.
   *
   * @param event the startup event
   * @throws IllegalStateException with the message of the first check that refuses
   */
  @Override
  public void onApplicationEvent(StartupEvent event) {
    List<CommandNamesWiring.Bus> buses = new ArrayList<>();
    for (VirtualThreadCommandBus bus : commandBuses) {
      buses.add(
          new CommandNamesWiring.Bus(
              bus.commandNames(), bus.commandTypeRegistry(), bus.commandTypes()));
    }
    CommandNamesWiring.check(buses, all(commandNames), all(commandTypeRegistries));
  }

  private static <T> List<T> all(BeanProvider<T> beans) {
    List<T> all = new ArrayList<>();
    beans.forEach(all::add);
    return all;
  }
}
