package org.streamrune.spring;

import java.util.List;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.SmartInitializingSingleton;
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
 * <p>Checks every {@link VirtualThreadCommandBus} bean — the auto-configured one or the
 * application's own. A bus the application builds itself takes the place of the auto-configured
 * one, so a {@code CommandNames} bean the application declares reaches it only through its own
 * builder; without this check such a bean would be silently unused, and the bus would store the
 * default names. Resolving the beans here also creates a bus nothing has created yet (lazy
 * initialization), so the refusal happens at startup rather than on the first command.
 *
 * <p>Runs after all singletons are instantiated.
 */
public class StreamRuneCommandNamesValidator implements SmartInitializingSingleton {

  private final ObjectProvider<VirtualThreadCommandBus> commandBuses;
  private final ObjectProvider<CommandNames> commandNames;
  private final ObjectProvider<CommandTypeRegistry> commandTypeRegistries;

  /**
   * Creates the validator.
   *
   * @param commandBuses every command bus of the application context
   * @param commandNames every {@code CommandNames} bean
   * @param commandTypeRegistries every {@code CommandTypeRegistry} bean
   */
  public StreamRuneCommandNamesValidator(
      ObjectProvider<VirtualThreadCommandBus> commandBuses,
      ObjectProvider<CommandNames> commandNames,
      ObjectProvider<CommandTypeRegistry> commandTypeRegistries) {
    this.commandBuses = commandBuses;
    this.commandNames = commandNames;
    this.commandTypeRegistries = commandTypeRegistries;
  }

  /**
   * Runs the checks.
   *
   * @throws IllegalStateException with the message of the first check that refuses
   */
  @Override
  public void afterSingletonsInstantiated() {
    List<CommandNamesWiring.Bus> buses =
        commandBuses
            .orderedStream()
            .map(
                bus ->
                    new CommandNamesWiring.Bus(
                        bus.commandNames(), bus.commandTypeRegistry(), bus.commandTypes()))
            .toList();
    CommandNamesWiring.check(
        buses,
        commandNames.orderedStream().toList(),
        commandTypeRegistries.orderedStream().toList());
  }
}
