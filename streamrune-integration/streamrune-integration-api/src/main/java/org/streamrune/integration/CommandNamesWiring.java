package org.streamrune.integration;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import org.streamrune.core.CommandNames;
import org.streamrune.core.CommandTypeRegistry;
import org.streamrune.core.Internal;

/**
 * The start-up checks the three framework integrations run over the command names of an
 * application, and the messages they refuse the start with, in one place so the rules and their
 * wording cannot drift between Spring, Quarkus and Micronaut.
 *
 * <p>A command bus names every command once, through its registry, and stores that name in the
 * command inbox, the dead-letter queue and the audit log. A {@link CommandNames} or {@link
 * CommandTypeRegistry} bean the application declares is handed to the bus the integration builds.
 * The checks refuse what would leave stored names other than the ones the application wrote down:
 *
 * <ul>
 *   <li>two {@code CommandNames} beans, or two {@code CommandTypeRegistry} beans ({@link
 *       #requireOneOfEach}): the bus takes one, and which one would depend on the order the
 *       container lists them in;
 *   <li>a {@code CommandNames} bean beside a {@code CommandTypeRegistry} bean ({@link
 *       #requireNotBoth}): the names apply to the registry the bus derives, an explicit registry
 *       names every command itself;
 *   <li>a bean that a command bus of the application was not built with ({@link
 *       #requireEveryBusBuiltWith}): a bus the application builds itself takes the place of the
 *       integration's, and the bean would be silently unused;
 *   <li>two command buses that give one command class two names ({@link #requireAlike}): buses that
 *       share an inbox, a dead-letter queue or an audit log must store one name per command.
 * </ul>
 *
 * @hidden
 */
@Internal
public final class CommandNamesWiring {

  private CommandNamesWiring() {}

  /**
   * What a check reads of one command bus of the application: what its builder was given, and the
   * registry it names commands through.
   *
   * @param commandNames the {@code CommandNames} the bus was built with, if any
   * @param commandTypeRegistry the {@code CommandTypeRegistry} the bus was built with, if any
   * @param commandTypes the registry the bus names every command through
   */
  public record Bus(
      Optional<CommandNames> commandNames,
      Optional<CommandTypeRegistry> commandTypeRegistry,
      CommandTypeRegistry commandTypes) {

    /**
     * Checks the arguments.
     *
     * @throws NullPointerException if an argument is {@code null}
     */
    public Bus {
      Objects.requireNonNull(commandNames, "commandNames");
      Objects.requireNonNull(commandTypeRegistry, "commandTypeRegistry");
      Objects.requireNonNull(commandTypes, "commandTypes");
    }
  }

  /**
   * Runs every check, in the order of the class description.
   *
   * @param buses every command bus of the application, the integration's or the application's own
   * @param commandNames every {@code CommandNames} bean
   * @param commandTypeRegistries every {@code CommandTypeRegistry} bean
   * @throws IllegalStateException with the message of the first check that refuses
   */
  public static void check(
      List<Bus> buses,
      Collection<CommandNames> commandNames,
      Collection<CommandTypeRegistry> commandTypeRegistries) {
    requireOneOfEach(commandNames, commandTypeRegistries);
    requireNotBoth(commandNames, commandTypeRegistries);
    requireEveryBusBuiltWith(buses, commandNames, commandTypeRegistries);
    requireAlike(buses);
  }

  /**
   * Refuses two {@code CommandNames} beans, or two {@code CommandTypeRegistry} beans.
   *
   * @param commandNames every {@code CommandNames} bean
   * @param commandTypeRegistries every {@code CommandTypeRegistry} bean
   * @throws IllegalStateException with {@link #twoCommandNames} or {@link
   *     #twoCommandTypeRegistries}
   */
  public static void requireOneOfEach(
      Collection<CommandNames> commandNames,
      Collection<CommandTypeRegistry> commandTypeRegistries) {
    if (commandNames.size() > 1) {
      throw new IllegalStateException(twoCommandNames(commandNames.size()));
    }
    if (commandTypeRegistries.size() > 1) {
      throw new IllegalStateException(twoCommandTypeRegistries(commandTypeRegistries.size()));
    }
  }

  /**
   * Refuses a {@code CommandNames} bean beside a {@code CommandTypeRegistry} bean.
   *
   * @param commandNames every {@code CommandNames} bean
   * @param commandTypeRegistries every {@code CommandTypeRegistry} bean
   * @throws IllegalStateException with {@link #bothDeclared}
   */
  public static void requireNotBoth(
      Collection<CommandNames> commandNames,
      Collection<CommandTypeRegistry> commandTypeRegistries) {
    if (!commandNames.isEmpty() && !commandTypeRegistries.isEmpty()) {
      throw new IllegalStateException(bothDeclared());
    }
  }

  /**
   * Refuses a {@code CommandNames} or {@code CommandTypeRegistry} bean that a command bus of the
   * application was not built with: not with that instance. An application without a command bus is
   * not refused: a {@code CommandTypeRegistry} bean then serves a dead-letter retry runner over
   * another kind of bus.
   *
   * @param buses every command bus of the application
   * @param commandNames every {@code CommandNames} bean
   * @param commandTypeRegistries every {@code CommandTypeRegistry} bean
   * @throws IllegalStateException with {@link #ignoredCommandNames} or {@link
   *     #ignoredCommandTypeRegistry}
   */
  public static void requireEveryBusBuiltWith(
      List<Bus> buses,
      Collection<CommandNames> commandNames,
      Collection<CommandTypeRegistry> commandTypeRegistries) {
    for (CommandNames names : commandNames) {
      int ignoring = 0;
      for (Bus bus : buses) {
        if (bus.commandNames().orElse(null) != names) {
          ignoring++;
        }
      }
      if (ignoring > 0) {
        throw new IllegalStateException(ignoredCommandNames(ignoring, buses.size()));
      }
    }
    for (CommandTypeRegistry registry : commandTypeRegistries) {
      int ignoring = 0;
      for (Bus bus : buses) {
        if (bus.commandTypeRegistry().orElse(null) != registry) {
          ignoring++;
        }
      }
      if (ignoring > 0) {
        throw new IllegalStateException(ignoredCommandTypeRegistry(ignoring, buses.size()));
      }
    }
  }

  /**
   * Refuses two command buses that give one command class two names: every class both name must
   * have one name.
   *
   * @param buses every command bus of the application
   * @throws IllegalStateException with {@link #busesDisagree}
   */
  public static void requireAlike(List<Bus> buses) {
    for (int i = 0; i < buses.size(); i++) {
      CommandTypeRegistry first = buses.get(i).commandTypes();
      for (int j = i + 1; j < buses.size(); j++) {
        CommandTypeRegistry second = buses.get(j).commandTypes();
        List<Class<?>> shared = new ArrayList<>(first.registeredTypes());
        shared.retainAll(second.registeredTypes());
        shared.sort(Comparator.comparing(Class::getName));
        for (Class<?> commandClass : shared) {
          String one = first.commandTypeOf(commandClass);
          String other = second.commandTypeOf(commandClass);
          if (!one.equals(other)) {
            throw new IllegalStateException(busesDisagree(commandClass, one, other));
          }
        }
      }
    }
  }

  /**
   * {@code count} {@code CommandNames} beans are declared.
   *
   * @param count the number of beans, at least two
   * @return the message
   */
  public static String twoCommandNames(int count) {
    return count
        + " CommandNames beans are declared. The command bus takes one: which names it stored would"
        + " depend on the order the container lists the beans in. Declare one CommandNames bean"
        + " with every name, naming and alias (CommandNames.builder().name(...).alias(...)"
        + ".build()).";
  }

  /**
   * {@code count} {@code CommandTypeRegistry} beans are declared.
   *
   * @param count the number of beans, at least two
   * @return the message
   */
  public static String twoCommandTypeRegistries(int count) {
    return count
        + " CommandTypeRegistry beans are declared. The command bus names every command through"
        + " one registry: which one it took would depend on the order the container lists the"
        + " beans in. Declare one CommandTypeRegistry bean that names every command.";
  }

  /**
   * A {@code CommandNames} bean and a {@code CommandTypeRegistry} bean are declared.
   *
   * @return the message
   */
  public static String bothDeclared() {
    return "A CommandNames bean and a CommandTypeRegistry bean are declared. CommandNames apply to"
        + " the registry the command bus derives from its decider registrations, and an explicit"
        + " registry names every command itself, so the bus takes one or the other. Give the names"
        + " to the registry (registerCommand, registerCommandAlias) and remove the CommandNames"
        + " bean, or remove the registry bean.";
  }

  /**
   * A {@code CommandNames} bean is declared and {@code ignoring} of the application's {@code buses}
   * command buses were not built with it.
   *
   * @param ignoring how many buses were not built with the bean, at least one
   * @param buses how many command buses the application has
   * @return the message
   */
  public static String ignoredCommandNames(int ignoring, int buses) {
    return "A CommandNames bean is declared, and "
        + which(ignoring, buses)
        + " not built with it, so the names stored through that bus are not the names the bean"
        + " gives. A command bus the application builds itself takes the place of the"
        + " integration's: give the bean to every such bus (VirtualThreadCommandBus.builder()"
        + ".commandNames(commandNames)). Declare the bean as a singleton, so that every bus is"
        + " built with the same instance. Or remove the bean.";
  }

  /**
   * A {@code CommandTypeRegistry} bean is declared and {@code ignoring} of the application's {@code
   * buses} command buses were not built with it.
   *
   * @param ignoring how many buses were not built with the bean, at least one
   * @param buses how many command buses the application has
   * @return the message
   */
  public static String ignoredCommandTypeRegistry(int ignoring, int buses) {
    return "A CommandTypeRegistry bean is declared, and "
        + which(ignoring, buses)
        + " not built with it, so the names stored through that bus are not the names the bean"
        + " gives. A command bus the application builds itself takes the place of the"
        + " integration's: give the bean to every such bus (VirtualThreadCommandBus.builder()"
        + ".commandTypeRegistry(registry)). Declare the bean as a singleton, so that every bus is"
        + " built with the same instance. Or remove the bean.";
  }

  /**
   * Two command buses give {@code commandClass} two names.
   *
   * @param commandClass the command class
   * @param one the name one bus gives it
   * @param other the name the other bus gives it
   * @return the message
   */
  public static String busesDisagree(Class<?> commandClass, String one, String other) {
    return "Two VirtualThreadCommandBus beans name "
        + commandClass.getName()
        + " differently: '"
        + one
        + "' and '"
        + other
        + "'. Buses that share a command inbox, a dead-letter queue or an audit log must store one"
        + " name per command: a key one bus stored is refused by the other, and a dead-letter"
        + " entry one bus stored is unknown to a runner that reads with the other's names. Build"
        + " every bus with the same CommandNames, or the same CommandTypeRegistry.";
  }

  private static String which(int ignoring, int buses) {
    if (buses == 1) {
      return "the VirtualThreadCommandBus bean was";
    }
    return ignoring + " of the " + buses + " VirtualThreadCommandBus beans " + verb(ignoring);
  }

  private static String verb(int count) {
    return count == 1 ? "was" : "were";
  }
}
