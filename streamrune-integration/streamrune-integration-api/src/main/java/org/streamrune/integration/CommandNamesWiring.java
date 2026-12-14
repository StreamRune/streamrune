package org.streamrune.integration;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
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
 *       integration's, and the bean would be silently unused; a bus built with another instance of
 *       the bean, which is not a singleton then; and a {@code CommandNames} bean in an application
 *       without a command bus;
 *   <li>two command buses that give one command class two names ({@link #requireAlike}), or one
 *       name to two classes ({@link #requireOneClassPerName}): buses that share an inbox, a
 *       dead-letter queue or an audit log must store one name per command, and read each name as
 *       one class.
 * </ul>
 *
 * <p>{@link #replayRegistry} chooses the registry a dead-letter retry runner reads with when the
 * command bus it replays on is not a {@code VirtualThreadCommandBus}.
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
    requireOneClassPerName(buses);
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
   * application was not built with: not with that instance. A bus built with another instance of
   * equal content was given a second instance of the bean, which is then not a singleton. A {@code
   * CommandNames} bean in an application without a command bus is refused too: only a bus applies
   * it. A {@code CommandTypeRegistry} bean without a command bus is not refused: it then serves a
   * dead-letter retry runner over another kind of bus.
   *
   * @param buses every command bus of the application
   * @param commandNames every {@code CommandNames} bean
   * @param commandTypeRegistries every {@code CommandTypeRegistry} bean
   * @throws IllegalStateException with {@link #ignoredCommandNames}, {@link
   *     #ignoredCommandTypeRegistry}, {@link #notASingleton} or {@link #unusedCommandNames}
   */
  public static void requireEveryBusBuiltWith(
      List<Bus> buses,
      Collection<CommandNames> commandNames,
      Collection<CommandTypeRegistry> commandTypeRegistries) {
    for (CommandNames names : commandNames) {
      if (buses.isEmpty()) {
        throw new IllegalStateException(unusedCommandNames());
      }
      int ignoring = 0;
      for (Bus bus : buses) {
        CommandNames given = bus.commandNames().orElse(null);
        if (given == names) {
          continue;
        }
        if (given != null && sameNames(given, names)) {
          throw new IllegalStateException(notASingleton("CommandNames"));
        }
        ignoring++;
      }
      if (ignoring > 0) {
        throw new IllegalStateException(ignoredCommandNames(ignoring, buses.size()));
      }
    }
    for (CommandTypeRegistry registry : commandTypeRegistries) {
      int ignoring = 0;
      for (Bus bus : buses) {
        CommandTypeRegistry given = bus.commandTypeRegistry().orElse(null);
        if (given == registry) {
          continue;
        }
        if (given != null && sameNames(given, registry)) {
          throw new IllegalStateException(notASingleton("CommandTypeRegistry"));
        }
        ignoring++;
      }
      if (ignoring > 0) {
        throw new IllegalStateException(ignoredCommandTypeRegistry(ignoring, buses.size()));
      }
    }
  }

  /** Whether two {@code CommandNames} hold the same names, namings and aliases. */
  private static boolean sameNames(CommandNames one, CommandNames other) {
    return one.names().equals(other.names())
        && one.aliases().equals(other.aliases())
        && one.namingRoots().equals(other.namingRoots());
  }

  /** Whether two registries name the same classes alike. */
  private static boolean sameNames(CommandTypeRegistry one, CommandTypeRegistry other) {
    try {
      if (!Set.copyOf(one.registeredTypes()).equals(Set.copyOf(other.registeredTypes()))) {
        return false;
      }
      for (Class<?> commandClass : one.registeredTypes()) {
        if (!one.commandTypeOf(commandClass).equals(other.commandTypeOf(commandClass))) {
          return false;
        }
      }
      return true;
    } catch (RuntimeException e) {
      return false;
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
   * Refuses two command buses that give one name to two classes: a name one bus gives a class — the
   * canonical name it writes, or an alias its {@code CommandNames} keeps — must, when the other bus
   * resolves it at all, as a canonical name or as an alias, resolve to the same class. Both
   * directions are checked. The aliases of an explicit registry are not listed by {@code
   * CommandTypeRegistry}, so they are compared only where the other bus gives the same name.
   *
   * @param buses every command bus of the application
   * @throws IllegalStateException with {@link #busesCollide}
   */
  public static void requireOneClassPerName(List<Bus> buses) {
    for (int i = 0; i < buses.size(); i++) {
      for (int j = 0; j < buses.size(); j++) {
        if (i == j) {
          continue;
        }
        CommandTypeRegistry writer = buses.get(i).commandTypes();
        CommandTypeRegistry reader = buses.get(j).commandTypes();
        List<Class<?>> written = new ArrayList<>(writer.registeredTypes());
        written.sort(Comparator.comparing(Class::getName));
        for (Class<?> commandClass : written) {
          requireReadAs(reader, writer.commandTypeOf(commandClass), commandClass);
        }
        Optional<CommandNames> names = buses.get(i).commandNames();
        if (names.isPresent()) {
          List<String> aliases = new ArrayList<>(names.get().aliases().keySet());
          aliases.sort(Comparator.naturalOrder());
          for (String alias : aliases) {
            requireReadAs(reader, alias, names.get().aliases().get(alias));
          }
        }
      }
    }
  }

  /** Refuses when {@code reader} resolves {@code name} to another class than {@code expected}. */
  private static void requireReadAs(CommandTypeRegistry reader, String name, Class<?> expected) {
    Optional<Class<?>> read = reader.resolveCommandType(name);
    if (read.isPresent() && read.get() != expected) {
      throw new IllegalStateException(busesCollide(name, expected, read.get()));
    }
  }

  /**
   * The registry a dead-letter retry runner reads stored command names with when the command bus it
   * replays on is not a {@code VirtualThreadCommandBus}, which the runner cannot read the registry
   * from: the application's {@code CommandTypeRegistry} bean, which every bus is built with, else
   * the registry of the one {@code VirtualThreadCommandBus} bean.
   *
   * @param commandBus the class of the command bus the runner replays on
   * @param busRegistries the registries of the application's {@code VirtualThreadCommandBus} beans
   * @param commandTypeRegistries the application's {@code CommandTypeRegistry} beans, at most one
   * @return the registry the runner reads with
   * @throws IllegalStateException with {@link #noReplayRegistry} when there is neither, or {@link
   *     #replayRegistryAmbiguous} when there are several buses and no registry bean
   */
  public static CommandTypeRegistry replayRegistry(
      Class<?> commandBus,
      List<CommandTypeRegistry> busRegistries,
      Collection<CommandTypeRegistry> commandTypeRegistries) {
    if (commandTypeRegistries.size() == 1) {
      return commandTypeRegistries.iterator().next();
    }
    if (busRegistries.size() == 1) {
      return busRegistries.getFirst();
    }
    if (busRegistries.size() > 1) {
      throw new IllegalStateException(replayRegistryAmbiguous(commandBus, busRegistries.size()));
    }
    throw new IllegalStateException(noReplayRegistry(commandBus));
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
        + ".commandNames(commandNames)), or remove the bean. A CommandNames bean serves buses"
        + " with the same command roots only, since a name for a class a bus does not register is"
        + " refused on that bus: for buses with other roots, give each its own CommandNames, with"
        + " no bean, or declare one CommandTypeRegistry bean that names the commands of every bus"
        + " and build every bus with it.";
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
        + ".commandTypeRegistry(registry)), or remove the bean.";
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

  /**
   * Two command buses give the name {@code name} to two classes.
   *
   * @param name the name
   * @param one the class one bus writes under the name
   * @param other the class the other bus reads the name as
   * @return the message
   */
  public static String busesCollide(String name, Class<?> one, Class<?> other) {
    return "Two VirtualThreadCommandBus beans give the name '"
        + name
        + "' to two classes: one to "
        + one.getName()
        + ", the other to "
        + other.getName()
        + ". Buses that share a command inbox, a dead-letter queue or an audit log must read every"
        + " name as one class: a dead-letter entry one bus stored would be replayed as the other"
        + " class, and the audit log would hold two commands under one name. Give one of the"
        + " classes another name: on the bus that registers it, with a CommandNames of that bus"
        + " (CommandNames.name) and no CommandNames bean, or in one CommandTypeRegistry bean that"
        + " names the commands of every bus, with every bus built with it.";
  }

  /**
   * A command bus was built with another instance of a {@code CommandNames} or {@code
   * CommandTypeRegistry} bean, with the same names.
   *
   * @param beanType {@code CommandNames} or {@code CommandTypeRegistry}
   * @return the message
   */
  public static String notASingleton(String beanType) {
    return "A VirtualThreadCommandBus bean was built with another instance of the "
        + beanType
        + " bean, with the same names. The start-up check compares the bean each bus was built"
        + " with by instance, so that a bus built with other names is never taken for one built"
        + " with the bean. Either the bean is not a singleton, and every injection point gets an"
        + " instance of its own (a producer without a scope on Quarkus, which is @Dependent; a"
        + " @Bean without a scope on Micronaut; a prototype bean on Spring): declare it"
        + " @Singleton, or @ApplicationScoped on Quarkus, or the default scope on Spring. Or the"
        + " bus's builder was given a copy: a @Bean method called directly returns a new instance"
        + " (Spring @Configuration(proxyBeanMethods = false), a Micronaut @Factory): inject the bean"
        + " into the method that builds the bus and pass it, instead of calling its method.";
  }

  /**
   * A {@code CommandNames} bean is declared and the application has no command bus bean.
   *
   * @return the message
   */
  public static String unusedCommandNames() {
    return "A CommandNames bean is declared and the application has no VirtualThreadCommandBus"
        + " bean, so nothing applies the names: only a command bus does. Expose the bus the"
        + " application builds as a VirtualThreadCommandBus bean, or give the names to the bus"
        + " directly (VirtualThreadCommandBus.builder().commandNames(commandNames)) and remove the"
        + " bean.";
  }

  /**
   * The dead-letter retry runner replays on a command bus it cannot read the names from, and the
   * application declares no registry to read them with.
   *
   * @param commandBus the class of the command bus the runner replays on
   * @return the message
   */
  public static String noReplayRegistry(Class<?> commandBus) {
    return "The dead-letter retry runner replays on the CommandBus bean "
        + commandBus.getName()
        + ", which is not a VirtualThreadCommandBus, so it cannot read from it the names the bus"
        + " stores commands under, and the application has no VirtualThreadCommandBus bean and no"
        + " CommandTypeRegistry bean to read them from. Declare the registry the bus names"
        + " commands with as a CommandTypeRegistry bean, expose the VirtualThreadCommandBus behind"
        + " the bean as a bean of its own, declare a DeadLetterRetryRunner bean of your own, or"
        + " set streamrune.dead-letter.enabled=false.";
  }

  /**
   * The dead-letter retry runner replays on a command bus it cannot read the names from, and the
   * application has several command buses and no registry bean.
   *
   * @param commandBus the class of the command bus the runner replays on
   * @param buses how many {@code VirtualThreadCommandBus} beans the application has
   * @return the message
   */
  public static String replayRegistryAmbiguous(Class<?> commandBus, int buses) {
    return "The dead-letter retry runner replays on the CommandBus bean "
        + commandBus.getName()
        + ", which is not a VirtualThreadCommandBus, and the application has "
        + buses
        + " VirtualThreadCommandBus beans: the runner cannot tell which one names the commands it"
        + " replays, and a name only another of them registers would stay unknown to it. Declare"
        + " the registry the commands are named with as a CommandTypeRegistry bean and build"
        + " every bus with it, or declare a DeadLetterRetryRunner bean of your own.";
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
