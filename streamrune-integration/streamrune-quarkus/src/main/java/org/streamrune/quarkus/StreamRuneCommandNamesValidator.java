package org.streamrune.quarkus;

import io.quarkus.runtime.StartupEvent;
import jakarta.annotation.Priority;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.context.Dependent;
import jakarta.enterprise.event.Observes;
import jakarta.enterprise.inject.Any;
import jakarta.enterprise.inject.Instance;
import jakarta.interceptor.Interceptor;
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
 * <p>Checks every {@link VirtualThreadCommandBus} bean — the produced one or the application's own.
 * A bus the application produces itself takes the place of the integration's, so a {@code
 * CommandNames} bean the application declares reaches it only through its own builder; without this
 * check such a bean would be silently unused, and the bus would store the default names. The bus is
 * a lazily created singleton, so resolving it here builds it at startup; the refusal therefore
 * fails startup rather than the first command. Every bus, {@code CommandNames} and registry bean is
 * read whatever its qualifiers. A {@code CommandNames} bean is compared by instance, so a bean in
 * the dependent scope (a producer without a scope) is refused: declare it in the singleton or the
 * application scope (Arc injects a normal-scoped bean as its one client proxy).
 */
@ApplicationScoped
public class StreamRuneCommandNamesValidator {

  private final Instance<VirtualThreadCommandBus> commandBuses;
  private final Instance<CommandNames> commandNames;
  private final Instance<CommandTypeRegistry> commandTypeRegistries;

  /**
   * Creates the validator. Every injection point takes the beans whatever their qualifiers: an
   * unqualified {@code Instance} would see only the {@code @Default} beans, and miss a second bus
   * the application qualifies so that it is not injected in the first one's place, or a qualified
   * {@code CommandNames} bean the integration's bus never takes.
   *
   * @param commandBuses every command bus of the application
   * @param commandNames every {@code CommandNames} bean
   * @param commandTypeRegistries every {@code CommandTypeRegistry} bean
   */
  @jakarta.inject.Inject
  public StreamRuneCommandNamesValidator(
      @Any Instance<VirtualThreadCommandBus> commandBuses,
      @Any Instance<CommandNames> commandNames,
      @Any Instance<CommandTypeRegistry> commandTypeRegistries) {
    this.commandBuses = commandBuses;
    this.commandNames = commandNames;
    this.commandTypeRegistries = commandTypeRegistries;
  }

  /**
   * Client-proxy constructor — see {@link StreamRuneConfigValidator#StreamRuneConfigValidator()}
   * for the rationale. Never used for a real instance.
   */
  protected StreamRuneCommandNamesValidator() {
    this.commandBuses = null;
    this.commandNames = null;
    this.commandTypeRegistries = null;
  }

  /**
   * Runs the checks. {@code @Priority} sits on the EVENT PARAMETER (Arc ignores a method-level one
   * for observer ordering), at {@code LIBRARY_BEFORE}, so the check runs before {@link
   * StreamRuneLifecycle} starts any runner; {@code public} for the cross-classloader reason given
   * on {@link StreamRuneConfigValidator#validate}.
   *
   * @param event the Quarkus startup event
   * @throws IllegalStateException with the message of the first check that refuses
   */
  public void validate(
      @Observes @Priority(Interceptor.Priority.LIBRARY_BEFORE) StartupEvent event) {
    requireSingleton(commandNames, "CommandNames");
    requireSingleton(commandTypeRegistries, "CommandTypeRegistry");
    List<CommandNamesWiring.Bus> buses =
        commandBuses.stream()
            .map(
                bus ->
                    new CommandNamesWiring.Bus(
                        bus.commandNames(), bus.commandTypeRegistry(), bus.commandTypes()))
            .toList();
    CommandNamesWiring.check(
        buses, commandNames.stream().toList(), commandTypeRegistries.stream().toList());
  }

  /**
   * Refuses a {@code @Dependent} bean up front: every injection point, the bus's included, gets an
   * instance of its own, so the check by instance could not tell it from a bus built without it.
   */
  private static void requireSingleton(Instance<?> beans, String beanType) {
    for (Instance.Handle<?> handle : beans.handles()) {
      if (handle.getBean().getScope() == Dependent.class) {
        throw new IllegalStateException(CommandNamesWiring.notASingleton(beanType));
      }
    }
  }
}
