package org.streamrune.integration;

import org.streamrune.core.Internal;

/**
 * The message the three framework integrations refuse startup with when an application registers a
 * decider and declares no {@code EventTypeRegistry}, in one place so the wording cannot drift
 * between Spring, Quarkus and Micronaut.
 *
 * <p>The command bus names every event a decider returns through the registry, and the event store
 * reads each stored name back through the same registry. Without a registry of the application's
 * the bus could name no event, so the start is refused rather than the first command.
 *
 * @hidden
 */
@Internal
public final class EventTypeRegistryWiringMessages {

  private EventTypeRegistryWiringMessages() {}

  /**
   * {@code deciders} {@code DeciderRegistration} beans exist and no {@code EventTypeRegistry} bean
   * does.
   *
   * @param deciders the number of {@code DeciderRegistration} beans, at least one
   * @return the message
   */
  public static String noRegistry(int deciders) {
    return (deciders == 1
            ? "A DeciderRegistration bean is declared"
            : deciders + " DeciderRegistration beans are declared")
        + " and no EventTypeRegistry bean, so the command bus cannot name the events a decider"
        + " returns. Declare an EventTypeRegistry bean that registers every event class a"
        + " decider returns and every snapshot state class, for example"
        + " SimpleEventTypeRegistry.builder().registerEvent(\"OrderPlaced\", OrderPlaced.class)"
        + ".registerState(\"OrderState\", OrderState.class).build(); the event store reads"
        + " with the same bean.";
  }
}
