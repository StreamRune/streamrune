package org.streamrune.core;

import java.util.Objects;

/**
 * Thrown when an event or snapshot state class has no name under which it can be stored: the {@link
 * EventTypeRegistry} has no canonical name for the class ({@link EventTypeRegistry#eventTypeOf},
 * {@link EventTypeRegistry#stateTypeOf}), or the name it is to be stored under does not identify
 * the class.
 *
 * <p>It is raised before anything is written. It is a deterministic failure that a deployment fixes
 * by registering the class, so {@link CommandFailureClassification} treats it as {@link
 * CommandFailureClassification#isDeterministicPerAggregate deterministic}: a command that fails
 * with it is dead-lettered and does not count toward the circuit breaker. It is not a permanent
 * rejection: nothing about the command is wrong, and a replay succeeds once the class is
 * registered.
 */
public class UnregisteredEventClassException extends EventStoreException {

  private final Class<?> type;

  /**
   * Creates the refusal of a registry that has no canonical name for {@code type}.
   *
   * @param kind {@code "event"} or {@code "state"}: which kind of name is missing
   * @param type the class that has no canonical name
   * @throws IllegalArgumentException if {@code kind} is neither {@code "event"} nor {@code "state"}
   */
  public UnregisteredEventClassException(String kind, Class<?> type) {
    this(type, message(kind, type));
  }

  /**
   * Creates a refusal with a message of the caller's, for a name that does not identify {@code
   * type} in a store's registry.
   *
   * @param type the class of the refused event or state
   * @param message the full message, naming the class and the refused name
   */
  public UnregisteredEventClassException(Class<?> type, String message) {
    super(message);
    this.type = Objects.requireNonNull(type, "type is required");
  }

  private static String message(String kind, Class<?> type) {
    Objects.requireNonNull(type, "type is required");
    String register =
        switch (kind) {
          case "event" -> "registerEvent";
          case "state" -> "registerState";
          case null, default ->
              throw new IllegalArgumentException(
                  "kind must be \"event\" or \"state\", got " + kind);
        };
    return "No %s type name is registered for %s: register the class in the EventTypeRegistry"
            .formatted(kind, type.getName())
        + " (SimpleEventTypeRegistry.Builder#"
        + register
        + ") before it is stored";
  }

  /** The class that has no name under which it can be stored. */
  public Class<?> type() {
    return type;
  }
}
