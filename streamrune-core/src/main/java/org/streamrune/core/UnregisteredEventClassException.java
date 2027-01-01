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
 * registered. A saga's forward command that fails with it quarantines its saga instead of
 * compensating: the triggering event becomes a saga dead-letter entry, the saga is {@code FAULTED},
 * and a replay of the entry after the fix completes the step.
 */
public class UnregisteredEventClassException extends EventStoreException {

  /** The class that has no name under which it can be stored. */
  private final Class<?> type;

  /**
   * Creates a refusal with a message of the caller's, which names the class and says why it has no
   * name under which it can be stored. A registry with no canonical name for a class uses {@link
   * #forEvent} or {@link #forState} instead.
   *
   * @param type the class of the refused event or state
   * @param message the full message, naming the class
   * @throws NullPointerException if {@code type} is {@code null}
   */
  public UnregisteredEventClassException(Class<?> type, String message) {
    super(message);
    this.type = Objects.requireNonNull(type, "type is required");
  }

  /**
   * Creates a refusal with a message of the caller's and the failure that made the class
   * unnameable: a registry whose {@link EventTypeRegistry#eventTypeOf} throws {@link
   * UnsupportedOperationException} for {@code type}.
   *
   * @param type the class that has no name under which it can be stored
   * @param message the full message, naming the class
   * @param cause the registry's failure
   * @throws NullPointerException if {@code type} is {@code null}
   */
  public UnregisteredEventClassException(Class<?> type, String message, Throwable cause) {
    super(message, cause);
    this.type = Objects.requireNonNull(type, "type is required");
  }

  /**
   * The refusal of a registry that has no canonical event type name for {@code eventClass}, as
   * {@link EventTypeRegistry#eventTypeOf} throws it. The message names the class and the
   * registration that fixes it.
   *
   * @param eventClass the event class without a canonical name
   * @return the refusal
   * @throws NullPointerException if {@code eventClass} is {@code null}
   */
  public static UnregisteredEventClassException forEvent(Class<?> eventClass) {
    return new UnregisteredEventClassException(
        eventClass, message("event", "registerEvent", eventClass));
  }

  /**
   * The refusal of a registry that has no canonical state type name for {@code stateClass}, as
   * {@link EventTypeRegistry#stateTypeOf} throws it. The message names the class and the
   * registration that fixes it.
   *
   * @param stateClass the snapshot state class without a canonical name
   * @return the refusal
   * @throws NullPointerException if {@code stateClass} is {@code null}
   */
  public static UnregisteredEventClassException forState(Class<?> stateClass) {
    return new UnregisteredEventClassException(
        stateClass, message("state", "registerState", stateClass));
  }

  private static String message(String kind, String register, Class<?> type) {
    Objects.requireNonNull(type, "type is required");
    return "No %s type name is registered for %s: register the class in the EventTypeRegistry"
            .formatted(kind, type.getName())
        + " (SimpleEventTypeRegistry.Builder#"
        + register
        + ") before it is stored";
  }

  /**
   * The class that has no name under which it can be stored.
   *
   * @return the class that has no name under which it can be stored
   */
  public Class<?> type() {
    return type;
  }
}
