package org.streamrune.core;

import java.util.Objects;

/**
 * Thrown when a command class has no name under which it can be stored: the {@link
 * CommandTypeRegistry} has no canonical name for it ({@link CommandTypeRegistry#commandTypeOf}).
 *
 * <p>A command is named before anything about it is written: before the inbox lookup, the
 * interceptors and the decider. The refusal is a wiring mistake of the application, fixed by naming
 * the class ({@link CommandNames.Builder#name}, or {@link
 * SimpleCommandTypeRegistry.Builder#registerCommand(String, Class)} on an explicit registry), so
 * {@link CommandFailureClassification} treats it as a {@link
 * CommandFailureClassification#isPermanentRejection permanent rejection}, as it does a missing
 * decider: a command that fails with it is not dead-lettered, since it has no name to be stored
 * under, and does not count toward the circuit breaker.
 *
 * <p>It is an {@link IllegalStateException}, not an {@link IllegalArgumentException}: nothing about
 * the caller's input is wrong, and an application that answers an {@code IllegalArgumentException}
 * as a client error does not answer this one so.
 */
public class UnregisteredCommandClassException extends IllegalStateException {

  /** The class that has no name under which it can be stored. */
  private final Class<?> type;

  /**
   * Creates a refusal with a message of the caller's, which names the class and says why it has no
   * name under which it can be stored. A registry with no canonical name for a class uses {@link
   * #forCommand} instead.
   *
   * @param type the class of the refused command
   * @param message the full message, naming the class
   * @throws NullPointerException if {@code type} is {@code null}
   */
  public UnregisteredCommandClassException(Class<?> type, String message) {
    super(message);
    this.type = Objects.requireNonNull(type, "type is required");
  }

  /**
   * Creates a refusal with a message of the caller's and the failure that made the class
   * unnameable, such as a registry whose {@link CommandTypeRegistry#commandTypeOf} throws {@link
   * UnsupportedOperationException} for {@code type}.
   *
   * @param type the class of the refused command
   * @param message the full message, naming the class
   * @param cause the registry's failure
   * @throws NullPointerException if {@code type} is {@code null}
   */
  public UnregisteredCommandClassException(Class<?> type, String message, Throwable cause) {
    super(message, cause);
    this.type = Objects.requireNonNull(type, "type is required");
  }

  /**
   * The refusal of a registry that has no canonical name for {@code commandClass}, as {@link
   * CommandTypeRegistry#commandTypeOf} throws it. The message names the class and the line that
   * fixes it; for the constant of an enum whose constants have class bodies, which no line can
   * name, it says to remove the bodies and name the enum.
   *
   * @param commandClass the command class without a canonical name
   * @return the refusal
   * @throws NullPointerException if {@code commandClass} is {@code null}
   */
  public static UnregisteredCommandClassException forCommand(Class<?> commandClass) {
    Objects.requireNonNull(commandClass, "commandClass is required");
    Class<?> enumType = CommandNameRules.constantBodyEnumOf(commandClass);
    if (enumType != null) {
      return new UnregisteredCommandClassException(
          commandClass,
          "No command name is registered for %s, so it cannot be dispatched: "
                  .formatted(commandClass.getName())
              + CommandNameRules.constantBodyEnumMessage(enumType));
    }
    String name = CommandNameRules.simpleNameOrPlaceholder(commandClass);
    String literal = CommandNameRules.classLiteral(commandClass);
    return new UnregisteredCommandClassException(
        commandClass,
        ("No command name is registered for %s, so it cannot be dispatched: name it with"
                + " CommandNames.name(\"%s\", %s), or register it with registerCommand(\"%s\", %s)"
                + " on an explicit CommandTypeRegistry")
            .formatted(commandClass.getName(), name, literal, name, literal));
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
