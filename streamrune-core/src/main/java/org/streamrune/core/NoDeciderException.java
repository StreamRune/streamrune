package org.streamrune.core;

import java.util.List;

/**
 * Exception thrown when no decider is registered for a command type. Provides helpful hints about
 * available commands and registration.
 *
 * <p>Extends {@link IllegalArgumentException} rather than {@link DomainException}: a missing
 * decider registration is a wiring/configuration error by the application developer, not a command
 * rejected by business rules, so it must not be swallowed by {@code catch (DomainException)}
 * handlers at API boundaries.
 */
public class NoDeciderException extends IllegalArgumentException {

  /** The command type that has no decider. */
  private final Class<?> commandType;

  /** The registered command types, listed in the message. */
  private final List<Class<?>> availableCommands;

  /**
   * Creates an exception for a command type that has no decider.
   *
   * @param commandType the command type that has no decider
   * @param availableCommands the registered command types
   */
  public NoDeciderException(Class<?> commandType, List<Class<?>> availableCommands) {
    super(buildMessage(commandType, availableCommands));
    this.commandType = commandType;
    this.availableCommands = List.copyOf(availableCommands);
  }

  /**
   * The command type that has no decider.
   *
   * @return the command type that has no decider
   */
  public Class<?> commandType() {
    return commandType;
  }

  /**
   * The command types that have a decider.
   *
   * @return the command types that have a decider
   */
  public List<Class<?>> availableCommands() {
    return availableCommands;
  }

  private static String buildMessage(Class<?> commandType, List<Class<?>> available) {
    var sb = new StringBuilder();
    sb.append("No decider registered for command interface ")
        .append(commandType.getSimpleName())
        .append(".\n");
    sb.append("Did you forget to call: .register(aggregateType, ")
        .append(commandType.getSimpleName())
        .append(".class, idExtractor, decider) ?\n");
    if (!available.isEmpty()) {
      sb.append("Available commands: ");
      sb.append(
          available.stream().map(Class::getSimpleName).reduce((a, b) -> a + ", " + b).orElse("[]"));
    } else {
      sb.append("Available commands: []");
    }
    sb.append(
        "\nHint: Make sure your command is a sealed interface or class registered with the command bus builder.");
    return sb.toString();
  }
}
