package org.streamrune.core;

import java.util.Collection;
import java.util.Optional;

/**
 * Registry of the names commands are stored under, in both directions: it names a command class
 * ({@link #commandTypeOf}) and resolves a stored name to its class ({@link #resolveCommandType}).
 * The command bus names each command once, when it is dispatched, and that one name is what the
 * {@link CommandInbox} records for a keyed command, what a {@link DeadLetterQueue} entry stores,
 * and what interceptors, the audit log, metrics and spans see. Populate it with {@link
 * SimpleCommandTypeRegistry.Builder}.
 *
 * <p>A class has one <b>canonical</b> name: the name it is written under, and a name the registry
 * resolves back to that class. A registry may also resolve <b>aliases</b>, former names of a class
 * that inbox rows and dead-letter entries already stored under them still carry; an alias is read
 * and never written, so {@link #commandTypeOf} never returns one. Renaming a command's stored name
 * is therefore a registry change: the new name becomes canonical and the old one an alias.
 *
 * <p>Naming is by exact class: a subclass of a registered class has no name until it is named
 * itself. Every method is abstract: a registry that cannot name a class for storage cannot be used
 * to dispatch one.
 */
public interface CommandTypeRegistry {

  /**
   * Returns the canonical name of {@code commandClass}: the name a command of exactly that class is
   * stored under.
   *
   * <p>A name follows the rules of {@link SimpleCommandTypeRegistry.Builder}: non-blank, at most
   * {@value CommandInbox#MAX_COMMAND_TYPE_LENGTH} code points, its first character one a Java
   * identifier can start with, every other one part of a Java identifier and neither a control, a
   * format nor a default-ignorable character, or one of {@code .}, {@code -} and {@code :}; not
   * starting with {@code GDPR_} in any letter case. The command bus checks the name of every class
   * it routes when it is built and of every command it dispatches, and refuses a command whose name
   * breaks a rule with {@link UnregisteredCommandClassException} before anything is written.
   *
   * @param commandClass the class of the command to dispatch
   * @return the canonical name of {@code commandClass}
   * @throws UnregisteredCommandClassException if the registry has no canonical name for {@code
   *     commandClass}
   * @throws NullPointerException if {@code commandClass} is {@code null}
   */
  String commandTypeOf(Class<?> commandClass);

  /**
   * Resolves a stored name, canonical or alias, to its command class. An unknown name is an
   * expected state of a dead-letter queue during a rollout (an entry written by another release),
   * so it is answered with an empty result, not refused: the caller decides.
   *
   * @param commandType the stored name
   * @return the class the name belongs to, or empty when no registered class answers to it
   * @throws NullPointerException if {@code commandType} is {@code null}
   */
  Optional<Class<?>> resolveCommandType(String commandType);

  /**
   * Whether {@code storedCommandType} is the canonical name or an alias of exactly {@code
   * commandClass}: whether a row stored under that name was recorded for a command of this class.
   *
   * @param commandClass the class of the command presenting itself
   * @param storedCommandType the name a row was stored under
   * @return {@code true} when the name belongs to {@code commandClass}
   * @throws NullPointerException if either argument is {@code null}
   */
  boolean answersTo(Class<?> commandClass, String storedCommandType);

  /**
   * Returns every command class this registry names, each once however many names resolve to it.
   *
   * @return an unmodifiable collection of the registered command classes; never {@code null}
   */
  Collection<Class<?>> registeredTypes();
}
