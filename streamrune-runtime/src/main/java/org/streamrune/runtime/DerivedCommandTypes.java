package org.streamrune.runtime;

import java.util.Collection;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.stream.Collectors;
import org.streamrune.core.CommandNames;
import org.streamrune.core.CommandTypeRegistry;
import org.streamrune.core.DerivedCommandNaming;

/**
 * The command type registry a {@link VirtualThreadCommandBus} derives from its decider
 * registrations when it is not given one, with the application's {@link CommandNames} applied.
 *
 * <ul>
 *   <li>A sealed command root names every leaf of its hierarchy, through every sealed level, by its
 *       simple name (the default rule).
 *   <li>A concrete root names itself by its simple name.
 *   <li>An interface or abstract root, and an interface or abstract leaf of a sealed root, name
 *       nothing: their implementations cannot be listed, so each is named with {@link
 *       CommandNames.Builder#name}. A sealed root that permits {@code non-sealed interface
 *       Extension} builds; an implementation of {@code Extension} without a name is refused when it
 *       is dispatched, with {@link org.streamrune.core.UnregisteredCommandClassException}, before
 *       anything is written. So is a subclass of a non-final command class.
 *   <li>{@code CommandNames.name} takes precedence over the {@code naming} function of a sealed
 *       root, which takes precedence over the default rule; aliases are read beside the canonical
 *       name.
 * </ul>
 *
 * <p>A class reached through two registrations (a sealed root and one of its subtypes) is named
 * once. Refused at derivation, each with a message that names what to change: a class two
 * registrations name differently (a naming function through one root, the default rule through the
 * other), an override that no registration covers (a stale override), one name derived for two
 * classes (the message says which class takes an explicit name), and every refusal of the name
 * rules.
 */
public final class DerivedCommandTypes implements CommandTypeRegistry {

  private final DerivedCommandNaming.Derived derived;

  private DerivedCommandTypes(DerivedCommandNaming.Derived derived) {
    this.derived = derived;
  }

  /**
   * Derives the command names of {@code registrations}, applying {@code commandNames}.
   *
   * @param registrations the decider registrations, in registration order
   * @param commandNames the application's overrides; {@code CommandNames.builder().build()} for
   *     none
   * @return the derived registry
   * @throws IllegalStateException if a class is given two names, an override covers no
   *     registration, one name is derived for two classes, or a sealed type of a registered
   *     hierarchy reports no permitted subclasses (a GraalVM native image that did not register it
   *     for reflection)
   * @throws IllegalArgumentException if a name breaks the name rules
   * @throws NullPointerException if an argument is {@code null}
   */
  public static DerivedCommandTypes from(
      Collection<? extends DeciderRegistration<?, ?, ?>> registrations, CommandNames commandNames) {
    Objects.requireNonNull(registrations, "registrations is required");
    Objects.requireNonNull(commandNames, "commandNames is required");
    List<Class<?>> roots =
        registrations.stream().<Class<?>>map(DeciderRegistration::commandType).toList();
    return new DerivedCommandTypes(DerivedCommandNaming.derive(roots, commandNames));
  }

  @Override
  public String commandTypeOf(Class<?> commandClass) {
    return derived.registry().commandTypeOf(commandClass);
  }

  @Override
  public Optional<Class<?>> resolveCommandType(String commandType) {
    return derived.registry().resolveCommandType(commandType);
  }

  @Override
  public boolean answersTo(Class<?> commandClass, String storedCommandType) {
    return derived.registry().answersTo(commandClass, storedCommandType);
  }

  @Override
  public Collection<Class<?>> registeredTypes() {
    return derived.registry().registeredTypes();
  }

  /**
   * The start-up line of a bus that uses this registry: every class and its name, marked with where
   * the name came from, then the types whose unnamed implementations or subclasses are refused at
   * dispatch.
   */
  String describe() {
    String names =
        derived.originByClass().entrySet().stream()
            .map(
                e ->
                    e.getKey().getName()
                        + " -> "
                        + derived.registry().commandTypeOf(e.getKey())
                        + " ("
                        + e.getValue().describe()
                        + ")")
            .collect(Collectors.joining(", "));
    String line = "Command names in use: " + (names.isEmpty() ? "none" : names);
    if (derived.unenumerable().isEmpty()) {
      return line;
    }
    return line
        + ". Refused at dispatch unless named with CommandNames.name: "
        + describeUnenumerable(derived.unenumerable());
  }

  /** "implementations of X, subclasses of Y" for the types a derivation cannot enumerate. */
  static String describeUnenumerable(List<Class<?>> unenumerable) {
    return unenumerable.stream()
        .map(
            type ->
                (type.isInterface() || java.lang.reflect.Modifier.isAbstract(type.getModifiers())
                        ? "implementations of "
                        : "subclasses of ")
                    + type.getName())
        .collect(Collectors.joining(", "));
  }
}
