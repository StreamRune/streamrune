package org.streamrune.core;

import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;

/**
 * The command names an application chooses itself, in place of the names the command bus derives
 * from its decider registrations. Immutable, built explicitly with {@link #builder()}.
 *
 * <pre>{@code
 * var names = CommandNames.builder()
 *     .name("ShipOrder", OrderCommand.Dispatch.class)       // renamed class, stored name kept
 *     .naming(PaymentCommand.class, leaf -> "payment." + leaf.getSimpleName())
 *     .alias("SubmitOrder", OrderCommand.PlaceOrder.class)  // former name, read only
 *     .build();
 * }</pre>
 *
 * <table border="1">
 *   <caption>what each entry means</caption>
 *   <tr><th>entry</th><th>meaning</th></tr>
 *   <tr><td>{@link Builder#name name(name, class)}</td><td>the canonical name of one class, in
 *       place of the default rule; also names an implementation of a non-sealed root or leaf, or a
 *       subclass of a non-final class, which a derivation cannot enumerate</td></tr>
 *   <tr><td>{@link Builder#naming naming(sealedRoot, function)}</td><td>the canonical name of every
 *       leaf of one sealed root</td></tr>
 *   <tr><td>{@link Builder#alias alias(formerName, class)}</td><td>a former name of a class, read
 *       and never written</td></tr>
 * </table>
 *
 * <p><b>Precedence.</b> A class's name is its {@code name} entry; failing that, the name the {@code
 * naming} function of a root it is a leaf of gives it; failing that, the default rule of whoever
 * applies these names. {@link #nameOf} answers the first two, and {@link #namingRootOf} says which
 * root's naming function gave a name. Aliases are read beside the canonical name and never replace
 * it. There is no alias form of {@code naming}: a change of a root's naming writes one {@code
 * alias} per leaf, for as long as rows stored under the former names exist.
 *
 * <p>Every name follows the rules of {@link SimpleCommandTypeRegistry.Builder}: they are checked at
 * the call that gives the name, and for the names of a naming function when {@link Builder#build()}
 * applies it.
 */
public final class CommandNames {

  private final Map<Class<?>, String> names;
  private final Set<Class<?>> namingRoots;
  private final Map<String, Class<?>> aliases;
  private final Map<Class<?>, String> resolved;
  private final Map<Class<?>, Class<?>> namedByRoot;

  private CommandNames(
      Builder builder, Map<Class<?>, String> resolved, Map<Class<?>, Class<?>> namedByRoot) {
    this.names = Collections.unmodifiableMap(new LinkedHashMap<>(builder.names));
    this.namingRoots = Collections.unmodifiableSet(new LinkedHashSet<>(builder.namings.keySet()));
    this.aliases = Collections.unmodifiableMap(new LinkedHashMap<>(builder.aliases));
    this.resolved = Map.copyOf(resolved);
    this.namedByRoot = Map.copyOf(namedByRoot);
  }

  /**
   * Creates a new builder for constructing a {@link CommandNames}.
   *
   * @return a new builder
   */
  public static Builder builder() {
    return new Builder();
  }

  /**
   * The {@link Builder#name name} entries, class to canonical name, in the order they were given.
   *
   * @return an unmodifiable map; empty when none was given
   */
  public Map<Class<?>, String> names() {
    return names;
  }

  /**
   * The sealed roots given a {@link Builder#naming naming} function, in the order they were given.
   * The names the functions gave are answered by {@link #nameOf}; the functions themselves are not
   * exposed, so nothing applies them a second time.
   *
   * @return an unmodifiable set; empty when no naming function was given
   */
  public Set<Class<?>> namingRoots() {
    return namingRoots;
  }

  /**
   * The {@link Builder#alias alias} entries, former name to class, in the order they were given.
   *
   * @return an unmodifiable map; empty when none was given
   */
  public Map<String, Class<?>> aliases() {
    return aliases;
  }

  /**
   * The canonical name these entries give {@code commandClass}: its {@code name} entry, else the
   * name the {@code naming} function of a root it is a leaf of gives it.
   *
   * @param commandClass a command class
   * @return the name, or empty when no entry names the class and the default rule applies
   * @throws NullPointerException if {@code commandClass} is {@code null}
   */
  public Optional<String> nameOf(Class<?> commandClass) {
    Objects.requireNonNull(commandClass, "commandClass is required");
    return Optional.ofNullable(resolved.get(commandClass));
  }

  /**
   * The root whose {@code naming} function gave {@code commandClass} its name.
   *
   * @param commandClass a command class
   * @return the root, or empty when the class's name comes from a {@code name} entry or no entry
   *     names it
   * @throws NullPointerException if {@code commandClass} is {@code null}
   */
  public Optional<Class<?>> namingRootOf(Class<?> commandClass) {
    Objects.requireNonNull(commandClass, "commandClass is required");
    return Optional.ofNullable(namedByRoot.get(commandClass));
  }

  /**
   * Builder for {@link CommandNames}. A {@code name} or {@code alias} is checked at its call: the
   * name rules, one canonical name per class, each name given once, an alias never the canonical
   * name of its own class. A {@code naming} function is applied by {@link #build()}, once every
   * {@code name} entry it gives way to is known.
   */
  public static final class Builder {

    private final Map<Class<?>, String> names = new LinkedHashMap<>();
    private final Map<Class<?>, Function<Class<?>, String>> namings = new LinkedHashMap<>();
    private final Map<String, Class<?>> aliases = new LinkedHashMap<>();
    private final Map<String, Class<?>> classesByName = new HashMap<>();

    private Builder() {}

    /**
     * Gives {@code commandClass} the canonical name {@code name}, in place of the default rule and
     * of the naming function of any root it is a leaf of.
     *
     * @param name the canonical name
     * @param commandClass the class it names: a class a dispatched command is an instance of
     *     exactly
     * @return this builder
     * @throws IllegalArgumentException if {@code name} breaks the name rules, or no command is an
     *     instance of exactly {@code commandClass}: an interface or an abstract class, sealed or
     *     not (a sealed interface or abstract class is never dispatched itself, only its concrete
     *     classes are), or an enum whose constants have class bodies
     * @throws IllegalStateException if {@code commandClass} already has a {@code name} entry, or
     *     {@code name} is already given to another class or as an alias
     * @throws NullPointerException if either argument is {@code null}
     */
    public Builder name(String name, Class<?> commandClass) {
      Objects.requireNonNull(name, "name is required");
      Objects.requireNonNull(commandClass, "commandClass is required");
      requireDispatchable(commandClass);
      CommandNameRules.requireValid(name, commandClass);
      var canonical = names.get(commandClass);
      if (canonical != null) {
        throw new IllegalStateException(
            CommandNameRules.secondCanonicalMessage(
                commandClass, canonical, name, "CommandNames.alias"));
      }
      if (classesByName.get(name) == commandClass) {
        throw new IllegalStateException(
            CommandNameRules.aliasEqualsCanonicalMessage(name, commandClass));
      }
      requireNameFree(name, commandClass);
      names.put(commandClass, name);
      classesByName.put(name, commandClass);
      return this;
    }

    /**
     * Gives every leaf of the sealed hierarchy under {@code sealedRoot} the canonical name {@code
     * naming} returns for it: every concrete class of the hierarchy, as {@link
     * SimpleCommandTypeRegistry.Builder#registerSealed(Class)} walks it. A leaf that is an
     * interface or an abstract class is not named (its implementations are named one by one with
     * {@link #name}), and a leaf with a {@code name} entry keeps it, so {@code naming} is not asked
     * for it.
     *
     * @param sealedRoot a sealed class or interface
     * @param naming the canonical name of each leaf, for example {@code leaf -> "order." +
     *     leaf.getSimpleName()}
     * @return this builder
     * @throws IllegalArgumentException if {@code sealedRoot} is not sealed
     * @throws IllegalStateException if {@code sealedRoot} already has a naming function
     * @throws NullPointerException if either argument is {@code null}
     */
    public Builder naming(Class<?> sealedRoot, Function<Class<?>, String> naming) {
      Objects.requireNonNull(sealedRoot, "sealedRoot is required");
      Objects.requireNonNull(naming, "naming is required");
      if (!sealedRoot.isSealed()) {
        throw new IllegalArgumentException(
            sealedRoot.getName()
                + " is not sealed: a naming function names the leaves of a sealed root; name a"
                + " class of another shape with name(...)");
      }
      if (namings.containsKey(sealedRoot)) {
        throw new IllegalStateException(
            sealedRoot.getName() + " already has a naming function: a root has one");
      }
      namings.put(sealedRoot, naming);
      return this;
    }

    /**
     * Registers {@code formerName} as a former name of {@code commandClass}: rows stored under it
     * are read as {@code commandClass}, and it is never written. The class's canonical name comes
     * from a {@code name} entry, a {@code naming} function or the default rule; the alias may not
     * equal it.
     *
     * @param formerName the former name
     * @param commandClass the class it names
     * @return this builder
     * @throws IllegalArgumentException if {@code formerName} breaks the name rules, or no command
     *     is an instance of exactly {@code commandClass}
     * @throws IllegalStateException if {@code formerName} is already given, as a name or an alias
     * @throws NullPointerException if either argument is {@code null}
     */
    public Builder alias(String formerName, Class<?> commandClass) {
      Objects.requireNonNull(formerName, "formerName is required");
      Objects.requireNonNull(commandClass, "commandClass is required");
      requireDispatchable(commandClass);
      CommandNameRules.requireValid(formerName, commandClass);
      var registered = classesByName.get(formerName);
      if (registered == commandClass && names.containsKey(commandClass)) {
        throw new IllegalStateException(
            CommandNameRules.aliasEqualsCanonicalMessage(formerName, commandClass));
      }
      requireNameFree(formerName, commandClass);
      aliases.put(formerName, commandClass);
      classesByName.put(formerName, commandClass);
      return this;
    }

    /**
     * Applies every naming function and builds an immutable {@link CommandNames}.
     *
     * @return the command names
     * @throws IllegalArgumentException if a naming function returns for a leaf {@code null} or a
     *     name that breaks the name rules (the message names the leaf and the root), or a hierarchy
     *     holds an enum whose constants have class bodies
     * @throws IllegalStateException if two naming functions give one class two names (the message
     *     names both roots); if a name a naming function gives is also given to another class, or
     *     is an alias (two names derived for two classes are refused with a message that says which
     *     class takes an explicit name); or if a sealed type of a hierarchy reports no permitted
     *     subclasses (a GraalVM native image that did not register it for reflection)
     */
    public CommandNames build() {
      var resolved = new LinkedHashMap<>(names);
      var derivedBy = new HashMap<Class<?>, Class<?>>();
      namings.forEach(
          (root, naming) -> {
            for (Class<?> leaf : CommandNameRules.nameableLeaves(root)) {
              if (names.containsKey(leaf)) {
                continue;
              }
              String name = CommandNameRules.applyNaming(naming, leaf, root);
              var earlierRoot = derivedBy.putIfAbsent(leaf, root);
              if (earlierRoot == null) {
                resolved.put(leaf, name);
              } else if (!resolved.get(leaf).equals(name)) {
                throw new IllegalStateException(
                    ("%s is named '%s' by the naming function of %s and '%s' by the naming function"
                            + " of %s: a class has one canonical name. Give it one with"
                            + " CommandNames.name, or keep one naming function for it")
                        .formatted(
                            leaf.getName(),
                            resolved.get(leaf),
                            earlierRoot.getName(),
                            name,
                            root.getName()));
              }
            }
          });
      var byName = new HashMap<String, Class<?>>();
      resolved.forEach(
          (type, name) -> {
            var other = byName.putIfAbsent(name, type);
            if (other == null) {
              return;
            }
            throw new IllegalStateException(
                derivedBy.containsKey(other) && derivedBy.containsKey(type)
                    ? CommandNameRules.collisionMessage(name, other, type, "")
                    : CommandNameRules.duplicateMessage(name, other, type));
          });
      aliases.forEach(
          (alias, type) -> {
            var other = byName.get(alias);
            if (other == type) {
              throw new IllegalStateException(
                  CommandNameRules.aliasEqualsCanonicalMessage(alias, type));
            }
            if (other != null) {
              throw new IllegalStateException(
                  CommandNameRules.duplicateMessage(alias, other, type));
            }
          });
      return new CommandNames(this, resolved, derivedBy);
    }

    private void requireNameFree(String name, Class<?> type) {
      var registered = classesByName.get(name);
      if (registered != null) {
        throw new IllegalStateException(CommandNameRules.duplicateMessage(name, registered, type));
      }
    }

    private static void requireDispatchable(Class<?> type) {
      CommandNameRules.requireDispatchable(
          type, "Name its concrete classes with naming(...), or each with name(...)");
    }
  }
}
