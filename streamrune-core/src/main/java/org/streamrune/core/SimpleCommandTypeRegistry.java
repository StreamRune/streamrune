package org.streamrune.core;

import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;

/**
 * Default builder-based implementation of {@link CommandTypeRegistry}. Immutable after
 * construction.
 *
 * <p>Usage:
 *
 * <pre>{@code
 * var registry = SimpleCommandTypeRegistry.builder()
 *     .registerSealed(OrderCommand.class)
 *     .registerCommandAlias("SubmitOrder", OrderCommand.PlaceOrder.class)
 *     .registerSealed(PaymentCommand.class, leaf -> "payment." + leaf.getSimpleName())
 *     .registerCommand("refund.Issue", IssueRefund.class)
 *     .build();
 * }</pre>
 *
 * <p>Each command class has exactly one canonical name, the name {@link #commandTypeOf} returns. A
 * class may also have aliases: names {@link #resolveCommandType} and {@link #answersTo} read as the
 * class and that are never written. Naming is by exact class: a subclass of a registered class has
 * no name until it is registered itself.
 */
public final class SimpleCommandTypeRegistry implements CommandTypeRegistry {

  private final Map<String, Class<?>> classesByName;
  private final Map<Class<?>, String> namesByClass;

  private SimpleCommandTypeRegistry(Builder builder) {
    this.classesByName = Map.copyOf(builder.classesByName);
    this.namesByClass = Collections.unmodifiableMap(new LinkedHashMap<>(builder.canonicalNames));
  }

  /**
   * Creates a new builder for constructing a {@link SimpleCommandTypeRegistry}.
   *
   * @return a new builder
   */
  public static Builder builder() {
    return new Builder();
  }

  /**
   * {@inheritDoc}
   *
   * @throws UnregisteredCommandClassException if {@code commandClass} is not registered with a
   *     canonical name
   */
  @Override
  public String commandTypeOf(Class<?> commandClass) {
    Objects.requireNonNull(commandClass, "commandClass is required");
    var name = namesByClass.get(commandClass);
    if (name == null) {
      throw UnregisteredCommandClassException.forCommand(commandClass);
    }
    return name;
  }

  @Override
  public Optional<Class<?>> resolveCommandType(String commandType) {
    Objects.requireNonNull(commandType, "commandType is required");
    return Optional.ofNullable(classesByName.get(commandType));
  }

  @Override
  public boolean answersTo(Class<?> commandClass, String storedCommandType) {
    Objects.requireNonNull(commandClass, "commandClass is required");
    Objects.requireNonNull(storedCommandType, "storedCommandType is required");
    return classesByName.get(storedCommandType) == commandClass;
  }

  @Override
  public Collection<Class<?>> registeredTypes() {
    // Registration order; aliases add no class: every alias points at a class with a canonical
    // name.
    return namesByClass.keySet();
  }

  /**
   * Builder for {@link SimpleCommandTypeRegistry}.
   *
   * <p>Every name is checked at the registering call. A command name is non-blank and at most
   * {@value CommandInbox#MAX_COMMAND_TYPE_LENGTH} characters long, counted in code points. Its
   * first character can start a Java identifier ({@link Character#isJavaIdentifierStart(int)});
   * every other character is part of a Java identifier and not ignorable in one ({@link
   * Character#isJavaIdentifierPart(int)} and not {@link Character#isIdentifierIgnorable(int)}: no
   * control or format character, no zero-width or bidirectional control), or one of {@code .},
   * {@code -} and {@code :}. No character of a name, the first included, is a Unicode {@code
   * Default_Ignorable_Code_Point}: a character that renders as nothing, such as a filler letter
   * (U+3164), a variation selector (U+FE0F) or a combining grapheme joiner (U+034F), would make two
   * names that look alike and differ. Every Java simple name without such invisible characters
   * passes, non-ASCII letters included; {@code /}, whitespace and quotes do not, so a name is safe
   * in a span name, a metric tag, a thread name and a log line. A name may not start with {@code
   * GDPR_}, in any letter case: the framework's GDPR audit rows use that prefix in the same {@code
   * audit_log} column. A refused name is an {@link IllegalArgumentException} naming the class.
   *
   * <p>A name is registered once, whether canonical or alias; a class has one canonical name; an
   * alias is never the canonical name of its own class. Each conflict is an {@link
   * IllegalStateException} naming both parties. Two classes given one <em>derived</em> name (by
   * {@link #registerCommand(Class)} or {@link #registerSealed}) are refused with a message that
   * says which of the two takes an explicit name, and how: {@link #registerCommand(String, Class)}
   * for a class registered on its own, a naming function for a class of a hierarchy registered with
   * {@link #registerSealed}, which cannot also be registered on its own.
   *
   * <p>A class is named only if a command can be an instance of exactly it: an interface or an
   * abstract class is refused, sealed or not, and so is an enum whose constants have class bodies
   * (each constant is an instance of its own anonymous class). A concrete sealed class is named
   * like any other concrete class.
   */
  public static final class Builder {

    private final Map<String, Class<?>> classesByName = new LinkedHashMap<>();
    private final Map<Class<?>, String> canonicalNames = new LinkedHashMap<>();
    private final Map<String, Class<?>> aliases = new LinkedHashMap<>();
    private final Set<String> derivedNames = new HashSet<>();

    private Builder() {}

    /**
     * Registers a command class under its simple name ({@link Class#getSimpleName()}) as its
     * canonical name. Two classes with the same simple name collide here; register one of them
     * under an explicit name with {@link #registerCommand(String, Class)}.
     *
     * @param type the command class
     * @return this builder
     * @throws IllegalArgumentException if {@code type} has no simple name (an anonymous class), its
     *     simple name breaks the name rules, or no command is an instance of exactly {@code type}
     *     (an interface, an abstract class, or an enum whose constants have class bodies)
     * @throws IllegalStateException if the simple name is already registered, or {@code type}
     *     already has a canonical name
     * @throws NullPointerException if {@code type} is {@code null}
     */
    public Builder registerCommand(Class<?> type) {
      Objects.requireNonNull(type, "type is required");
      requireDispatchable(type);
      var name = type.getSimpleName();
      if (name.isEmpty()) {
        throw new IllegalArgumentException(
            ("%s has no simple name to register as its command name: register it with an explicit"
                    + " name")
                .formatted(type.getName()));
      }
      CommandNameRules.requireValid(name, type);
      requireNoCanonicalName(type, name);
      requireNameFree(name, type, CommandNameRules.registerCommandRemedy(type), false);
      putCanonical(name, type, true);
      return this;
    }

    /**
     * Registers {@code name} as the canonical name of the command class {@code type}: commands of
     * that class are stored under it, and rows stored under it are read as that class.
     *
     * @param name the canonical name
     * @param type the command class
     * @return this builder
     * @throws IllegalArgumentException if {@code name} breaks the name rules of this builder, or no
     *     command is an instance of exactly {@code type} (an interface, an abstract class, or an
     *     enum whose constants have class bodies)
     * @throws IllegalStateException if {@code name} is already registered, or {@code type} already
     *     has a canonical name
     * @throws NullPointerException if either argument is {@code null}
     */
    public Builder registerCommand(String name, Class<?> type) {
      Objects.requireNonNull(name, "name is required");
      Objects.requireNonNull(type, "type is required");
      requireDispatchable(type);
      CommandNameRules.requireValid(name, type);
      requireNoCanonicalName(type, name);
      requireNameFree(name, type, null, false);
      putCanonical(name, type, false);
      return this;
    }

    /**
     * Registers {@code formerName} as an alias of the command class {@code type}: rows stored under
     * it are read as {@code type}, and it is never written. {@code type} needs a canonical name by
     * the time {@link #build()} runs, and the alias may not equal it. An alias lets a command's
     * stored name change without rewriting the inbox rows and dead-letter entries stored under the
     * former name.
     *
     * @param formerName the former name, which is read but never written
     * @param type the command class
     * @return this builder
     * @throws IllegalArgumentException if {@code formerName} breaks the name rules of this builder,
     *     or no command is an instance of exactly {@code type}
     * @throws IllegalStateException if {@code formerName} is already registered
     * @throws NullPointerException if either argument is {@code null}
     */
    public Builder registerCommandAlias(String formerName, Class<?> type) {
      Objects.requireNonNull(formerName, "formerName is required");
      Objects.requireNonNull(type, "type is required");
      requireDispatchable(type);
      CommandNameRules.requireValid(formerName, type);
      requireNameFree(formerName, type, null, true);
      classesByName.put(formerName, type);
      aliases.put(formerName, type);
      return this;
    }

    /**
     * Registers every concrete class of the sealed hierarchy under {@code sealedRoot} under its
     * simple name ({@link Class#getSimpleName()}), as {@link #registerCommand(Class)} does for
     * each. The walk descends through every sealed level. The classes it names, the leaves, are
     * every permitted subclass that is not sealed, and every sealed class that is not abstract (it
     * can be instantiated itself), {@code sealedRoot} included; a sealed interface or abstract
     * class is not named. A permitted subclass added to the hierarchy is registered by the same
     * call.
     *
     * <p>A leaf that is an interface or an abstract class (a {@code non-sealed} one) is neither
     * named nor refused: its implementations cannot be listed, so each is registered on its own
     * with {@link #registerCommand(String, Class)}, and one that is not has no name.
     *
     * <p>Two hierarchies whose leaves share simple names (two nested {@code Cancel} records)
     * collide; give each a naming function with {@link #registerSealed(Class, Function)}. A leaf
     * registered here cannot also be registered with {@link #registerCommand(String, Class)}: to
     * give one leaf another name, the naming function returns it for that leaf.
     *
     * @param sealedRoot a sealed class or interface
     * @return this builder
     * @throws IllegalArgumentException if {@code sealedRoot} is not sealed, a leaf's simple name
     *     breaks the name rules of this builder, or the hierarchy holds an enum whose constants
     *     have class bodies
     * @throws IllegalStateException if a leaf's name is already registered, a leaf already has a
     *     canonical name, two leaves share a simple name, or a sealed type of the hierarchy reports
     *     no permitted subclasses (a GraalVM native image that did not register it for reflection)
     * @throws NullPointerException if {@code sealedRoot} is {@code null}
     */
    public Builder registerSealed(Class<?> sealedRoot) {
      return registerSealed(sealedRoot, Class::getSimpleName, true);
    }

    /**
     * Registers every leaf of the sealed hierarchy under {@code sealedRoot} under the canonical
     * name {@code naming} gives it, as {@link #registerSealed(Class)} does. Every leaf is named and
     * every name checked, against the rules, the names already registered and the other leaves,
     * before the first leaf is registered: a refused call leaves the builder as it was.
     *
     * @param sealedRoot a sealed class or interface
     * @param naming the canonical name of each leaf, for example {@code leaf -> "order." +
     *     leaf.getSimpleName()}
     * @return this builder
     * @throws IllegalArgumentException if {@code sealedRoot} is not sealed, the hierarchy holds an
     *     enum whose constants have class bodies, or {@code naming} returns for a leaf {@code null}
     *     or a name that breaks the name rules of this builder (the message names the leaf)
     * @throws IllegalStateException as {@link #registerSealed(Class)} describes, also when {@code
     *     naming} gives two leaves the same name
     * @throws NullPointerException if either argument is {@code null}
     */
    public Builder registerSealed(Class<?> sealedRoot, Function<Class<?>, String> naming) {
      return registerSealed(sealedRoot, naming, false);
    }

    private Builder registerSealed(
        Class<?> sealedRoot, Function<Class<?>, String> naming, boolean defaultNaming) {
      Objects.requireNonNull(sealedRoot, "sealedRoot is required");
      Objects.requireNonNull(naming, "naming is required");
      if (!sealedRoot.isSealed()) {
        throw new IllegalArgumentException(
            sealedRoot.getName()
                + " is not sealed: register its command classes with registerCommand, or pass the"
                + " sealed type they implement");
      }
      var leaves = new LinkedHashMap<Class<?>, String>();
      for (Class<?> leaf : CommandNameRules.nameableLeaves(sealedRoot)) {
        leaves.put(leaf, CommandNameRules.applyNaming(naming, leaf, sealedRoot));
      }
      var named = new HashMap<String, Class<?>>();
      leaves.forEach(
          (leaf, name) -> {
            var remedy = CommandNameRules.registerSealedRemedy(sealedRoot, leaf, defaultNaming);
            requireNoCanonicalName(leaf, name);
            requireNameFree(name, leaf, remedy, false);
            var other = named.putIfAbsent(name, leaf);
            if (other != null) {
              throw new IllegalStateException(
                  CommandNameRules.collisionMessage(name, other, leaf, remedy));
            }
          });
      leaves.forEach((leaf, name) -> putCanonical(name, leaf, true));
      return this;
    }

    /**
     * Builds an immutable {@link SimpleCommandTypeRegistry}.
     *
     * @return the immutable registry
     * @throws IllegalStateException if an alias points at a class that has no canonical name
     */
    public SimpleCommandTypeRegistry build() {
      aliases.forEach(
          (alias, type) -> {
            if (!canonicalNames.containsKey(type)) {
              throw new IllegalStateException(
                  ("Command alias '%s' points at %s, which has no canonical name: register the"
                          + " class with registerCommand as well")
                      .formatted(alias, type.getName()));
            }
          });
      return new SimpleCommandTypeRegistry(this);
    }

    private void putCanonical(String name, Class<?> type, boolean derived) {
      classesByName.put(name, type);
      canonicalNames.put(type, name);
      if (derived) {
        derivedNames.add(name);
      }
    }

    /**
     * Refuses a name already registered. {@code derivedRemedy} is the explicit-registry fix for a
     * derived name, quoted when it collides with another derived name; {@code null} for an explicit
     * name.
     */
    private void requireNameFree(String name, Class<?> type, String derivedRemedy, boolean alias) {
      var registered = classesByName.get(name);
      if (registered == null) {
        return;
      }
      if (registered == type && alias != aliases.containsKey(name)) {
        throw new IllegalStateException(CommandNameRules.aliasEqualsCanonicalMessage(name, type));
      }
      if (derivedRemedy != null && derivedNames.contains(name)) {
        throw new IllegalStateException(
            CommandNameRules.collisionMessage(name, registered, type, derivedRemedy));
      }
      throw new IllegalStateException(CommandNameRules.duplicateMessage(name, registered, type));
    }

    private void requireNoCanonicalName(Class<?> type, String name) {
      var canonical = canonicalNames.get(type);
      if (canonical != null) {
        throw new IllegalStateException(
            CommandNameRules.secondCanonicalMessage(type, canonical, name, "registerCommandAlias"));
      }
    }

    private static void requireDispatchable(Class<?> type) {
      CommandNameRules.requireDispatchable(
          type, "Register its concrete classes with registerSealed, or each with registerCommand");
    }
  }
}
