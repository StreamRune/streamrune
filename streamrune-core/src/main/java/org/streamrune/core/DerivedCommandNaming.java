package org.streamrune.core;

import java.lang.reflect.Modifier;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * The command names a command bus derives from the command roots its deciders are registered for,
 * with the overrides of the application's {@link CommandNames}, and the coverage check of an
 * explicit {@link CommandTypeRegistry} against the same roots.
 *
 * <p><b>The derivation.</b> A sealed root names every leaf of its hierarchy, through every sealed
 * level; a concrete root names itself; an interface or abstract root, and an interface or abstract
 * leaf of a sealed hierarchy, names nothing, since its implementations cannot be listed. A class's
 * name is its {@code CommandNames.name} entry; failing that, the name the {@code naming} function
 * of a sealed root between the registered root and the class gives it; failing that, its simple
 * name (the default rule). Aliases are added last. A class reached through two registrations (a
 * sealed root and one of its subtypes) is named once.
 *
 * <p><b>What is refused</b>, each with an {@link IllegalStateException} that names what to change:
 *
 * <ul>
 *   <li>a class two registrations name differently (the {@code naming} function of one root and the
 *       default rule of the other); the message names both roots;
 *   <li>a {@code name}, an {@code alias} or a {@code naming} root that no registered root covers (a
 *       stale override): no registered root is it or a supertype of it;
 *   <li>one name derived for two classes (by the default rule or a naming function): the message
 *       says which class takes an explicit name;
 *   <li>a name given to two classes otherwise, and every refusal of {@link
 *       SimpleCommandTypeRegistry.Builder} (an alias of a class without a name, an alias equal to a
 *       canonical name).
 * </ul>
 *
 * <p>An instance of a class the derivation does not name and the bus would route (an implementation
 * of an interface or abstract root or leaf, a subclass of a non-final class) is refused when it is
 * dispatched; {@link Derived#unenumerable()} lists the types whose such classes are refused.
 *
 * @hidden
 */
@Internal
public final class DerivedCommandNaming {

  private DerivedCommandNaming() {}

  /** Where a derived name came from. */
  public enum Source {
    /** The default rule: the class's simple name. */
    DEFAULT_RULE,
    /** A {@code CommandNames.name} entry. */
    NAME,
    /** The {@code naming} function of a sealed root. */
    NAMING
  }

  /**
   * Where the name of one class came from.
   *
   * @param source the rule that gave the name
   * @param namingRoot the sealed root whose naming function gave it, for {@link Source#NAMING};
   *     otherwise {@code null}
   */
  public record Origin(Source source, Class<?> namingRoot) {
    /** Checks that a naming root is given exactly for the NAMING source. */
    public Origin {
      Objects.requireNonNull(source, "source is required");
      if ((source == Source.NAMING) != (namingRoot != null)) {
        throw new IllegalArgumentException("a naming root goes with the NAMING source only");
      }
    }

    /**
     * How the bus's start-up line marks the name: {@code default rule}, {@code CommandNames.name}
     * or {@code naming(<root>)}.
     *
     * @return the marker text of this origin
     */
    public String describe() {
      return switch (source) {
        case DEFAULT_RULE -> "default rule";
        case NAME -> "CommandNames.name";
        case NAMING -> "naming(" + namingRoot.getName() + ")";
      };
    }

    /** Whether the name was derived rather than given explicitly. */
    boolean derived() {
      return source != Source.NAME;
    }
  }

  /**
   * The result of a derivation.
   *
   * @param registry the registry: every derived and every {@code name}d class, and the aliases
   * @param originByClass where each canonical name came from, in derivation order
   * @param unenumerable the registered roots and the leaves of sealed roots whose implementations
   *     or subclasses the derivation cannot list: an instance of one of those that no {@code
   *     CommandNames.name} entry names is refused at dispatch
   */
  public record Derived(
      SimpleCommandTypeRegistry registry,
      Map<Class<?>, Origin> originByClass,
      List<Class<?>> unenumerable) {
    /** Checks the registry and copies the map and the list. */
    public Derived {
      Objects.requireNonNull(registry, "registry is required");
      originByClass = Collections.unmodifiableMap(new LinkedHashMap<>(originByClass));
      unenumerable = List.copyOf(unenumerable);
    }
  }

  /**
   * Derives the command names of {@code commandRoots}, with the overrides of {@code names}.
   *
   * @param commandRoots the command roots the deciders are registered for, in registration order
   * @param names the application's overrides; {@code CommandNames.builder().build()} for none
   * @return the registry, the origin of each name and the types whose subtypes are not listed
   * @throws IllegalStateException for a refusal the class description lists, or a sealed type of a
   *     hierarchy that reports no permitted subclasses (a GraalVM native image that did not
   *     register it for reflection)
   * @throws IllegalArgumentException for a name that breaks the name rules
   * @throws NullPointerException if an argument is {@code null}
   */
  public static Derived derive(List<Class<?>> commandRoots, CommandNames names) {
    Objects.requireNonNull(commandRoots, "commandRoots is required");
    Objects.requireNonNull(names, "names is required");
    requireCovered(commandRoots, names);
    var leavesByNamingRoot = new LinkedHashMap<Class<?>, Set<Class<?>>>();
    for (Class<?> namingRoot : names.namingRoots()) {
      leavesByNamingRoot.put(namingRoot, CommandNameRules.nameableLeaves(namingRoot));
    }
    var named = new LinkedHashMap<Class<?>, Candidate>();
    var unenumerable = new LinkedHashSet<Class<?>>();
    for (Class<?> root : commandRoots) {
      var walk = new Walk();
      walk.visitRoot(root);
      unenumerable.addAll(walk.unenumerable);
      for (Class<?> type : walk.nameable) {
        Candidate candidate = candidateOf(type, root, names, leavesByNamingRoot);
        Candidate earlier = named.putIfAbsent(type, candidate);
        if (earlier != null && !earlier.name.equals(candidate.name)) {
          throw new IllegalStateException(
              ("%s is named '%s' through the registration of %s (%s) and '%s' through the"
                      + " registration of %s (%s): a class has one canonical name. Give it one"
                      + " with CommandNames.name, or the same naming function to both roots")
                  .formatted(
                      type.getName(),
                      CommandNameRules.render(earlier.name),
                      earlier.root.getName(),
                      earlier.origin.describe(),
                      CommandNameRules.render(candidate.name),
                      root.getName(),
                      candidate.origin.describe()));
        }
      }
    }
    // A name entry for a class no walk reaches: an implementation of an interface or abstract root
    // or leaf, or a subclass of a non-final class. Its coverage was checked above.
    names
        .names()
        .forEach(
            (type, name) ->
                named.putIfAbsent(type, new Candidate(name, new Origin(Source.NAME, null), null)));
    requireOneClassPerName(named);
    names
        .aliases()
        .forEach(
            (alias, type) -> {
              if (!named.containsKey(type)) {
                throw new IllegalStateException(
                    ("CommandNames.alias(\"%s\", %s) gives a former name to %s, which has no"
                            + " command name: no registration names it. Give it one with"
                            + " CommandNames.name(\"%s\", %s)")
                        .formatted(
                            CommandNameRules.render(alias),
                            CommandNameRules.classLiteral(type),
                            type.getName(),
                            CommandNameRules.simpleNameOrPlaceholder(type),
                            CommandNameRules.classLiteral(type)));
              }
            });
    var builder = SimpleCommandTypeRegistry.builder();
    named.forEach((type, candidate) -> builder.registerCommand(candidate.name, type));
    names.aliases().forEach(builder::registerCommandAlias);
    var origins = new LinkedHashMap<Class<?>, Origin>();
    named.forEach((type, candidate) -> origins.put(type, candidate.origin));
    return new Derived(builder.build(), origins, new ArrayList<>(unenumerable));
  }

  /**
   * The classes the bus routes by {@code commandRoots} that {@code registry} gives no name: of each
   * sealed root every leaf that can be listed, and each concrete root. Interface and abstract roots
   * and leaves are skipped, since their implementations cannot be listed.
   *
   * @param registry the explicit registry the bus is built with
   * @param commandRoots the command roots the deciders are registered for
   * @return the unnamed classes, in walk order; empty when the registry names every one
   * @throws IllegalStateException if a sealed type of a hierarchy reports no permitted subclasses
   */
  public static List<Class<?>> unnamedBy(
      CommandTypeRegistry registry, Collection<Class<?>> commandRoots) {
    Objects.requireNonNull(registry, "registry is required");
    Objects.requireNonNull(commandRoots, "commandRoots is required");
    var routed = new LinkedHashSet<Class<?>>();
    for (Class<?> root : commandRoots) {
      var walk = new Walk();
      walk.visitRoot(root);
      routed.addAll(walk.nameable);
    }
    var unnamed = new ArrayList<Class<?>>();
    for (Class<?> type : routed) {
      try {
        registry.commandTypeOf(type);
      } catch (UnregisteredCommandClassException | UnsupportedOperationException _) {
        unnamed.add(type);
      }
    }
    return unnamed;
  }

  /**
   * The refusal of an explicit registry that names none of {@code unnamed}, as {@link #unnamedBy}
   * lists them. The command bus refuses its build with it; it is the one wording for every place
   * that checks the coverage of an explicit registry.
   *
   * @param registry the explicit registry
   * @param unnamed the classes it does not name, at least one
   * @return the message
   * @throws IllegalArgumentException if {@code unnamed} is {@code null} or empty
   */
  public static String coverageMessage(CommandTypeRegistry registry, List<Class<?>> unnamed) {
    Objects.requireNonNull(registry, "registry is required");
    if (unnamed == null || unnamed.isEmpty()) {
      throw new IllegalArgumentException("unnamed must name at least one class");
    }
    return ("The command type registry %s names no command for %s, which the command bus routes to"
            + " a decider: every command a decider is registered for is named by the registry the"
            + " bus is built with. Register each with registerCommand(\"<name>\", <class>), or its"
            + " sealed root with registerSealed, or build the bus without commandTypeRegistry(...)"
            + " so that it derives the names from its decider registrations")
        .formatted(
            registry.getClass().getName(),
            unnamed.stream().map(Class::getName).collect(Collectors.joining(", ")));
  }

  /**
   * Checks a name a registry gave {@code type} against the command name rules of {@link
   * SimpleCommandTypeRegistry.Builder}: present, non-blank, at most {@value
   * CommandInbox#MAX_COMMAND_TYPE_LENGTH} code points, the characters a command name may hold, not
   * the reserved {@code GDPR_} prefix.
   *
   * @param registry the registry that gave the name, named in the refusal
   * @param type the class it named
   * @param name the name it gave; may be {@code null}
   * @return {@code name}
   * @throws IllegalArgumentException naming the registry, the class and the rule
   */
  public static String requireValidName(CommandTypeRegistry registry, Class<?> type, String name) {
    Objects.requireNonNull(registry, "registry is required");
    Objects.requireNonNull(type, "type is required");
    if (name == null) {
      throw new IllegalArgumentException(
          "The command type registry %s answered no name for %s: commandTypeOf returns a name or throws UnregisteredCommandClassException"
              .formatted(registry.getClass().getName(), type.getName()));
    }
    try {
      return CommandNameRules.requireValid(name, type);
    } catch (IllegalArgumentException refused) {
      throw new IllegalArgumentException(
          "The command type registry %s gave a name the command name rules refuse: %s"
              .formatted(registry.getClass().getName(), refused.getMessage()),
          refused);
    }
  }

  /**
   * Checks every name an explicit registry gives the classes the bus routes by {@code commandRoots}
   * and the classes it registers, with {@link #requireValidName}.
   *
   * @param registry the explicit registry the bus is built with
   * @param commandRoots the command roots the deciders are registered for
   * @throws IllegalStateException for the first name the rules refuse
   */
  public static void requireValidNames(
      CommandTypeRegistry registry, Collection<Class<?>> commandRoots) {
    var named = new LinkedHashSet<Class<?>>(registry.registeredTypes());
    for (Class<?> root : commandRoots) {
      var walk = new Walk();
      walk.visitRoot(root);
      named.addAll(walk.nameable);
    }
    for (Class<?> type : named) {
      String name;
      try {
        name = registry.commandTypeOf(type);
      } catch (UnregisteredCommandClassException | UnsupportedOperationException _) {
        continue;
      }
      try {
        requireValidName(registry, type, name);
      } catch (IllegalArgumentException refused) {
        throw new IllegalStateException(refused.getMessage(), refused);
      }
    }
  }

  /**
   * The types among the registered {@code commandRoots} and the leaves of sealed ones whose
   * implementations or subclasses cannot be listed, as {@link Derived#unenumerable()} lists them.
   *
   * @param commandRoots the command roots the deciders are registered for
   * @return the types, in walk order
   */
  public static List<Class<?>> unenumerable(Collection<Class<?>> commandRoots) {
    var unenumerable = new LinkedHashSet<Class<?>>();
    for (Class<?> root : commandRoots) {
      var walk = new Walk();
      walk.visitRoot(root);
      unenumerable.addAll(walk.unenumerable);
    }
    return List.copyOf(unenumerable);
  }

  private record Candidate(String name, Origin origin, Class<?> root) {}

  private static Candidate candidateOf(
      Class<?> type,
      Class<?> root,
      CommandNames names,
      Map<Class<?>, Set<Class<?>>> leavesByNamingRoot) {
    String pinned = names.names().get(type);
    if (pinned != null) {
      return new Candidate(pinned, new Origin(Source.NAME, null), root);
    }
    for (var naming : leavesByNamingRoot.entrySet()) {
      Class<?> namingRoot = naming.getKey();
      if (root.isAssignableFrom(namingRoot) && naming.getValue().contains(type)) {
        // Every naming function that names the class gives it the same name (CommandNames.build
        // refuses two that disagree), so the resolved name is this root's.
        String name = names.nameOf(type).orElseThrow();
        return new Candidate(name, new Origin(Source.NAMING, namingRoot), root);
      }
    }
    String simpleName = type.getSimpleName();
    try {
      CommandNameRules.requireValid(simpleName, type);
    } catch (IllegalArgumentException refused) {
      throw new IllegalArgumentException(
          ("%s has no default command name the rules accept (the default is its simple name): %s."
                  + " Give it a name with CommandNames.name(\"%s\", %s)")
              .formatted(
                  type.getName(),
                  refused.getMessage(),
                  CommandNameRules.suggestedName(type),
                  CommandNameRules.classLiteral(type)),
          refused);
    }
    return new Candidate(simpleName, new Origin(Source.DEFAULT_RULE, null), root);
  }

  private static void requireOneClassPerName(Map<Class<?>, Candidate> named) {
    var byName = new HashMap<String, Class<?>>();
    named.forEach(
        (type, candidate) -> {
          Class<?> first = byName.putIfAbsent(candidate.name, type);
          if (first == null) {
            return;
          }
          Origin firstOrigin = named.get(first).origin;
          if (firstOrigin.derived() && candidate.origin.derived()) {
            throw new IllegalStateException(
                CommandNameRules.collisionMessage(candidate.name, first, type, ""));
          }
          // A name entry meets the default name of another class (two name entries, and a name
          // entry and a naming function, are refused by CommandNames itself).
          Class<?> pinned = firstOrigin.derived() ? type : first;
          Class<?> defaulted = firstOrigin.derived() ? first : type;
          throw new IllegalStateException(
              ("Command name '%s' is given to %s by CommandNames.name and is the default name (the"
                      + " simple name) of %s. Give %s a name of its own as well, e.g."
                      + " CommandNames.name(\"%s\", %s), or give %s another name")
                  .formatted(
                      CommandNameRules.render(candidate.name),
                      pinned.getName(),
                      defaulted.getName(),
                      defaulted.getName(),
                      CommandNameRules.suggestedName(defaulted),
                      CommandNameRules.classLiteral(defaulted),
                      pinned.getName()));
        });
  }

  private static void requireCovered(List<Class<?>> roots, CommandNames names) {
    names
        .names()
        .forEach(
            (type, name) ->
                requireCovered(
                    roots,
                    type,
                    "CommandNames.name(\"%s\", %s)"
                        .formatted(
                            CommandNameRules.render(name), CommandNameRules.classLiteral(type))));
    names
        .aliases()
        .forEach(
            (alias, type) ->
                requireCovered(
                    roots,
                    type,
                    "CommandNames.alias(\"%s\", %s)"
                        .formatted(
                            CommandNameRules.render(alias), CommandNameRules.classLiteral(type))));
    for (Class<?> namingRoot : names.namingRoots()) {
      requireCovered(
          roots,
          namingRoot,
          "CommandNames.naming(%s, ...)".formatted(CommandNameRules.classLiteral(namingRoot)));
    }
  }

  private static void requireCovered(List<Class<?>> roots, Class<?> type, String override) {
    for (Class<?> root : roots) {
      if (root.isAssignableFrom(type)) {
        return;
      }
    }
    throw new IllegalStateException(
        ("%s covers %s, which no decider registration of this command bus routes: no registered"
                + " command root is that class or a supertype of it. An override that covers"
                + " nothing is refused, so that a stored name the application pinned is never"
                + " silently out of force: remove the override, or build the CommandNames of this"
                + " deployable without it. Registered command roots: %s")
            .formatted(
                override,
                type.getName(),
                roots.stream().map(Class::getName).collect(Collectors.joining(", ", "[", "]"))));
  }

  /**
   * The walk of one registered root: the classes it names, and the types whose implementations or
   * subclasses it cannot list.
   */
  private static final class Walk {
    private final Set<Class<?>> nameable = new LinkedHashSet<>();
    private final Set<Class<?>> unenumerable = new LinkedHashSet<>();

    void visitRoot(Class<?> root) {
      if (root.isSealed()) {
        // Every concrete class of the hierarchy, a concrete sealed class included; refuses an enum
        // whose constants have class bodies.
        nameable.addAll(CommandNameRules.nameableLeaves(root));
        collectUnenumerable(root);
      } else if (isInterfaceOrAbstract(root)) {
        unenumerable.add(root);
      } else {
        nameable.add(root);
        if (!Modifier.isFinal(root.getModifiers())) {
          unenumerable.add(root);
        }
      }
    }

    private void collectUnenumerable(Class<?> sealed) {
      for (Class<?> permitted :
          SealedHierarchy.permittedSubclasses(sealed, "command type derivation")) {
        if (permitted.isSealed()) {
          collectUnenumerable(permitted);
        } else if (isInterfaceOrAbstract(permitted)
            || !Modifier.isFinal(permitted.getModifiers())) {
          unenumerable.add(permitted);
        }
      }
    }

    private static boolean isInterfaceOrAbstract(Class<?> type) {
      return type.isInterface() || Modifier.isAbstract(type.getModifiers());
    }
  }
}
