package org.streamrune.core;

import java.lang.reflect.Modifier;
import java.util.LinkedHashSet;
import java.util.Locale;
import java.util.Objects;
import java.util.Set;
import java.util.function.Function;
import org.streamrune.core.types.LogSanitizer;

/**
 * The rules every command name follows, canonical or alias, and the messages the command name
 * builders share: {@link SimpleCommandTypeRegistry.Builder} and {@link CommandNames.Builder}.
 *
 * <p>A command name is non-blank and at most {@value CommandInbox#MAX_COMMAND_TYPE_LENGTH} code
 * points long. Its first character can start a Java identifier ({@link
 * Character#isJavaIdentifierStart(int)}); every other character is either part of a Java identifier
 * and not ignorable in one ({@link Character#isJavaIdentifierPart(int)} and not {@link
 * Character#isIdentifierIgnorable(int)}: no control or format character), or one of {@code .},
 * {@code -} and {@code :}. A name may not start with {@value #RESERVED_PREFIX} in any letter case:
 * the framework's GDPR audit rows use that prefix in the same column.
 */
final class CommandNameRules {

  /** The prefix of the framework's GDPR audit rows in {@code audit_log.command_type}. */
  static final String RESERVED_PREFIX = "GDPR_";

  private CommandNameRules() {}

  /**
   * Checks {@code name} against the rules.
   *
   * @param name the name; not {@code null}
   * @param type the class the name is given to, named in the refusal
   * @return {@code name}
   * @throws IllegalArgumentException if the name breaks a rule
   */
  static String requireValid(String name, Class<?> type) {
    if (name.isBlank()) {
      throw new IllegalArgumentException(
          "The command name of " + type.getName() + " is blank: a command name has a character");
    }
    int length = name.codePointCount(0, name.length());
    if (length > CommandInbox.MAX_COMMAND_TYPE_LENGTH) {
      throw new IllegalArgumentException(
          ("The command name of %s is %d characters long, more than the %d a command_type column"
                  + " holds")
              .formatted(type.getName(), length, CommandInbox.MAX_COMMAND_TYPE_LENGTH));
    }
    int first = name.codePointAt(0);
    if (!Character.isJavaIdentifierStart(first)) {
      throw new IllegalArgumentException(
          ("Command name '%s' of %s starts with %s: a command name starts with a character a Java"
                  + " identifier can start with")
              .formatted(render(name), type.getName(), describe(first)));
    }
    int index = 1;
    for (int i = Character.charCount(first); i < name.length(); index++) {
      int codePoint = name.codePointAt(i);
      if (!allowedAfterFirst(codePoint)) {
        throw new IllegalArgumentException(
            ("Command name '%s' of %s contains %s at position %d: after its first character a"
                    + " command name holds only characters of a Java identifier, without control"
                    + " or format characters, and '.', '-' or ':'")
                .formatted(render(name), type.getName(), describe(codePoint), index));
      }
      i += Character.charCount(codePoint);
    }
    if (name.regionMatches(true, 0, RESERVED_PREFIX, 0, RESERVED_PREFIX.length())) {
      throw new IllegalArgumentException(
          ("Command name '%s' of %s starts with %s, which is reserved for the framework's GDPR"
                  + " audit rows in the same column")
              .formatted(render(name), type.getName(), RESERVED_PREFIX));
    }
    return name;
  }

  private static boolean allowedAfterFirst(int codePoint) {
    return (Character.isJavaIdentifierPart(codePoint)
            && !Character.isIdentifierIgnorable(codePoint))
        || codePoint == '.'
        || codePoint == '-'
        || codePoint == ':';
  }

  private static String describe(int codePoint) {
    return "U+%04X".formatted(codePoint);
  }

  private static String render(String name) {
    return LogSanitizer.sanitizeForLog(name);
  }

  /**
   * Applies a naming function to one leaf of a sealed root and checks the result.
   *
   * @throws IllegalArgumentException naming the leaf and the root, if the function returns {@code
   *     null} or a name that breaks a rule
   */
  static String applyNaming(Function<Class<?>, String> naming, Class<?> leaf, Class<?> root) {
    String name = naming.apply(leaf);
    if (name == null) {
      throw new IllegalArgumentException(
          ("The naming function of %s returned no name for %s: it must return a command name for"
                  + " every leaf of the hierarchy")
              .formatted(root.getName(), leaf.getName()));
    }
    try {
      return requireValid(name, leaf);
    } catch (IllegalArgumentException e) {
      throw new IllegalArgumentException(
          "The naming function of " + root.getName() + " gave no usable name: " + e.getMessage(),
          e);
    }
  }

  /**
   * Refuses a class that no dispatched command is an instance of exactly: an interface, an abstract
   * class, or a sealed type (its leaves are dispatched, never the type itself).
   *
   * @throws IllegalArgumentException if {@code type} is such a class
   */
  static void requireDispatchable(Class<?> type, String sealedRemedy) {
    if (type.isSealed()) {
      throw new IllegalArgumentException(
          ("%s is sealed and is never dispatched itself: only its leaves are, so it cannot have a"
                  + " command name. %s")
              .formatted(type.getName(), sealedRemedy));
    }
    if (type.isInterface() || Modifier.isAbstract(type.getModifiers())) {
      throw new IllegalArgumentException(
          ("%s is an interface or an abstract class: no command is an instance of exactly it, so it"
                  + " cannot have a command name. Name each of its implementations")
              .formatted(type.getName()));
    }
  }

  /**
   * The leaves of the sealed hierarchy under {@code root} that can be named, each once, in walk
   * order. The walk descends through every sealed level; a leaf that is an interface or an abstract
   * class is skipped, since its implementations cannot be listed.
   *
   * @throws IllegalStateException if a sealed type of the hierarchy reports no permitted subclasses
   */
  static Set<Class<?>> nameableLeaves(Class<?> root) {
    var leaves = new LinkedHashSet<Class<?>>();
    collectLeaves(root, leaves);
    return leaves;
  }

  private static void collectLeaves(Class<?> type, Set<Class<?>> leaves) {
    for (Class<?> permitted :
        SealedHierarchy.permittedSubclasses(type, "command type registration")) {
      if (permitted.isSealed()) {
        collectLeaves(permitted, leaves);
      } else if (!permitted.isInterface() && !Modifier.isAbstract(permitted.getModifiers())) {
        leaves.add(permitted);
      }
    }
  }

  /**
   * The message for one derived name given to two classes.
   *
   * @param name the derived name
   * @param first the class that received the name first
   * @param newcomer the class that received it second, used in the example fix
   * @param explicitRegistry whether the collision met an explicit registry, whose own registration
   *     method the message names beside {@code CommandNames.name}
   */
  static String collisionMessage(
      String name, Class<?> first, Class<?> newcomer, boolean explicitRegistry) {
    String suggested = suggestedName(newcomer);
    String literal = classLiteral(newcomer);
    String rendered = render(name);
    return ("Command name '%s' is derived for both %s and %s. Give the explicit name to the class"
            + " that has never been stored under '%s' (normally the one you are adding), e.g."
            + " CommandNames.name(\"%s\", %s)%s. Giving it to the other hands the stored inbox rows"
            + " and dead-letter entries named '%s' to the newcomer, and no alias can take them"
            + " back.")
        .formatted(
            rendered,
            first.getName(),
            newcomer.getName(),
            rendered,
            suggested,
            literal,
            explicitRegistry
                ? ", or registerCommand(\"%s\", %s) on an explicit registry"
                    .formatted(suggested, literal)
                : "",
            rendered);
  }

  /** The message for a name already registered for another class. */
  static String duplicateMessage(String name, Class<?> registered, Class<?> type) {
    return "Duplicate command name: '%s' is already registered for %s and cannot be registered for %s"
        .formatted(render(name), registered.getName(), type.getName());
  }

  /** The message for an alias equal to the canonical name of its own class, in either order. */
  static String aliasEqualsCanonicalMessage(String name, Class<?> type) {
    return ("'%s' cannot be both the canonical name of %s and an alias of it: an alias is a former"
            + " name, different from the canonical name")
        .formatted(render(name), type.getName());
  }

  /** The message for a second canonical name given to one class. */
  static String secondCanonicalMessage(Class<?> type, String canonical, String name, String alias) {
    return ("Command class %s already has the canonical name '%s' and cannot also be given '%s': a"
            + " class has one canonical name; give a former name with %s")
        .formatted(type.getName(), render(canonical), render(name), alias);
  }

  /** An example name for the newcomer of a collision: its enclosing class or package, then it. */
  private static String suggestedName(Class<?> type) {
    var enclosing = type.getEnclosingClass();
    String qualifier =
        enclosing != null ? enclosing.getSimpleName() : lastSegment(type.getPackageName());
    String candidate = capitalize(qualifier) + type.getSimpleName();
    return isValid(candidate) ? candidate : "<name>";
  }

  /** The simple name of {@code type} when it is a valid command name, else a placeholder. */
  static String simpleNameOrPlaceholder(Class<?> type) {
    String simple = type.getSimpleName();
    return isValid(simple) ? simple : "<name>";
  }

  private static boolean isValid(String candidate) {
    try {
      requireValid(candidate, Object.class);
      return true;
    } catch (IllegalArgumentException e) {
      return false;
    }
  }

  private static String lastSegment(String packageName) {
    return packageName.substring(packageName.lastIndexOf('.') + 1);
  }

  private static String capitalize(String value) {
    return value.isEmpty()
        ? value
        : value.substring(0, 1).toUpperCase(Locale.ROOT) + value.substring(1);
  }

  /** {@code type} as a class literal in source: its canonical name when it has one. */
  static String classLiteral(Class<?> type) {
    Objects.requireNonNull(type, "type is required");
    String canonical = type.getCanonicalName();
    return (canonical != null ? canonical : type.getName()) + ".class";
  }
}
