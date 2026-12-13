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
 * {@code -} and {@code :}. No character of it, the first included, is a Unicode {@code
 * Default_Ignorable_Code_Point}: a character that renders as nothing, such as a filler letter
 * (U+3164), a variation selector (U+FE0F) or a combining grapheme joiner (U+034F), would make two
 * names that look alike and differ. A name may not start with {@value #RESERVED_PREFIX} in any
 * letter case: the framework's GDPR audit rows use that prefix in the same column.
 */
final class CommandNameRules {

  /** The prefix of the framework's GDPR audit rows in {@code audit_log.command_type}. */
  static final String RESERVED_PREFIX = "GDPR_";

  /**
   * The Unicode {@code Default_Ignorable_Code_Point} property as ranges of code points, from {@code
   * DerivedCoreProperties.txt} of Unicode 16.0. Many of them are control or format characters that
   * the identifier rules already refuse; the rest are letters and marks that render as nothing.
   */
  private static final int[][] DEFAULT_IGNORABLE = {
    {0x00AD, 0x00AD},
    {0x034F, 0x034F},
    {0x061C, 0x061C},
    {0x115F, 0x1160},
    {0x17B4, 0x17B5},
    {0x180B, 0x180F},
    {0x200B, 0x200F},
    {0x202A, 0x202E},
    {0x2060, 0x206F},
    {0x3164, 0x3164},
    {0xFE00, 0xFE0F},
    {0xFEFF, 0xFEFF},
    {0xFFA0, 0xFFA0},
    {0xFFF0, 0xFFF8},
    {0x1BCA0, 0x1BCA3},
    {0x1D173, 0x1D17A},
    {0xE0000, 0xE0FFF},
  };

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
    if (!Character.isJavaIdentifierStart(first) || isDefaultIgnorable(first)) {
      throw new IllegalArgumentException(
          ("Command name '%s' of %s starts with %s: a command name starts with a visible character"
                  + " a Java identifier can start with")
              .formatted(render(name), type.getName(), describe(first)));
    }
    int index = 1;
    for (int i = Character.charCount(first); i < name.length(); index++) {
      int codePoint = name.codePointAt(i);
      if (!allowedAfterFirst(codePoint)) {
        throw new IllegalArgumentException(
            ("Command name '%s' of %s contains %s at position %d: after its first character a"
                    + " command name holds only visible characters of a Java identifier, without"
                    + " control, format or other default-ignorable characters, and '.', '-' or"
                    + " ':'")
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
            && !Character.isIdentifierIgnorable(codePoint)
            && !isDefaultIgnorable(codePoint))
        || codePoint == '.'
        || codePoint == '-'
        || codePoint == ':';
  }

  /** True when {@code codePoint} has the Unicode {@code Default_Ignorable_Code_Point} property. */
  static boolean isDefaultIgnorable(int codePoint) {
    for (int[] range : DEFAULT_IGNORABLE) {
      if (codePoint >= range[0] && codePoint <= range[1]) {
        return true;
      }
    }
    return false;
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
   * Refuses a class that no dispatched command is an instance of exactly: an interface or an
   * abstract class, sealed or not, and an enum whose constants have class bodies (and the anonymous
   * class of such a constant). A concrete class passes, sealed or not: a sealed class that is not
   * abstract can be instantiated itself.
   *
   * @param sealedRemedy the registration that names the classes of a sealed interface or abstract
   *     class, quoted in its refusal
   * @throws IllegalArgumentException if {@code type} is such a class
   */
  static void requireDispatchable(Class<?> type, String sealedRemedy) {
    requireNoConstantBodyEnum(type);
    if (type.isInterface() || Modifier.isAbstract(type.getModifiers())) {
      if (type.isSealed()) {
        throw new IllegalArgumentException(
            ("%s is a sealed interface or abstract class and is never dispatched itself: only its"
                    + " concrete classes are, so it cannot have a command name. %s")
                .formatted(type.getName(), sealedRemedy));
      }
      throw new IllegalArgumentException(
          ("%s is an interface or an abstract class: no command is an instance of exactly it, so it"
                  + " cannot have a command name. Name each of its implementations")
              .formatted(type.getName()));
    }
  }

  /**
   * Refuses an enum whose constants have class bodies, and the anonymous class of such a constant:
   * each constant is an instance of its own anonymous class, which no source can name.
   */
  private static void requireNoConstantBodyEnum(Class<?> type) {
    Class<?> enumType = constantBodyEnumOf(type);
    if (enumType != null) {
      throw new IllegalArgumentException(constantBodyEnumMessage(enumType));
    }
  }

  /**
   * The enum whose constants have class bodies that {@code type} is, or is the anonymous class of a
   * constant of; {@code null} for any other class.
   */
  static Class<?> constantBodyEnumOf(Class<?> type) {
    Class<?> enumType =
        type.isEnum()
            ? type
            : type.getSuperclass() != null && type.getSuperclass().isEnum()
                ? type.getSuperclass()
                : null;
    return enumType != null && enumType.isSealed() ? enumType : null;
  }

  /** Why an enum whose constants have class bodies cannot be named, and the fix. */
  static String constantBodyEnumMessage(Class<?> enumType) {
    return ("%s is an enum whose constants have class bodies: each constant is an instance of its"
            + " own anonymous class, which cannot be named in source. Remove the constant bodies"
            + " (move their behaviour into a method of the enum), then name the enum itself")
        .formatted(enumType.getName());
  }

  /**
   * The classes of the sealed hierarchy under {@code root} that can be named, each once, in walk
   * order: every concrete class of it, {@code root} included. That is every leaf that is not an
   * interface or an abstract class, and every sealed class that is not abstract (it can be
   * instantiated itself); the walk descends through every sealed level. A non-sealed interface or
   * abstract class is skipped, since its implementations cannot be listed.
   *
   * @throws IllegalArgumentException if the hierarchy holds an enum whose constants have class
   *     bodies
   * @throws IllegalStateException if a sealed type of the hierarchy reports no permitted subclasses
   */
  static Set<Class<?>> nameableLeaves(Class<?> root) {
    var leaves = new LinkedHashSet<Class<?>>();
    collectLeaves(root, leaves);
    return leaves;
  }

  private static void collectLeaves(Class<?> type, Set<Class<?>> leaves) {
    requireNoConstantBodyEnum(type);
    if (!type.isInterface() && !Modifier.isAbstract(type.getModifiers())) {
      leaves.add(type);
    }
    for (Class<?> permitted :
        SealedHierarchy.permittedSubclasses(type, "command type registration")) {
      collectLeaves(permitted, leaves);
    }
  }

  /**
   * The message for one derived name given to two classes.
   *
   * @param name the derived name
   * @param first the class that received the name first
   * @param newcomer the class that received it second, used in the example fix
   * @param explicitRegistryRemedy the fix on an explicit registry, appended to the {@code
   *     CommandNames.name} example, or the empty string where a {@code CommandNames} applies
   */
  static String collisionMessage(
      String name, Class<?> first, Class<?> newcomer, String explicitRegistryRemedy) {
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
            suggestedName(newcomer),
            classLiteral(newcomer),
            explicitRegistryRemedy,
            rendered);
  }

  /** The explicit-registry fix for a newcomer registered with {@code registerCommand(Class)}. */
  static String registerCommandRemedy(Class<?> newcomer) {
    return ", or registerCommand(\"%s\", %s) on an explicit registry"
        .formatted(suggestedName(newcomer), classLiteral(newcomer));
  }

  /**
   * The explicit-registry fix for a newcomer named by {@code registerSealed}: a class of a
   * registered hierarchy cannot also be registered on its own, so its hierarchy's naming function
   * gives it the name.
   *
   * @param root the root of the {@code registerSealed} call
   * @param newcomer the class of that hierarchy that collided
   * @param defaultNaming whether the call used the simple-name default rather than a function
   */
  static String registerSealedRemedy(Class<?> root, Class<?> newcomer, boolean defaultNaming) {
    String suggested = suggestedName(newcomer);
    return defaultNaming
        ? ", or registerSealed(%s, leaf -> leaf == %s ? \"%s\" : leaf.getSimpleName()) on an explicit registry"
            .formatted(classLiteral(root), classLiteral(newcomer), suggested)
        : (", or on an explicit registry a naming function for registerSealed(%s, naming) that"
                + " returns \"%s\" for %s")
            .formatted(classLiteral(root), suggested, classLiteral(newcomer));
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
