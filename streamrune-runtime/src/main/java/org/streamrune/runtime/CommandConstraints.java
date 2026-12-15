package org.streamrune.runtime;

import jakarta.validation.Constraint;
import jakarta.validation.Valid;
import java.lang.annotation.Annotation;
import java.lang.reflect.AnnotatedArrayType;
import java.lang.reflect.AnnotatedParameterizedType;
import java.lang.reflect.AnnotatedType;
import java.lang.reflect.AnnotatedWildcardType;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.lang.reflect.RecordComponent;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import org.streamrune.core.Internal;
import org.streamrune.core.SealedHierarchy;

/**
 * Finds the command types that declare Jakarta Bean Validation constraints, by plain reflection: no
 * Bean Validation provider is needed to read them.
 *
 * <p>The integrations run it at startup when command validation is enabled but cannot be carried
 * out. A command that declares constraints refuses the start there, since its constraints would not
 * be checked; with no such command, nothing would be validated anyway and the start goes on.
 *
 * <p>A type declares constraints when the type itself, one of its superclasses or interfaces, a
 * field that is not static, a JavaBeans getter ({@code getId()}, {@code boolean isActive()}) or a
 * record component carries a constraint, or carries one on a type argument or an array component
 * type of its declared type ({@code List<@NotBlank String>}), or a type-use annotation on that
 * declared type itself. A constraint is an annotation whose type is meta-annotated with {@link
 * Constraint}, the container of a repeated constraint ({@code @Size.List}) or {@link Valid}, which
 * cascades validation into the value. Types of the {@code java.} packages are not read.
 *
 * <p>For each registered command type the type itself is inspected and, for a sealed type, every
 * permitted subclass recursively. Non-sealed subtypes of a registered type cannot be enumerated
 * without classpath scanning and are not inspected. A sealed type whose permitted subclasses cannot
 * be read is refused with an {@link IllegalStateException} (see {@link SealedHierarchy}).
 *
 * @hidden
 */
@Internal
public final class CommandConstraints {

  /** How many command types a message names before it counts the rest. */
  private static final int NAMED = 3;

  /**
   * The INFO line of a start whose command validation is enabled, cannot be carried out for want of
   * a Bean Validation provider, and has nothing to check: no registered command type declares a
   * constraint, and none has subtypes the check cannot see ({@link #uninspectedCommandTypes}).
   */
  public static final String NOTHING_TO_VALIDATE =
      "StreamRune: no registered command type declares a Jakarta constraint, so command validation"
          + " has nothing to check; no Bean Validation provider is on the classpath to check one.";

  private CommandConstraints() {}

  /**
   * Returns the command types among {@code registeredCommandTypes}, and the permitted subclasses of
   * the sealed ones, that declare constraints.
   *
   * @param registeredCommandTypes the command types registered with a command bus
   * @return the types that declare constraints, each once, in registration order
   * @throws IllegalArgumentException if {@code registeredCommandTypes} is null
   * @throws IllegalStateException if a sealed type's permitted subclasses cannot be read
   */
  public static List<Class<?>> constrainedCommandTypes(
      Collection<Class<?>> registeredCommandTypes) {
    if (registeredCommandTypes == null) {
      throw new IllegalArgumentException("registeredCommandTypes is required");
    }
    Set<Class<?>> candidates = new LinkedHashSet<>();
    for (Class<?> commandType : registeredCommandTypes) {
      collectSealedHierarchy(commandType, candidates);
    }
    List<Class<?>> constrained = new ArrayList<>();
    for (Class<?> candidate : candidates) {
      if (declaresConstraints(candidate)) {
        constrained.add(candidate);
      }
    }
    return List.copyOf(constrained);
  }

  /**
   * Returns the command types among {@code registeredCommandTypes}, and the permitted subclasses of
   * the sealed ones, whose subtypes this check cannot see: interfaces and abstract classes that are
   * not sealed. The command bus routes an instance of any subtype of a registered type, so a
   * constraint such a subtype declares is found by neither {@link #constrainedCommandTypes} nor
   * anything else at startup.
   *
   * @param registeredCommandTypes the command types registered with a command bus
   * @return those types, each once, in registration order
   * @throws IllegalArgumentException if {@code registeredCommandTypes} is null
   * @throws IllegalStateException if a sealed type's permitted subclasses cannot be read
   */
  public static List<Class<?>> uninspectedCommandTypes(
      Collection<Class<?>> registeredCommandTypes) {
    if (registeredCommandTypes == null) {
      throw new IllegalArgumentException("registeredCommandTypes is required");
    }
    Set<Class<?>> candidates = new LinkedHashSet<>();
    for (Class<?> commandType : registeredCommandTypes) {
      collectSealedHierarchy(commandType, candidates);
    }
    List<Class<?>> uninspected = new ArrayList<>();
    for (Class<?> candidate : candidates) {
      if (!candidate.isSealed()
          && (candidate.isInterface() || Modifier.isAbstract(candidate.getModifiers()))) {
        uninspected.add(candidate);
      }
    }
    return List.copyOf(uninspected);
  }

  /**
   * Returns the concrete command types among {@code registeredCommandTypes}, and the permitted
   * subclasses of the sealed ones, that declare constraints the given validator does not know of:
   * {@code validator.getConstraintsForClass(type).isBeanConstrained()} is {@code false}. Such a
   * validator passes every instance of the type unchecked. A validator that reads classes by
   * reflection knows every constraint this class finds; one built over a fixed set of classes, as
   * Quarkus builds Hibernate Validator from the classes of its index, knows the constraints of
   * those classes only. Interfaces and abstract classes are not asked: no dispatched command is an
   * instance of one of them alone.
   *
   * <p>A type is asked only when it declares constraints as Hibernate Validator reads them: a
   * type-use annotation on a member's declared type itself, and one on an array's component type or
   * inside it, is no constraint there, so a validator that does not report such a type knows of
   * nothing it would check.
   *
   * @param validator the validator command validation runs with
   * @param registeredCommandTypes the command types registered with a command bus
   * @return those types, each once, in registration order
   * @throws IllegalArgumentException if an argument is null
   * @throws IllegalStateException if a sealed type's permitted subclasses cannot be read
   */
  public static List<Class<?>> constrainedTypesUnknownTo(
      jakarta.validation.Validator validator, Collection<Class<?>> registeredCommandTypes) {
    if (validator == null) {
      throw new IllegalArgumentException("validator is required");
    }
    return constrainedCommandTypes(registeredCommandTypes).stream()
        .filter(type -> !type.isInterface() && !Modifier.isAbstract(type.getModifiers()))
        .filter(type -> declares(type, true))
        .filter(type -> !validator.getConstraintsForClass(type).isBeanConstrained())
        .toList();
  }

  /**
   * {@link #constrainedTypesUnknownTo(jakarta.validation.Validator, Collection)} for the validator
   * {@code interceptor} validates with. An interceptor without a validator validates nothing and
   * has nothing unknown to it.
   *
   * @param interceptor the command validation interceptor a command bus runs
   * @param registeredCommandTypes the command types registered with a command bus
   * @return the types whose constraints the interceptor's validator does not know of
   * @throws IllegalArgumentException if an argument is null
   * @throws IllegalStateException if a sealed type's permitted subclasses cannot be read
   */
  public static List<Class<?>> constrainedTypesUnknownTo(
      BeanValidationInterceptor interceptor, Collection<Class<?>> registeredCommandTypes) {
    if (interceptor == null) {
      throw new IllegalArgumentException("interceptor is required");
    }
    if (interceptor.validator() == null) {
      return List.of();
    }
    return constrainedTypesUnknownTo(interceptor.validator(), registeredCommandTypes);
  }

  /**
   * Whether {@code type} declares constraints as Hibernate Validator reads them (see {@link
   * #constrainedTypesUnknownTo(jakarta.validation.Validator, Collection)}).
   */
  static boolean declaresConstraintsAsHibernateValidatorReadsThem(Class<?> type) {
    return declares(type, true);
  }

  /**
   * Whether {@code type}, or one of its supertypes, declares a constraint or a cascade.
   *
   * @param type the type to inspect
   * @return {@code true} when a Bean Validation provider would find something to check on it
   * @throws IllegalArgumentException if {@code type} is null
   * @throws IllegalStateException naming the type, when the JVM cannot read its members: a type
   *     they name is missing from the class path, or a generic signature is malformed
   */
  public static boolean declaresConstraints(Class<?> type) {
    if (type == null) {
      throw new IllegalArgumentException("type is required");
    }
    return declares(type, false);
  }

  /**
   * Whether {@code type} or a supertype declares a constraint; {@code asHibernate} leaves out what
   * Hibernate Validator does not read: a type-use annotation on a member's declared type itself and
   * the component types of arrays.
   */
  private static boolean declares(Class<?> type, boolean asHibernate) {
    Set<Class<?>> hierarchy = new LinkedHashSet<>();
    try {
      collectSupertypes(type, hierarchy);
      for (Class<?> declaring : hierarchy) {
        if (declaresOwnConstraints(declaring, asHibernate)) {
          return true;
        }
      }
      return false;
    } catch (LinkageError
        | TypeNotPresentException
        | java.lang.reflect.MalformedParameterizedTypeException
        | java.lang.annotation.AnnotationFormatError unreadable) {
      throw unreadableType(type, unreadable);
    }
  }

  private static IllegalStateException unreadableType(Class<?> type, Throwable unreadable) {
    return new IllegalStateException(
        "StreamRune: cannot read the constraints of command type "
            + type.getName()
            + ": "
            + unreadable,
        unreadable);
  }

  /**
   * Returns the names of the properties of {@code type} and its supertypes that carry a constraint
   * or a cascade, as {@link #declaresConstraints} finds them: a field or a record component by its
   * name, a JavaBeans getter by its property ({@code getUnitPrice()} is {@code unitPrice}, {@code
   * isActive()} is {@code active}, {@code hasLines()} is {@code lines}, {@code getURL()} is {@code
   * URL}). A constraint on the type itself names no property.
   *
   * @param type the type to inspect
   * @return the property names, each once, in the order they are found
   * @throws IllegalArgumentException if {@code type} is null
   * @throws IllegalStateException naming the type, when the JVM cannot read its members
   */
  public static Set<String> constrainedPropertyNames(Class<?> type) {
    if (type == null) {
      throw new IllegalArgumentException("type is required");
    }
    Set<Class<?>> hierarchy = new LinkedHashSet<>();
    Set<String> names = new LinkedHashSet<>();
    try {
      collectSupertypes(type, hierarchy);
      for (Class<?> declaring : hierarchy) {
        collectConstrainedProperties(declaring, names, false);
      }
      return names;
    } catch (LinkageError
        | TypeNotPresentException
        | java.lang.reflect.MalformedParameterizedTypeException
        | java.lang.annotation.AnnotationFormatError unreadable) {
      throw unreadableType(type, unreadable);
    }
  }

  /**
   * The refusal of a start whose command validation is enabled while no Bean Validation provider
   * can be bootstrapped, and some registered commands declare constraints.
   *
   * @param constrained the command types that declare constraints, at least one
   * @param providers the providers the application can add, as the integration's users name them
   * @param cause the message of the bootstrap failure, or {@code null} when none is known
   * @return the message
   */
  public static String noProviderRefusal(
      List<Class<?>> constrained, String providers, String cause) {
    return "StreamRune: "
        + declare(constrained.size())
        + " Jakarta constraints that would not be checked: "
        + names(constrained.stream().map(Class::getName).toList())
        + ". Command validation is enabled (streamrune.validation-enabled), but no Bean Validation"
        + " provider could be bootstrapped. Add one ("
        + providers
        + "), or set streamrune.validation-enabled=false to run these commands without their"
        + " constraints checked."
        + (cause == null ? "" : " Cause: " + cause);
  }

  /**
   * The WARN of a start whose command validation is enabled while no Bean Validation provider can
   * be bootstrapped, and some registered command types have subtypes the check cannot see ({@link
   * #uninspectedCommandTypes}).
   *
   * @param uninspected those command types, at least one
   * @param providers the providers the application can add, as the integration's users name them
   * @return the message
   */
  public static String uninspectedSubtypesWarning(List<Class<?>> uninspected, String providers) {
    return "StreamRune: no Bean Validation provider could be bootstrapped, and the subtypes of "
        + (uninspected.size() == 1
            ? "1 registered command type are"
            : uninspected.size() + " registered command types are")
        + " not inspected for Jakarta constraints: "
        + names(uninspected.stream().map(Class::getName).toList())
        + ". A constraint such a subtype declares is not checked. Add a provider ("
        + providers
        + "), seal the type so that its subtypes are inspected, or set"
        + " streamrune.validation-enabled=false.";
  }

  /**
   * The subject of a message about {@code count} command types: {@code "1 command type declares"}
   * or {@code "N command types declare"}.
   *
   * @param count how many command types the message is about
   * @return the subject and its verb
   */
  public static String declare(int count) {
    return count == 1 ? "1 command type declares" : count + " command types declare";
  }

  /**
   * Joins the first three names with commas and counts the rest: {@code "a.A, b.B, c.C and 2
   * more"}.
   *
   * @param typeNames the names, in the order to list them
   * @return the list as a message writes it
   */
  public static String names(List<String> typeNames) {
    String named = String.join(", ", typeNames.subList(0, Math.min(NAMED, typeNames.size())));
    int rest = typeNames.size() - NAMED;
    return rest > 0 ? named + " and " + rest + " more" : named;
  }

  private static void collectSealedHierarchy(Class<?> type, Set<Class<?>> out) {
    if (type == null || !out.add(type)) {
      return;
    }
    for (Class<?> permitted :
        SealedHierarchy.permittedSubclasses(type, "the command validation startup check")) {
      collectSealedHierarchy(permitted, out);
    }
  }

  private static void collectSupertypes(Class<?> type, Set<Class<?>> out) {
    if (type == null || type.getName().startsWith("java.") || !out.add(type)) {
      return;
    }
    collectSupertypes(type.getSuperclass(), out);
    for (Class<?> implemented : type.getInterfaces()) {
      collectSupertypes(implemented, out);
    }
  }

  private static boolean declaresOwnConstraints(Class<?> type, boolean asHibernate) {
    if (anyConstraint(type.getDeclaredAnnotations())) {
      return true;
    }
    Set<String> names = new LinkedHashSet<>();
    collectConstrainedProperties(type, names, asHibernate);
    return !names.isEmpty();
  }

  /** Adds the properties {@code type} itself declares with a constraint or a cascade. */
  private static void collectConstrainedProperties(
      Class<?> type, Set<String> out, boolean asHibernate) {
    for (Field field : type.getDeclaredFields()) {
      if (!Modifier.isStatic(field.getModifiers())
          && !field.isSynthetic()
          && (anyConstraint(field.getDeclaredAnnotations())
              || constrainedMemberType(field.getAnnotatedType(), asHibernate))) {
        out.add(field.getName());
      }
    }
    for (Method method : type.getDeclaredMethods()) {
      if (isGetter(method)
          && (anyConstraint(method.getDeclaredAnnotations())
              || constrainedMemberType(method.getAnnotatedReturnType(), asHibernate))) {
        out.add(propertyName(method.getName()));
      }
    }
    RecordComponent[] components = type.getRecordComponents();
    if (components != null) {
      for (RecordComponent component : components) {
        if (anyConstraint(component.getDeclaredAnnotations())
            || constrainedMemberType(component.getAnnotatedType(), asHibernate)) {
          out.add(component.getName());
        }
      }
    }
  }

  /**
   * The JavaBeans property of a getter's name: the prefix dropped and the first letter lowered,
   * unless the first two letters are both upper case.
   */
  private static String propertyName(String getterName) {
    String bare = getterName.substring(getterName.startsWith("is") ? 2 : 3);
    if (bare.length() > 1
        && Character.isUpperCase(bare.charAt(0))
        && Character.isUpperCase(bare.charAt(1))) {
      return bare;
    }
    return Character.toLowerCase(bare.charAt(0)) + bare.substring(1);
  }

  /**
   * A JavaBeans getter, the only methods whose constraints {@code Validator#validate} checks, as
   * Hibernate Validator selects them: no parameters, and either a name of {@code get} and more
   * returning a value, or a name of {@code is} or {@code has} and more returning a primitive {@code
   * boolean}.
   */
  private static boolean isGetter(Method method) {
    String name = method.getName();
    Class<?> returned = method.getReturnType();
    return method.getParameterCount() == 0
        && returned != void.class
        && ((name.startsWith("get") && name.length() > 3)
            || (returned == boolean.class
                && ((name.startsWith("is") && name.length() > 2)
                    || (name.startsWith("has") && name.length() > 3))))
        && !Modifier.isStatic(method.getModifiers())
        && !method.isSynthetic()
        && !method.isBridge();
  }

  /**
   * Whether a constraint sits on a member's declared type. {@code asHibernate} reads it as
   * Hibernate Validator does, which takes a member's constraints from its declaration annotations
   * and its type arguments: a type-use annotation on the declared type itself ({@code
   * String @NotNull []}, or a constraint whose only target is {@code TYPE_USE} in front of a
   * field's type) and the component types of an array are not read. Otherwise both count:
   * Micronaut's validator applies a type-use constraint on the declared type.
   */
  private static boolean constrainedMemberType(AnnotatedType annotated, boolean asHibernate) {
    if (!asHibernate && anyConstraint(annotated.getDeclaredAnnotations())) {
      return true;
    }
    return constrainedTypeArgument(annotated, asHibernate);
  }

  /**
   * Whether a constraint sits on the type or, recursively, on one of its type arguments, wildcard
   * bounds or (unless {@code asHibernate}) array component types. A type variable's bounds are not
   * read: a provider does not validate against them, and a recursive bound would not end.
   */
  private static boolean constrainedType(AnnotatedType annotated, boolean asHibernate) {
    return anyConstraint(annotated.getDeclaredAnnotations())
        || constrainedTypeArgument(annotated, asHibernate);
  }

  /** Whether a constraint sits on a type argument, wildcard bound or array component type. */
  private static boolean constrainedTypeArgument(AnnotatedType annotated, boolean asHibernate) {
    return switch (annotated) {
      case AnnotatedParameterizedType parameterized ->
          anyConstrainedType(parameterized.getAnnotatedActualTypeArguments(), asHibernate);
      case AnnotatedArrayType array ->
          !asHibernate && constrainedType(array.getAnnotatedGenericComponentType(), false);
      case AnnotatedWildcardType wildcard ->
          anyConstrainedType(wildcard.getAnnotatedUpperBounds(), asHibernate)
              || anyConstrainedType(wildcard.getAnnotatedLowerBounds(), asHibernate);
      default -> false;
    };
  }

  private static boolean anyConstrainedType(AnnotatedType[] types, boolean asHibernate) {
    for (AnnotatedType type : types) {
      if (constrainedType(type, asHibernate)) {
        return true;
      }
    }
    return false;
  }

  private static boolean anyConstraint(Annotation[] annotations) {
    for (Annotation annotation : annotations) {
      if (isConstraint(annotation.annotationType())) {
        return true;
      }
    }
    return false;
  }

  /**
   * A constraint, a cascade, or the container of a repeated constraint: an annotation type whose
   * {@code value()} is an array of a constraint type.
   */
  private static boolean isConstraint(Class<? extends Annotation> annotationType) {
    if (annotationType == Valid.class || annotationType.isAnnotationPresent(Constraint.class)) {
      return true;
    }
    for (Method member : annotationType.getDeclaredMethods()) {
      Class<?> returned = member.getReturnType();
      if (member.getName().equals("value")
          && returned.isArray()
          && returned.getComponentType().isAnnotation()
          && returned.getComponentType().isAnnotationPresent(Constraint.class)) {
        return true;
      }
    }
    return false;
  }
}
