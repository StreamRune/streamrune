package org.streamrune.micronaut;

import io.micronaut.core.annotation.AnnotationMetadata;
import io.micronaut.core.beans.BeanIntrospector;
import io.micronaut.core.beans.BeanProperty;
import io.micronaut.core.beans.exceptions.IntrospectionException;
import io.micronaut.core.type.Argument;
import jakarta.validation.ConstraintViolation;
import jakarta.validation.Validator;
import jakarta.validation.executable.ExecutableValidator;
import jakarta.validation.metadata.BeanDescriptor;
import java.lang.reflect.Modifier;
import java.util.Collection;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.streamrune.runtime.CommandConstraints;

/**
 * A {@link Validator} decorator that treats Micronaut's "no bean introspection" failure as "no
 * constraints" instead of an error.
 *
 * <p>Micronaut Validation is compile-time: its validator can only validate classes annotated with
 * {@code @Introspected} (or registered via {@code @Introspected(classes = ...)}) and throws a
 * {@code ValidationException} for everything else. Command classes are framework-agnostic domain
 * types and frequently lack that annotation — without this guard every command dispatch would fail.
 * When the delegate is Micronaut's validator, non-introspected types are skipped: a type without
 * constraints has nothing to check, and one with constraints is logged once at WARN so the gap is
 * visible. {@link CommandValidationStartupCheck} refuses the start for a registered command of the
 * second kind ({@link #uncheckedConstrainedTypes}), so the WARN reports a command that check cannot
 * see: a subtype of a registered command type that is not sealed. Reflection-based validators
 * (e.g., Hibernate Validator) are delegated to unconditionally.
 */
final class IntrospectionSafeValidator implements Validator {

  private static final Logger logger = LoggerFactory.getLogger(IntrospectionSafeValidator.class);

  /** The marker {@code micronaut-validation-processor} writes on an element to validate. */
  private static final String VALIDATED_ELEMENT =
      "io.micronaut.validation.annotation.ValidatedElement";

  private static final String CONSTRAINT = "jakarta.validation.Constraint";

  private static final String VALID = "jakarta.validation.Valid";

  private final Validator delegate;
  private final boolean requiresIntrospection;
  private final Set<Class<?>> skippedTypes = ConcurrentHashMap.newKeySet();

  IntrospectionSafeValidator(Validator delegate) {
    this.delegate = delegate;
    this.requiresIntrospection = delegate instanceof io.micronaut.validation.validator.Validator;
  }

  @Override
  public <T> Set<ConstraintViolation<T>> validate(T object, Class<?>... groups) {
    if (object != null && skipNonIntrospected(object.getClass())) {
      return Set.of();
    }
    try {
      return delegate.validate(object, groups);
    } catch (IntrospectionException _) {
      warnOnce(object.getClass());
      return Set.of();
    }
  }

  @Override
  public <T> Set<ConstraintViolation<T>> validateProperty(
      T object, String propertyName, Class<?>... groups) {
    if (object != null && skipNonIntrospected(object.getClass())) {
      return Set.of();
    }
    try {
      return delegate.validateProperty(object, propertyName, groups);
    } catch (IntrospectionException _) {
      warnOnce(object.getClass());
      return Set.of();
    }
  }

  @Override
  public <T> Set<ConstraintViolation<T>> validateValue(
      Class<T> beanType, String propertyName, Object value, Class<?>... groups) {
    if (skipNonIntrospected(beanType)) {
      return Set.of();
    }
    try {
      return delegate.validateValue(beanType, propertyName, value, groups);
    } catch (IntrospectionException _) {
      warnOnce(beanType);
      return Set.of();
    }
  }

  @Override
  public BeanDescriptor getConstraintsForClass(Class<?> clazz) {
    return delegate.getConstraintsForClass(clazz);
  }

  @Override
  public <T> T unwrap(Class<T> type) {
    return delegate.unwrap(type);
  }

  @Override
  public ExecutableValidator forExecutables() {
    return delegate.forExecutables();
  }

  /**
   * Returns the command types among {@code registeredCommandTypes}, and the permitted subclasses of
   * the sealed ones, that declare constraints this validator would skip: none when the delegate
   * reads classes by reflection, otherwise the concrete ones without a bean introspection.
   *
   * @param registeredCommandTypes the command types registered with a command bus
   * @return the types whose constraints would not be checked, in registration order
   */
  List<Class<?>> uncheckedConstrainedTypes(Collection<Class<?>> registeredCommandTypes) {
    if (!requiresIntrospection) {
      return List.of();
    }
    return CommandConstraints.constrainedCommandTypes(registeredCommandTypes).stream()
        .filter(type -> !type.isInterface() && !Modifier.isAbstract(type.getModifiers()))
        .filter(type -> BeanIntrospector.SHARED.findIntrospection(type).isEmpty())
        .toList();
  }

  /**
   * Returns the introspected command types among {@code registeredCommandTypes}, and the permitted
   * subclasses of the sealed ones, with a constraint Micronaut's validator will not reach without
   * {@code micronaut-validation-processor}:
   *
   * <ul>
   *   <li>a constraint or a cascade on a type argument ({@code List<@NotBlank String>}, {@code
   *       List<@Valid Line>}): the validator descends into a property's type arguments only when
   *       the property carries the {@code ValidatedElement} marker the processor writes;
   *   <li>a constrained property whose introspection holds none of its constraints, such as one
   *       inherited from an interface's getter, which only the processor copies into the
   *       introspection.
   * </ul>
   *
   * <p>None when the delegate reads classes by reflection.
   *
   * @param registeredCommandTypes the command types registered with a command bus
   * @return those types, in registration order
   */
  List<Class<?>> typesNeedingTheValidationProcessor(Collection<Class<?>> registeredCommandTypes) {
    if (!requiresIntrospection) {
      return List.of();
    }
    return introspectedConstrainedTypes(registeredCommandTypes).stream()
        .filter(
            type -> {
              Set<String> constrained = CommandConstraints.constrainedPropertyNames(type);
              return BeanIntrospector.SHARED.getIntrospection(type).getBeanProperties().stream()
                  .anyMatch(
                      property ->
                          unmarkedConstrainedContainer(property.asArgument())
                              || (constrained.contains(property.getName())
                                  && !constrainedWithin(property.asArgument())));
            })
        .toList();
  }

  /**
   * Returns the introspected command types among {@code registeredCommandTypes}, and the permitted
   * subclasses of the sealed ones, that declare a constraint on a field or getter their
   * introspection exposes as no readable property, such as a field without a getter: Micronaut's
   * validator checks the properties of the introspection only. None when the delegate reads classes
   * by reflection.
   *
   * @param registeredCommandTypes the command types registered with a command bus
   * @return those types, in registration order
   */
  List<Class<?>> typesWithUnexposedConstraints(Collection<Class<?>> registeredCommandTypes) {
    if (!requiresIntrospection) {
      return List.of();
    }
    return introspectedConstrainedTypes(registeredCommandTypes).stream()
        .filter(
            type -> {
              Set<String> readable =
                  BeanIntrospector.SHARED.getIntrospection(type).getBeanProperties().stream()
                      .filter(property -> !property.isWriteOnly())
                      .map(BeanProperty::getName)
                      .collect(java.util.stream.Collectors.toSet());
              return !readable.containsAll(CommandConstraints.constrainedPropertyNames(type));
            })
        .toList();
  }

  private static List<Class<?>> introspectedConstrainedTypes(
      Collection<Class<?>> registeredCommandTypes) {
    return CommandConstraints.constrainedCommandTypes(registeredCommandTypes).stream()
        .filter(type -> !type.isInterface() && !Modifier.isAbstract(type.getModifiers()))
        .filter(type -> BeanIntrospector.SHARED.findIntrospection(type).isPresent())
        .toList();
  }

  /**
   * Whether {@code argument}, or one of its type arguments, has a type argument that holds a
   * constraint or a cascade, itself or further down, while it lacks the {@code ValidatedElement}
   * marker the validator descends by.
   */
  private static boolean unmarkedConstrainedContainer(Argument<?> argument) {
    boolean marked = argument.getAnnotationMetadata().hasAnnotation(VALIDATED_ELEMENT);
    for (Argument<?> typeArgument : argument.getTypeParameters()) {
      if ((!marked && constrainedWithin(typeArgument))
          || unmarkedConstrainedContainer(typeArgument)) {
        return true;
      }
    }
    return false;
  }

  /** Whether {@code argument} or one of its type arguments, recursively, holds a constraint. */
  private static boolean constrainedWithin(Argument<?> argument) {
    AnnotationMetadata metadata = argument.getAnnotationMetadata();
    if (metadata.hasStereotype(CONSTRAINT) || metadata.hasStereotype(VALID)) {
      return true;
    }
    for (Argument<?> typeArgument : argument.getTypeParameters()) {
      if (constrainedWithin(typeArgument)) {
        return true;
      }
    }
    return false;
  }

  private boolean skipNonIntrospected(Class<?> type) {
    if (!requiresIntrospection) {
      return false;
    }
    if (BeanIntrospector.SHARED.findIntrospection(type).isPresent()) {
      return false;
    }
    warnOnce(type);
    return true;
  }

  private void warnOnce(Class<?> type) {
    if (skippedTypes.add(type) && declaresConstraints(type)) {
      logger.warn(
          "Skipping validation for {}: it declares Jakarta constraints but has no Micronaut bean"
              + " introspection. Annotate the class with @Introspected (or register it via"
              + " @Introspected(classes = ...)) to enable constraint validation.",
          type.getName());
    }
  }

  /**
   * Whether a skipped type declares constraints. A type whose members the JVM cannot read is
   * reported at WARN and counted as declaring none, so that the dispatch it runs in goes on.
   */
  private static boolean declaresConstraints(Class<?> type) {
    try {
      return CommandConstraints.declaresConstraints(type);
    } catch (IllegalStateException unreadable) {
      logger.warn("Skipping validation for {}: {}", type.getName(), unreadable.getMessage());
      return false;
    }
  }
}
