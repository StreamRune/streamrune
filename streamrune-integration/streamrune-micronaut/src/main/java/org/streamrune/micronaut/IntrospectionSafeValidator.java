package org.streamrune.micronaut;

import io.micronaut.core.beans.BeanIntrospector;
import io.micronaut.core.beans.exceptions.IntrospectionException;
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
