package org.streamrune.micronaut;

import org.streamrune.runtime.BeanValidationInterceptor;

/**
 * The module's command validation interceptor: a {@link BeanValidationInterceptor} over an {@link
 * IntrospectionSafeValidator}, which {@link CommandValidationStartupCheck} finds in a bus's chain
 * to check the bus's commands against the validator.
 */
final class IntrospectingBeanValidationInterceptor extends BeanValidationInterceptor {

  private final IntrospectionSafeValidator validator;

  IntrospectingBeanValidationInterceptor(IntrospectionSafeValidator validator) {
    super(validator);
    this.validator = validator;
  }

  IntrospectionSafeValidator safeValidator() {
    return validator;
  }
}
