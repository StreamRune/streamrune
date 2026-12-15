package org.streamrune.runtime;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import jakarta.validation.Constraint;
import jakarta.validation.Payload;
import jakarta.validation.Valid;
import jakarta.validation.Validation;
import jakarta.validation.Validator;
import jakarta.validation.ValidatorFactory;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;
import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.hibernate.validator.PredefinedScopeHibernateValidator;
import org.hibernate.validator.messageinterpolation.ParameterMessageInterpolator;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * {@link CommandConstraints} held to Hibernate Validator: what the class finds by reflection is
 * what the provider validates, and {@link CommandConstraints#constrainedTypesUnknownTo} names the
 * commands a validator built over a fixed set of classes passes unchecked.
 */
class CommandConstraintsValidatorTest {

  record ComponentConstraint(@NotBlank String id) {}

  record TypeArgumentConstraint(List<@NotBlank String> skus) {}

  record NestedTypeArgumentConstraint(Map<String, List<@Size(max = 3) String>> codes) {}

  record Line(@NotBlank String sku) {}

  record Cascade(@Valid Line line) {}

  record TypeArgumentCascade(List<@Valid Line> lines) {}

  record ArrayElementConstraint(@NotNull String[] codes) {}

  static final class FieldConstraint {
    @NotNull private String id;
  }

  static final class GetterConstraint {
    @NotNull
    public String getId() {
      return null;
    }
  }

  static class ConstrainedBase {
    @NotNull String id;
  }

  static final class InheritsConstraint extends ConstrainedBase {}

  record Unconstrained(String id, List<String> lines) {}

  /** A constraint that applies to type uses only. */
  @Constraint(validatedBy = {})
  @Target(ElementType.TYPE_USE)
  @Retention(RetentionPolicy.RUNTIME)
  @interface TypeUseOnly {
    String message() default "invalid";

    Class<?>[] groups() default {};

    Class<? extends Payload>[] payload() default {};
  }

  /** A type-use constraint on the declared type itself, which the provider does not read. */
  record TopLevelTypeUse(@TypeUseOnly String id, String @NotNull [] codes) {}

  record TypeUseOnlyArgument(List<@TypeUseOnly String> ids) {}

  /** Constraints on array component types only, which the provider does not read either. */
  record ComponentOnly(@TypeUseOnly String[] codes, List<@NotBlank String>[] batches) {}

  sealed interface Orders permits PlaceOrder, CancelOrder {}

  record PlaceOrder(@NotBlank String id) implements Orders {}

  record CancelOrder(@NotBlank String reason) implements Orders {}

  interface OpenCommand {
    @NotBlank
    String getId();
  }

  private static final List<Class<?>> SHAPES =
      List.of(
          ComponentConstraint.class,
          TypeArgumentConstraint.class,
          NestedTypeArgumentConstraint.class,
          Cascade.class,
          TypeArgumentCascade.class,
          ArrayElementConstraint.class,
          FieldConstraint.class,
          GetterConstraint.class,
          InheritsConstraint.class,
          Unconstrained.class,
          TopLevelTypeUse.class,
          TypeUseOnlyArgument.class,
          ComponentOnly.class);

  private static ValidatorFactory reflecting;

  private static ValidatorFactory predefined;

  @BeforeAll
  static void buildValidators() {
    reflecting =
        Validation.byDefaultProvider()
            .configure()
            .messageInterpolator(new ParameterMessageInterpolator())
            .buildValidatorFactory();
    // Built as Quarkus builds it: over the classes of its index only. PlaceOrder is left out.
    predefined =
        Validation.byProvider(PredefinedScopeHibernateValidator.class)
            .configure()
            .initializeBeanMetaData(
                Set.of(
                    ComponentConstraint.class,
                    Line.class,
                    Cascade.class,
                    CancelOrder.class,
                    Orders.class))
            .messageInterpolator(new ParameterMessageInterpolator())
            .buildValidatorFactory();
  }

  @AfterAll
  static void closeValidators() {
    reflecting.close();
    predefined.close();
  }

  @Test
  void whatTheClassFindsAsHibernateValidatorReadsItIsWhatHibernateValidatorValidates() {
    Validator validator = reflecting.getValidator();
    for (Class<?> shape : SHAPES) {
      assertEquals(
          validator.getConstraintsForClass(shape).isBeanConstrained(),
          CommandConstraints.declaresConstraintsAsHibernateValidatorReadsThem(shape),
          shape.getSimpleName());
    }
  }

  /**
   * Type-use constraints on a member's own type and on array components count for the checks that
   * refuse a start without a provider and Micronaut's, whose validator applies them.
   */
  @Test
  void typeUseOnAMembersOwnTypeAndOnArrayComponentsIsDeclared() {
    assertTrue(CommandConstraints.declaresConstraints(TopLevelTypeUse.class));
    assertTrue(CommandConstraints.declaresConstraints(ComponentOnly.class));
  }

  @Test
  void anIndexedCommandWhoseConstraintsHibernateValidatorDoesNotReadIsNotUnknown() {
    assertEquals(
        List.of(),
        CommandConstraints.constrainedTypesUnknownTo(
            reflecting.getValidator(), List.of(TopLevelTypeUse.class, ComponentOnly.class)));
  }

  @Test
  void theValidatorAnInterceptorHoldsIsAsked() {
    assertEquals(
        List.of(TypeArgumentConstraint.class),
        CommandConstraints.constrainedTypesUnknownTo(
            new BeanValidationInterceptor(predefined.getValidator()),
            List.of(ComponentConstraint.class, TypeArgumentConstraint.class)));
    assertEquals(
        List.of(),
        CommandConstraints.constrainedTypesUnknownTo(
            new BeanValidationInterceptor(null), List.of(TypeArgumentConstraint.class)));
    assertThrows(
        IllegalArgumentException.class,
        () ->
            CommandConstraints.constrainedTypesUnknownTo(
                (BeanValidationInterceptor) null, List.of()));
  }

  @Test
  void aValidatorThatReadsClassesByReflectionKnowsEveryConstrainedCommand() {
    assertEquals(
        List.of(), CommandConstraints.constrainedTypesUnknownTo(reflecting.getValidator(), SHAPES));
  }

  @Test
  void aCommandOutsideThePredefinedScopeIsUnknownAndPassesUnchecked() {
    Validator validator = predefined.getValidator();

    assertEquals(
        List.of(PlaceOrder.class, TypeArgumentConstraint.class),
        CommandConstraints.constrainedTypesUnknownTo(
            validator,
            List.of(
                Orders.class,
                ComponentConstraint.class,
                Cascade.class,
                TypeArgumentConstraint.class,
                Unconstrained.class)));
    assertTrue(validator.validate(new PlaceOrder("")).isEmpty());
    assertFalse(validator.validate(new CancelOrder("")).isEmpty());
  }

  @Test
  void interfacesAndAbstractClassesAreNotAsked() {
    assertEquals(
        List.of(),
        CommandConstraints.constrainedTypesUnknownTo(
            predefined.getValidator(), List.of(OpenCommand.class)));
  }

  @Test
  void aMissingValidatorIsRefused() {
    assertThrows(
        IllegalArgumentException.class,
        () ->
            CommandConstraints.constrainedTypesUnknownTo(
                (jakarta.validation.Validator) null, List.of()));
  }
}
