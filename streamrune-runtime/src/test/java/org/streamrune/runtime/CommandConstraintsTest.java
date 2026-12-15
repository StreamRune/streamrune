package org.streamrune.runtime;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import jakarta.validation.Constraint;
import jakarta.validation.Payload;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;
import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;
import java.lang.invoke.MethodHandles;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.streamrune.test.UnregisteredSealedTypes;

class CommandConstraintsTest {

  // --- Command fixtures ---

  record Unconstrained(String id, List<String> lines, Map<String, Integer> counts) {}

  record ComponentConstraint(@NotBlank String id) {}

  @ClassLevelCheck
  record ClassLevelConstraint(String id) {}

  record CascadedLine(@NotBlank String sku) {}

  record Cascade(@Valid CascadedLine line) {}

  record ContainerElementCascade(List<@Valid CascadedLine> lines) {}

  record TypeUseConstraint(List<@NotBlank String> skus) {}

  record NestedTypeUseConstraint(Map<String, List<@Size(max = 3) String>> codes) {}

  record ArrayElementConstraint(@NotNull String[] codes) {}

  record CustomConstraint(@Sku String sku) {}

  record RepeatedConstraint(@Size.List({@Size(min = 1), @Size(max = 9)}) String code) {}

  static final class FieldConstraint {
    @NotNull private String id;

    String id() {
      return id;
    }
  }

  static final class GetterConstraint {
    private String id;

    @NotNull
    public String getId() {
      return id;
    }

    public void setId(String id) {
      this.id = id;
    }
  }

  record WildcardConstraint(List<? extends @NotBlank CharSequence> names) {}

  record LowerBoundWildcardConstraint(List<? super @NotNull String> sink) {}

  record UnconstrainedWildcard(List<? extends CharSequence> names, List<?> any) {}

  static final class BooleanGetters {
    @jakarta.validation.constraints.AssertTrue
    public boolean isActive() {
      return true;
    }
  }

  static final class HasGetter {
    public List<@NotBlank String> hasLines() {
      return List.of();
    }
  }

  /** Methods named like getters that are not: a bare prefix, a parameter, a void result. */
  static final class GetterLookalikes {
    @NotNull
    public String get() {
      return "";
    }

    @NotNull
    public String getWith(String argument) {
      return argument;
    }

    @NotNull
    public static String getShared() {
      return "";
    }

    public void getNothing() {}
  }

  static final class StaticFieldOnly {
    @NotNull static String shared = "x";
  }

  static class ConstrainedBase {
    @NotNull String id;
  }

  static final class InheritsConstraint extends ConstrainedBase {}

  interface ConstrainedContract {
    @NotBlank
    String getId();
  }

  record ImplementsConstrainedContract(String id) implements ConstrainedContract {
    @Override
    public String getId() {
      return id;
    }
  }

  /** A return-value constraint of a method that is no getter, which validate() does not check. */
  static final class ConstrainedNonGetter {
    @NotNull
    String compute(String input) {
      return input;
    }

    @NotNull
    String describe() {
      return "x";
    }
  }

  sealed interface Orders permits PlaceOrder, CancelOrder {}

  record PlaceOrder(String id) implements Orders {}

  record CancelOrder(@NotBlank String reason) implements Orders {}

  /** A custom constraint: an annotation meta-annotated with {@link Constraint}. */
  @Constraint(validatedBy = {})
  @Target({ElementType.FIELD, ElementType.METHOD, ElementType.PARAMETER, ElementType.TYPE_USE})
  @Retention(RetentionPolicy.RUNTIME)
  @interface Sku {
    String message() default "not a SKU";

    Class<?>[] groups() default {};

    Class<? extends Payload>[] payload() default {};
  }

  /** A class-level custom constraint. */
  @Constraint(validatedBy = {})
  @Target(ElementType.TYPE)
  @Retention(RetentionPolicy.RUNTIME)
  @interface ClassLevelCheck {
    String message() default "inconsistent";

    Class<?>[] groups() default {};

    Class<? extends Payload>[] payload() default {};
  }

  /** An annotation that is no constraint. */
  @Target({ElementType.FIELD, ElementType.METHOD, ElementType.PARAMETER, ElementType.TYPE_USE})
  @Retention(RetentionPolicy.RUNTIME)
  @interface Marker {}

  record MarkedOnly(@Marker String id, List<@Marker String> tags) {}

  // --- declaresConstraints ---

  @Test
  void aCommandWithoutConstraintsDeclaresNone() {
    assertFalse(CommandConstraints.declaresConstraints(Unconstrained.class));
    assertFalse(CommandConstraints.declaresConstraints(MarkedOnly.class));
    assertFalse(CommandConstraints.declaresConstraints(StaticFieldOnly.class));
    assertFalse(CommandConstraints.declaresConstraints(PlaceOrder.class));
    assertFalse(CommandConstraints.declaresConstraints(ConstrainedNonGetter.class));
    assertFalse(CommandConstraints.declaresConstraints(UnconstrainedWildcard.class));
    assertFalse(CommandConstraints.declaresConstraints(GetterLookalikes.class));
  }

  @Test
  void aConstraintOnARecordComponentIsDeclared() {
    assertTrue(CommandConstraints.declaresConstraints(ComponentConstraint.class));
  }

  @Test
  void aClassLevelConstraintIsDeclared() {
    assertTrue(CommandConstraints.declaresConstraints(ClassLevelConstraint.class));
  }

  @Test
  void aCascadeIsDeclared() {
    assertTrue(CommandConstraints.declaresConstraints(Cascade.class));
    assertTrue(CommandConstraints.declaresConstraints(ContainerElementCascade.class));
  }

  @Test
  void aTypeUseConstraintIsDeclared() {
    assertTrue(CommandConstraints.declaresConstraints(TypeUseConstraint.class));
    assertTrue(CommandConstraints.declaresConstraints(NestedTypeUseConstraint.class));
    assertTrue(CommandConstraints.declaresConstraints(ArrayElementConstraint.class));
    assertTrue(CommandConstraints.declaresConstraints(WildcardConstraint.class));
    assertTrue(CommandConstraints.declaresConstraints(LowerBoundWildcardConstraint.class));
  }

  @Test
  void aCustomConstraintIsDeclared() {
    assertTrue(CommandConstraints.declaresConstraints(CustomConstraint.class));
  }

  @Test
  void aRepeatedConstraintIsDeclared() {
    assertTrue(CommandConstraints.declaresConstraints(RepeatedConstraint.class));
  }

  @Test
  void constraintsOnAFieldOrAGetterAreDeclared() {
    assertTrue(CommandConstraints.declaresConstraints(FieldConstraint.class));
    assertTrue(CommandConstraints.declaresConstraints(GetterConstraint.class));
    assertTrue(CommandConstraints.declaresConstraints(BooleanGetters.class));
    assertTrue(CommandConstraints.declaresConstraints(HasGetter.class));
  }

  @Test
  void constraintsOfASupertypeAreDeclared() {
    assertTrue(CommandConstraints.declaresConstraints(InheritsConstraint.class));
    assertTrue(CommandConstraints.declaresConstraints(ImplementsConstrainedContract.class));
  }

  // --- constrainedCommandTypes ---

  @Test
  void theConstrainedTypesOfARegistrationAreListedInOrder() {
    assertEquals(
        List.of(ComponentConstraint.class, Cascade.class),
        CommandConstraints.constrainedCommandTypes(
            List.of(Unconstrained.class, ComponentConstraint.class, Cascade.class)));
  }

  @Test
  void theSubtypesOfARegisteredSealedTypeAreInspected() {
    assertEquals(
        List.of(CancelOrder.class),
        CommandConstraints.constrainedCommandTypes(List.of(Orders.class)));
  }

  @Test
  void aTypeRegisteredTwiceIsListedOnce() {
    assertEquals(
        List.of(CancelOrder.class),
        CommandConstraints.constrainedCommandTypes(List.of(Orders.class, CancelOrder.class)));
  }

  @Test
  void aSealedTypeWhoseSubtypesCannotBeReadIsRefused() {
    Class<?> unregistered = UnregisteredSealedTypes.sealedInterface(MethodHandles.lookup());
    var thrown =
        assertThrows(
            IllegalStateException.class,
            () -> CommandConstraints.constrainedCommandTypes(List.of(unregistered)));
    assertTrue(thrown.getMessage().contains(unregistered.getName()), thrown.getMessage());
  }

  @Test
  void aMissingRegistrationIsRefused() {
    assertThrows(
        IllegalArgumentException.class, () -> CommandConstraints.constrainedCommandTypes(null));
    assertThrows(
        IllegalArgumentException.class, () -> CommandConstraints.declaresConstraints(null));
  }

  // --- messages ---

  @Test
  void theRefusalNamesAtMostThreeTypesAndCountsTheRest() {
    String message =
        CommandConstraints.noProviderRefusal(
            List.of(
                ComponentConstraint.class,
                Cascade.class,
                TypeUseConstraint.class,
                CustomConstraint.class,
                FieldConstraint.class),
            "hibernate-validator");
    assertTrue(message.contains("5 command types"), message);
    assertTrue(message.contains(ComponentConstraint.class.getName()), message);
    assertTrue(message.contains(TypeUseConstraint.class.getName()), message);
    assertFalse(message.contains(CustomConstraint.class.getName()), message);
    assertTrue(message.contains("and 2 more"), message);
    assertTrue(message.contains("hibernate-validator"), message);
    assertTrue(message.contains("streamrune.validation-enabled=false"), message);
  }

  @Test
  void theRefusalOfOneTypeNamesIt() {
    String message =
        CommandConstraints.noProviderRefusal(List.of(ComponentConstraint.class), "a provider");
    assertTrue(message.contains("1 command type declares"), message);
    assertTrue(message.contains(ComponentConstraint.class.getName()), message);
    assertFalse(message.contains("more"), message);
  }

  @Test
  void theNamesOfThreeTypesCarryNoRemainder() {
    assertEquals("a.A, b.B, c.C", CommandConstraints.names(List.of("a.A", "b.B", "c.C")));
    assertEquals(
        "a.A, b.B, c.C and 1 more", CommandConstraints.names(List.of("a.A", "b.B", "c.C", "d.D")));
  }
}
