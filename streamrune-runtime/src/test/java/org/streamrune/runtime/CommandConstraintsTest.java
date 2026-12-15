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
    @jakarta.validation.constraints.AssertTrue
    public boolean hasLines() {
      return true;
    }
  }

  /** {@code is} and {@code has} methods that return no primitive boolean are no getters. */
  static final class NonBooleanIsAndHas {
    @NotNull
    public String isoCode() {
      return "";
    }

    @NotNull
    public String hashKey() {
      return "";
    }

    @jakarta.validation.constraints.AssertTrue
    public Boolean isBoxed() {
      return true;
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
    assertFalse(CommandConstraints.declaresConstraints(NonBooleanIsAndHas.class));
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

  // --- constrainedPropertyNames ---

  static final class AcronymGetter {
    @NotNull
    public String getURL() {
      return "";
    }

    @NotNull
    public String getX() {
      return "";
    }
  }

  @Test
  void theConstrainedPropertiesAreNamedAsJavaBeansNamesThem() {
    assertEquals(
        java.util.Set.of("id"),
        CommandConstraints.constrainedPropertyNames(ComponentConstraint.class));
    assertEquals(
        java.util.Set.of("skus"),
        CommandConstraints.constrainedPropertyNames(TypeUseConstraint.class));
    assertEquals(
        java.util.Set.of("id"), CommandConstraints.constrainedPropertyNames(FieldConstraint.class));
    assertEquals(
        java.util.Set.of("id"),
        CommandConstraints.constrainedPropertyNames(GetterConstraint.class));
    assertEquals(
        java.util.Set.of("active"),
        CommandConstraints.constrainedPropertyNames(BooleanGetters.class));
    assertEquals(
        java.util.Set.of("lines"), CommandConstraints.constrainedPropertyNames(HasGetter.class));
    assertEquals(
        java.util.Set.of("URL", "x"),
        CommandConstraints.constrainedPropertyNames(AcronymGetter.class));
  }

  @Test
  void theConstrainedPropertiesOfASupertypeAreNamed() {
    assertEquals(
        java.util.Set.of("id"),
        CommandConstraints.constrainedPropertyNames(InheritsConstraint.class));
    assertEquals(
        java.util.Set.of("id"),
        CommandConstraints.constrainedPropertyNames(ImplementsConstrainedContract.class));
  }

  @Test
  void aClassLevelConstraintNamesNoProperty() {
    assertEquals(
        java.util.Set.of(),
        CommandConstraints.constrainedPropertyNames(ClassLevelConstraint.class));
    assertEquals(
        java.util.Set.of(), CommandConstraints.constrainedPropertyNames(Unconstrained.class));
  }

  @Test
  void thePropertiesOfAnUnreadableTypeAreRefusedByName() throws Exception {
    Class<?> unreadable = classWithAFieldOfAMissingType("PropertiesOfAMissingType");
    var thrown =
        assertThrows(
            IllegalStateException.class,
            () -> CommandConstraints.constrainedPropertyNames(unreadable));
    assertTrue(thrown.getMessage().contains(unreadable.getName()), thrown.getMessage());
    assertThrows(
        IllegalArgumentException.class, () -> CommandConstraints.constrainedPropertyNames(null));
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

  // --- uninspectedCommandTypes ---

  interface OpenCommands {}

  abstract static class AbstractCommand {}

  sealed interface MixedRoot permits OpenBranch, ClosedLeaf {}

  non-sealed interface OpenBranch extends MixedRoot {}

  record ClosedLeaf() implements MixedRoot {}

  @Test
  void openInterfacesAndAbstractClassesAreUninspected() {
    assertEquals(
        List.of(OpenCommands.class, AbstractCommand.class, OpenBranch.class),
        CommandConstraints.uninspectedCommandTypes(
            List.of(
                Unconstrained.class,
                OpenCommands.class,
                AbstractCommand.class,
                Orders.class,
                MixedRoot.class)));
    assertThrows(
        IllegalArgumentException.class, () -> CommandConstraints.uninspectedCommandTypes(null));
  }

  @Test
  void theWarningNamesTheUninspectedTypesAndTheRemedies() {
    String one =
        CommandConstraints.uninspectedSubtypesWarning(List.of(OpenCommands.class), "a provider");
    assertTrue(one.contains("1 registered command type are"), one);
    assertTrue(one.contains(OpenCommands.class.getName()), one);
    assertTrue(one.contains("seal the type"), one);
    assertTrue(one.contains("streamrune.validation-enabled=false"), one);
    String two =
        CommandConstraints.uninspectedSubtypesWarning(
            List.of(OpenCommands.class, AbstractCommand.class), "a provider");
    assertTrue(two.contains("2 registered command types are"), two);
  }

  // --- unreadable types ---

  @Test
  void aCommandTypeWhoseMembersCannotBeReadIsRefusedByName() throws Exception {
    Class<?> unreadable = classWithAFieldOfAMissingType();
    var thrown =
        assertThrows(
            IllegalStateException.class,
            () -> CommandConstraints.constrainedCommandTypes(List.of(unreadable)));
    assertTrue(thrown.getMessage().contains(unreadable.getName()), thrown.getMessage());
    assertTrue(thrown.getMessage().contains("cannot read the constraints"), thrown.getMessage());
  }

  /** A class with a field whose type is not on the class path: reading its fields fails. */
  static Class<?> classWithAFieldOfAMissingType() throws IllegalAccessException {
    return classWithAFieldOfAMissingType("FieldOfAMissingType");
  }

  /** {@link #classWithAFieldOfAMissingType()} under another name, defined once per name. */
  static Class<?> classWithAFieldOfAMissingType(String simpleName) throws IllegalAccessException {
    String name = CommandConstraintsTest.class.getPackageName() + "." + simpleName;
    byte[] bytes =
        java.lang.classfile.ClassFile.of()
            .build(
                java.lang.constant.ClassDesc.of(name),
                cb ->
                    cb.withFlags(java.lang.classfile.ClassFile.ACC_PUBLIC)
                        .withSuperclass(java.lang.constant.ConstantDescs.CD_Object)
                        .withField(
                            "missing",
                            java.lang.constant.ClassDesc.of("org.streamrune.absent.Missing"),
                            java.lang.classfile.ClassFile.ACC_PRIVATE));
    return MethodHandles.lookup().defineClass(bytes);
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
            "hibernate-validator",
            null);
    assertTrue(message.contains("5 command types"), message);
    assertTrue(message.contains(ComponentConstraint.class.getName()), message);
    assertTrue(message.contains(TypeUseConstraint.class.getName()), message);
    assertFalse(message.contains(CustomConstraint.class.getName()), message);
    assertTrue(message.contains("and 2 more"), message);
    assertTrue(message.contains("hibernate-validator"), message);
    assertTrue(message.contains("streamrune.validation-enabled=false"), message);
    assertFalse(message.contains("Cause:"), message);
  }

  @Test
  void theRefusalOfOneTypeNamesIt() {
    String message =
        CommandConstraints.noProviderRefusal(
            List.of(ComponentConstraint.class), "a provider", "no provider found");
    assertTrue(message.contains("1 command type declares"), message);
    assertTrue(message.contains(ComponentConstraint.class.getName()), message);
    assertFalse(message.contains("more"), message);
    assertTrue(message.endsWith(" Cause: no provider found"), message);
  }

  @Test
  void theNamesOfThreeTypesCarryNoRemainder() {
    assertEquals("a.A, b.B, c.C", CommandConstraints.names(List.of("a.A", "b.B", "c.C")));
    assertEquals(
        "a.A, b.B, c.C and 1 more", CommandConstraints.names(List.of("a.A", "b.B", "c.C", "d.D")));
  }
}
