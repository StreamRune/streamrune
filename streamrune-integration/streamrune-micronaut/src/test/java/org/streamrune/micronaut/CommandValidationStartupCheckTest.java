package org.streamrune.micronaut;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.micronaut.context.BeanProvider;
import io.micronaut.context.event.StartupEvent;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.streamrune.core.CommandInterceptor;
import org.streamrune.runtime.BeanValidationInterceptor;
import org.streamrune.runtime.VirtualThreadCommandBus;

class CommandValidationStartupCheckTest {

  record ConstrainedCommand(@jakarta.validation.constraints.NotBlank String id) {}

  record PlainCommand(String id) {}

  /**
   * Compiled without {@code micronaut-validation-processor}, as this module's tests are: the
   * introspection holds the type-argument constraint but not the marker the validator descends by.
   */
  @io.micronaut.core.annotation.Introspected
  record AddSkus(String id, List<@jakarta.validation.constraints.NotBlank String> skus) {}

  /** Its constrained field has no getter, so its introspection exposes no property for it. */
  @io.micronaut.core.annotation.Introspected
  static final class Rename {
    @jakarta.validation.constraints.NotBlank private String name;

    public Rename(String name) {
      this.name = name;
    }

    String name() {
      return name;
    }
  }

  interface Named {
    @jakarta.validation.constraints.NotBlank
    String getName();
  }

  /**
   * Inherits its only constraint from an interface's getter, which an introspection compiled
   * without {@code micronaut-validation-processor} does not hold.
   */
  @io.micronaut.core.annotation.Introspected
  static final class RenameNamed implements Named {
    private final String name;

    public RenameNamed(String name) {
      this.name = name;
    }

    @Override
    public String getName() {
      return name;
    }
  }

  /** A constraint that applies to type uses only. */
  @jakarta.validation.Constraint(validatedBy = {})
  @java.lang.annotation.Target(java.lang.annotation.ElementType.TYPE_USE)
  @java.lang.annotation.Retention(java.lang.annotation.RetentionPolicy.RUNTIME)
  @interface TypeUseOnly {
    String message() default "invalid";

    Class<?>[] groups() default {};

    Class<? extends jakarta.validation.Payload>[] payload() default {};
  }

  /**
   * Its constraint is a type-use annotation on the component's own type, and it has no
   * introspection.
   */
  record TypeUseCommand(@TypeUseOnly String name) {}

  @io.micronaut.core.annotation.Introspected
  record IntrospectedCommand(@jakarta.validation.constraints.NotBlank String id) {}

  private static VirtualThreadCommandBus bus(
      List<CommandInterceptor> interceptors, Set<Class<?>> commandTypes) {
    VirtualThreadCommandBus bus = mock(VirtualThreadCommandBus.class);
    when(bus.interceptors()).thenReturn(interceptors);
    when(bus.registeredCommandTypes()).thenReturn(commandTypes);
    return bus;
  }

  @SuppressWarnings("unchecked")
  private static CommandValidationStartupCheck check(VirtualThreadCommandBus... buses) {
    BeanProvider<VirtualThreadCommandBus> provider = mock(BeanProvider.class);
    when(provider.iterator()).thenAnswer(invocation -> List.of(buses).iterator());
    return new CommandValidationStartupCheck(provider);
  }

  private static IntrospectingBeanValidationInterceptor micronautValidation() {
    return new IntrospectingBeanValidationInterceptor(
        new IntrospectionSafeValidator(mock(io.micronaut.validation.validator.Validator.class)));
  }

  @Test
  void aConstrainedCommandWithoutAnIntrospectionRefusesTheStart() {
    var check =
        check(
            bus(
                List.of(micronautValidation()),
                Set.of(PlainCommand.class, ConstrainedCommand.class)));

    var refused =
        assertThrows(
            IllegalStateException.class, () -> check.onApplicationEvent(mock(StartupEvent.class)));

    assertTrue(
        refused.getMessage().contains(ConstrainedCommand.class.getName()), refused.getMessage());
    assertTrue(
        refused.getMessage().contains("streamrune.validation-enabled=false"), refused.getMessage());
    assertTrue(refused.getMessage().contains("@Introspected"), refused.getMessage());
  }

  @Test
  void anIntrospectedTypeArgumentConstraintWithoutTheValidationProcessorRefusesTheStart() {
    var check = check(bus(List.of(micronautValidation()), Set.of(AddSkus.class)));

    var refused =
        assertThrows(
            IllegalStateException.class, () -> check.onApplicationEvent(mock(StartupEvent.class)));

    String message = refused.getMessage();
    assertTrue(message.contains(AddSkus.class.getName()), message);
    assertTrue(
        message.contains(
            "annotationProcessor(\"io.micronaut.validation:micronaut-validation-processor\")"),
        message);
    assertTrue(message.contains("streamrune.validation-enabled=false"), message);
    assertFalse(message.contains("@Introspected"), message);
  }

  @Test
  void aConstraintInheritedFromAnInterfaceWithoutTheValidationProcessorRefusesTheStart() {
    var check = check(bus(List.of(micronautValidation()), Set.of(RenameNamed.class)));

    var refused =
        assertThrows(
            IllegalStateException.class, () -> check.onApplicationEvent(mock(StartupEvent.class)));

    String message = refused.getMessage();
    assertTrue(message.contains(RenameNamed.class.getName()), message);
    assertTrue(message.contains("micronaut-validation-processor"), message);
  }

  @Test
  void aTypeUseConstraintWithoutAnIntrospectionRefusesTheStart() {
    var check = check(bus(List.of(micronautValidation()), Set.of(TypeUseCommand.class)));

    var refused =
        assertThrows(
            IllegalStateException.class, () -> check.onApplicationEvent(mock(StartupEvent.class)));

    assertTrue(refused.getMessage().contains(TypeUseCommand.class.getName()), refused.getMessage());
    assertTrue(refused.getMessage().contains("@Introspected"), refused.getMessage());
  }

  @Test
  void aConstrainedFieldTheIntrospectionDoesNotExposeRefusesTheStart() {
    var check = check(bus(List.of(micronautValidation()), Set.of(Rename.class)));

    var refused =
        assertThrows(
            IllegalStateException.class, () -> check.onApplicationEvent(mock(StartupEvent.class)));

    String message = refused.getMessage();
    assertTrue(message.contains(Rename.class.getName()), message);
    assertTrue(message.contains("public getter"), message);
    assertTrue(message.contains("streamrune.validation-enabled=false"), message);
  }

  @Test
  void everyReasonIsNamedInOneRefusal() {
    var check =
        check(
            bus(
                List.of(micronautValidation()),
                Set.of(ConstrainedCommand.class, AddSkus.class, Rename.class)));

    var refused =
        assertThrows(
            IllegalStateException.class, () -> check.onApplicationEvent(mock(StartupEvent.class)));

    String message = refused.getMessage();
    assertTrue(message.contains(ConstrainedCommand.class.getName()), message);
    assertTrue(message.contains(AddSkus.class.getName()), message);
    assertTrue(message.contains(Rename.class.getName()), message);
  }

  @Test
  void anIntrospectedCommandWithPropertyConstraintsStarts() {
    var check = check(bus(List.of(micronautValidation()), Set.of(IntrospectedCommand.class)));

    assertDoesNotThrow(() -> check.onApplicationEvent(mock(StartupEvent.class)));
  }

  @Test
  void commandsWithoutConstraintsStart() {
    var check = check(bus(List.of(micronautValidation()), Set.of(PlainCommand.class)));

    assertDoesNotThrow(() -> check.onApplicationEvent(mock(StartupEvent.class)));
  }

  @Test
  void aBusWithTheApplicationsOwnValidationIsNotChecked() {
    var check =
        check(
            bus(
                List.of(new BeanValidationInterceptor(mock(jakarta.validation.Validator.class))),
                Set.of(ConstrainedCommand.class)));

    assertDoesNotThrow(() -> check.onApplicationEvent(mock(StartupEvent.class)));
  }

  @Test
  void runsInTheValidatorsTier() {
    assertEquals(1000, check().getOrder());
  }
}
