package org.streamrune.micronaut;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.micronaut.context.BeanProvider;
import io.micronaut.context.event.StartupEvent;
import io.micronaut.core.annotation.Introspected;
import jakarta.validation.ConstraintViolation;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.streamrune.core.Command;
import org.streamrune.runtime.VirtualThreadCommandBus;

/**
 * Commands compiled with {@code micronaut-validation-processor}, checked by Micronaut's own
 * validator as the module's command validation interceptor wraps it: the startup check lets them
 * start, and a command that breaks a constraint on a type argument is rejected.
 */
class ValidationProcessorCommandTest {

  @Introspected
  record AddSkus(String orderId, List<@NotBlank String> skus) implements Command {}

  @Introspected
  record SetCodes(Map<String, List<@Size(max = 3) String>> codes) implements Command {}

  @Introspected
  record Line(@NotBlank String sku) {}

  @Introspected
  record AddLines(List<@Valid Line> lines) implements Command {}

  interface Named {
    @NotBlank
    String getName();
  }

  @Introspected
  static final class RenameNamed implements Named, Command {
    private final String name;

    public RenameNamed(String name) {
      this.name = name;
    }

    @Override
    public String getName() {
      return name;
    }
  }

  private final IntrospectionSafeValidator validator =
      new IntrospectionSafeValidator(io.micronaut.validation.validator.Validator.getInstance());

  @Test
  void theStartupCheckLetsCommandsCompiledWithTheProcessorStart() {
    Set<Class<?>> commands =
        Set.of(AddSkus.class, SetCodes.class, AddLines.class, RenameNamed.class);
    VirtualThreadCommandBus bus = mock(VirtualThreadCommandBus.class);
    when(bus.interceptors())
        .thenReturn(List.of(new IntrospectingBeanValidationInterceptor(validator)));
    when(bus.registeredCommandTypes()).thenReturn(commands);
    @SuppressWarnings("unchecked")
    BeanProvider<VirtualThreadCommandBus> buses = mock(BeanProvider.class);
    when(buses.iterator()).thenAnswer(invocation -> List.of(bus).iterator());

    assertEquals(List.of(), validator.typesNeedingTheValidationProcessor(commands));
    assertEquals(List.of(), validator.typesWithUnexposedConstraints(commands));
    assertDoesNotThrow(
        () ->
            new CommandValidationStartupCheck(buses).onApplicationEvent(mock(StartupEvent.class)));
  }

  @Test
  void aBrokenTypeArgumentConstraintIsRejected() {
    assertViolation(new AddSkus("o-1", List.of("")), "skus");
    assertViolation(new SetCodes(Map.of("a", List.of("toolong"))), "codes");
    assertViolation(new AddLines(List.of(new Line(""))), "lines");
    assertViolation(new RenameNamed(""), "name");
  }

  private void assertViolation(Object command, String property) {
    Set<ConstraintViolation<Object>> violations = validator.validate(command);
    assertEquals(1, violations.size(), violations.toString());
    assertTrue(
        violations.iterator().next().getPropertyPath().toString().startsWith(property),
        violations.toString());
  }
}
