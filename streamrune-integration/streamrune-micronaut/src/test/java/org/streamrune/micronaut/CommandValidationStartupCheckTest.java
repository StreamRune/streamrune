package org.streamrune.micronaut;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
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
