package org.streamrune.quarkus;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.quarkus.runtime.StartupEvent;
import jakarta.enterprise.inject.Instance;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.streamrune.runtime.VirtualThreadCommandBus;

class CommandValidationStartupCheckTest {

  record ConstrainedCommand(@jakarta.validation.constraints.NotBlank String id) {}

  record PlainCommand(String id) {}

  @SuppressWarnings("unchecked")
  private static CommandValidationStartupCheck check(Class<?>... commandTypes) {
    VirtualThreadCommandBus bus = mock(VirtualThreadCommandBus.class);
    when(bus.registeredCommandTypes()).thenReturn(Set.of(commandTypes));
    Instance<VirtualThreadCommandBus> buses = mock(Instance.class);
    when(buses.iterator()).thenAnswer(invocation -> List.of(bus).iterator());
    return new CommandValidationStartupCheck(buses);
  }

  @Test
  void withAProviderAConstrainedCommandStarts() {
    var check = check(ConstrainedCommand.class);

    assertDoesNotThrow(() -> check.validate(new StartupEvent()));
  }

  @Test
  void withoutAProviderAConstrainedCommandRefusesTheStart() {
    var check = check(PlainCommand.class, ConstrainedCommand.class);
    check.providerMissing();

    var refused =
        assertThrows(IllegalStateException.class, () -> check.validate(new StartupEvent()));

    assertTrue(
        refused.getMessage().contains(ConstrainedCommand.class.getName()), refused.getMessage());
    assertTrue(
        refused.getMessage().contains(CommandValidationStartupCheck.PROVIDERS),
        refused.getMessage());
  }

  @Test
  void withoutAProviderCommandsWithoutConstraintsStart() {
    var check = check(PlainCommand.class);
    check.providerMissing();

    assertDoesNotThrow(() -> check.validate(new StartupEvent()));
  }

  @Test
  @SuppressWarnings("unchecked")
  void theProducerReportsTheMissingProviderToTheCheck() {
    // This module's test class path carries the Bean Validation API and no provider.
    Instance<jakarta.validation.Validator> noValidator = mock(Instance.class);
    when(noValidator.isUnsatisfied()).thenReturn(true);
    CommandValidationStartupCheck check = mock(CommandValidationStartupCheck.class);
    Instance<CommandValidationStartupCheck> checks = mock(Instance.class);
    when(checks.isResolvable()).thenReturn(true);
    when(checks.get()).thenReturn(check);

    var interceptor =
        new StreamRuneProducers()
            .beanValidationInterceptor(TestProperties.of(Map.of()), noValidator, checks);

    assertNull(interceptor);
    verify(check).providerMissing();
  }

  @Test
  @SuppressWarnings("unchecked")
  void withoutTheCheckTheProducerStillReturnsNoInterceptor() {
    Instance<jakarta.validation.Validator> noValidator = mock(Instance.class);
    when(noValidator.isUnsatisfied()).thenReturn(true);
    Instance<CommandValidationStartupCheck> noCheck = mock(Instance.class);

    assertNull(
        new StreamRuneProducers()
            .beanValidationInterceptor(TestProperties.of(Map.of()), noValidator, noCheck));
  }
}
