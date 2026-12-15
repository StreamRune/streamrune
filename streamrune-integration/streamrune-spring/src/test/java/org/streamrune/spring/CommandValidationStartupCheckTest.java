package org.streamrune.spring;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.Set;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.ObjectProvider;
import org.streamrune.runtime.VirtualThreadCommandBus;

class CommandValidationStartupCheckTest {

  record ConstrainedCommand(@jakarta.validation.constraints.NotBlank String id) {}

  record PlainCommand(String id) {}

  @SuppressWarnings("unchecked")
  private static CommandValidationStartupCheck check(Class<?>... commandTypes) {
    VirtualThreadCommandBus bus = mock(VirtualThreadCommandBus.class);
    when(bus.registeredCommandTypes()).thenReturn(Set.of(commandTypes));
    ObjectProvider<VirtualThreadCommandBus> buses = mock(ObjectProvider.class);
    when(buses.orderedStream()).thenAnswer(invocation -> Stream.of(bus));
    return new CommandValidationStartupCheck(buses);
  }

  @Test
  void withAProviderAConstrainedCommandStarts() {
    var check = check(ConstrainedCommand.class);

    assertDoesNotThrow(check::afterSingletonsInstantiated);
  }

  @Test
  void withoutAProviderAConstrainedCommandRefusesTheStart() {
    var check = check(PlainCommand.class, ConstrainedCommand.class);
    check.providerMissing();

    var refused = assertThrows(IllegalStateException.class, check::afterSingletonsInstantiated);

    assertTrue(
        refused.getMessage().contains(ConstrainedCommand.class.getName()), refused.getMessage());
    assertTrue(
        refused.getMessage().contains(CommandValidationStartupCheck.PROVIDERS),
        refused.getMessage());
    assertTrue(
        refused.getMessage().contains("streamrune.validation-enabled=false"), refused.getMessage());
  }

  @Test
  void withoutAProviderCommandsWithoutConstraintsStart() {
    var check = check(PlainCommand.class);
    check.providerMissing();

    assertDoesNotThrow(check::afterSingletonsInstantiated);
  }
}
