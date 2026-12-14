package org.streamrune.runtime;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.streamrune.core.AggregateState;
import org.streamrune.core.Command;
import org.streamrune.core.CommandNames;
import org.streamrune.core.DeciderFactory;
import org.streamrune.core.DomainEvent;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;

class DerivedCommandTypesTest {

  sealed interface OrderCommand extends Command {
    record Place(String id) implements OrderCommand {}

    record Cancel(String id) implements OrderCommand {}
  }

  record Refund(String id) implements Command {}

  record Done() implements DomainEvent {}

  record State() implements AggregateState {}

  private static <C extends Command> DeciderRegistration<C, State, DomainEvent> registration(
      Class<C> type) {
    return new DeciderRegistration<>(
        AggregateType.of("order"),
        type,
        c -> AggregateId.of("a"),
        DeciderFactory.<C, State, DomainEvent>of(
            State::new, (c, s) -> List.of(new Done()), (s, e) -> s));
  }

  @Test
  void theRegistrationsAreNamedWithTheCommandNamesApplied() {
    var types =
        DerivedCommandTypes.from(
            List.of(registration(OrderCommand.class), registration(Refund.class)),
            CommandNames.builder()
                .name("order.place", OrderCommand.Place.class)
                .alias("PlaceOrder", OrderCommand.Place.class)
                .build());

    assertEquals("order.place", types.commandTypeOf(OrderCommand.Place.class));
    assertEquals("Cancel", types.commandTypeOf(OrderCommand.Cancel.class));
    assertEquals("Refund", types.commandTypeOf(Refund.class));
    assertEquals(Optional.of(OrderCommand.Place.class), types.resolveCommandType("PlaceOrder"));
    assertTrue(types.answersTo(OrderCommand.Place.class, "PlaceOrder"));
    assertFalse(types.answersTo(OrderCommand.Cancel.class, "PlaceOrder"));
    assertEquals(3, types.registeredTypes().size());
    assertEquals(
        "Command names in use: "
            + OrderCommand.Place.class.getName()
            + " -> order.place (CommandNames.name), "
            + OrderCommand.Cancel.class.getName()
            + " -> Cancel (default rule), "
            + Refund.class.getName()
            + " -> Refund (default rule)",
        types.describe());
  }

  @Test
  void noRegistrationNamesNothing() {
    var types = DerivedCommandTypes.from(List.of(), CommandNames.builder().build());

    assertTrue(types.registeredTypes().isEmpty());
    assertEquals("Command names in use: none", types.describe());
  }

  @Test
  void bothArgumentsAreRequired() {
    assertThrows(
        NullPointerException.class,
        () -> DerivedCommandTypes.from(null, CommandNames.builder().build()));
    assertThrows(NullPointerException.class, () -> DerivedCommandTypes.from(List.of(), null));
  }
}
