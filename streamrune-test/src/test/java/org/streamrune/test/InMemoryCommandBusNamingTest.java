package org.streamrune.test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import org.junit.jupiter.api.Test;
import org.streamrune.core.AggregateState;
import org.streamrune.core.Command;
import org.streamrune.core.CommandNames;
import org.streamrune.core.Decider;
import org.streamrune.core.DomainEvent;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;

/** The test kit's bus names commands as the production bus derives their names. */
class InMemoryCommandBusNamingTest {

  static final AggregateType ORDER = AggregateType.of("order");

  static final class Orders {
    record Cancel(String id) implements Command {}
  }

  static final class Billing {
    record Cancel(String id) implements Command {}
  }

  record Shipped(String id) implements DomainEvent {}

  record Count(int n) implements AggregateState {}

  static final org.streamrune.core.EventTypeRegistry EVENTS =
      org.streamrune.core.SimpleEventTypeRegistry.builder()
          .registerEvent(Shipped.class)
          .registerState(Count.class)
          .build();

  static final class Emit<C extends Command> implements Decider<C, Count, DomainEvent> {
    @Override
    public Count initialState() {
      return new Count(0);
    }

    @Override
    public List<DomainEvent> decide(C command, Count state) {
      return List.of(new Shipped("x"));
    }

    @Override
    public Count evolve(Count state, DomainEvent event) {
      return new Count(state.n() + 1);
    }
  }

  private static <C extends Command>
      InMemoryCommandBus.DeciderRegistration<C, Count, DomainEvent> registration(Class<C> type) {
    return new InMemoryCommandBus.DeciderRegistration<>(
        ORDER, type, c -> AggregateId.of("a"), new Emit<C>());
  }

  @Test
  void aCommandIsNamedByTheDefaultRuleOrItsCommandNames() {
    var bus =
        InMemoryCommandBus.builder()
            .eventStore(new InMemoryEventStore(EVENTS))
            .eventTypeRegistry(EVENTS)
            .commandNames(
                CommandNames.builder().name("billing.Cancel", Billing.Cancel.class).build())
            .register(registration(Orders.Cancel.class))
            .register(registration(Billing.Cancel.class))
            .build();

    assertEquals("Cancel", bus.commandTypes().commandTypeOf(Orders.Cancel.class));
    assertEquals("billing.Cancel", bus.commandTypes().commandTypeOf(Billing.Cancel.class));
    bus.execute(new Billing.Cancel("a"));
  }

  @Test
  void twoClassesWithOneDerivedNameAreRefusedAtBuildAndAtALaterRegistration() {
    var refused =
        assertThrows(
            IllegalStateException.class,
            () ->
                InMemoryCommandBus.builder()
                    .eventStore(new InMemoryEventStore(EVENTS))
                    .eventTypeRegistry(EVENTS)
                    .register(registration(Orders.Cancel.class))
                    .register(registration(Billing.Cancel.class))
                    .build());
    assertTrue(refused.getMessage().startsWith("Command name 'Cancel' is derived for both"));

    var bus =
        InMemoryCommandBus.builder()
            .eventStore(new InMemoryEventStore(EVENTS))
            .eventTypeRegistry(EVENTS)
            .register(registration(Orders.Cancel.class))
            .build();
    assertThrows(
        IllegalStateException.class, () -> bus.register(registration(Billing.Cancel.class)));
    bus.execute(new Orders.Cancel("a"));
  }
}
