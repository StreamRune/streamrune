package org.streamrune.runtime;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.streamrune.core.AggregateState;
import org.streamrune.core.AuthorizationException;
import org.streamrune.core.Command;
import org.streamrune.core.CommandInterceptor;
import org.streamrune.core.CommandNames;
import org.streamrune.core.Decider;
import org.streamrune.core.DomainEvent;
import org.streamrune.core.EventTypeRegistry;
import org.streamrune.core.RequireRole;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.UserAuthority;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.IdempotencyKey;
import org.streamrune.core.types.StreamId;
import org.streamrune.test.InMemoryCommandInbox;
import org.streamrune.test.InMemoryDeadLetterQueue;
import org.streamrune.test.InMemoryEventStore;

/**
 * A command bus registered with an open interface, whose implementations it knows by the {@link
 * CommandNames} it is given: a role that one of them requires and that nothing enforces is refused,
 * as it is for a sealed interface. The sealed one is refused at build time, the open one when the
 * command is dispatched, with the same exception and the same ways out, before anything of the
 * command runs.
 */
class UnenforcedRoleOnOpenCommandTypeTest {

  private static final AggregateType ORDER = AggregateType.of("order");

  private static final EventTypeRegistry TYPES =
      SimpleEventTypeRegistry.builder().registerEvent(OrderChanged.class).build();

  private static final AnnotationAuthorizationInterceptor ENFORCEMENT =
      new AnnotationAuthorizationInterceptor(userId -> UserAuthority.EMPTY);

  interface OrderCommand extends Command {
    String id();
  }

  record PlaceOrder(String id) implements OrderCommand {}

  @RequireRole("ADMIN")
  record CancelOrder(String id) implements OrderCommand {}

  sealed interface SealedOrderCommand extends Command permits SealedCancelOrder {
    String id();
  }

  @RequireRole("ADMIN")
  record SealedCancelOrder(String id) implements SealedOrderCommand {}

  record OrderChanged(String id) implements DomainEvent {}

  record OrderState() implements AggregateState {}

  static final class OrderDecider<C extends Command>
      implements Decider<C, OrderState, OrderChanged> {
    @Override
    public OrderState initialState() {
      return new OrderState();
    }

    @Override
    public List<OrderChanged> decide(C command, OrderState state) {
      return List.of(new OrderChanged("1"));
    }

    @Override
    public OrderState evolve(OrderState state, OrderChanged event) {
      return state;
    }
  }

  private final InMemoryEventStore store = new InMemoryEventStore(TYPES);

  private VirtualThreadCommandBus.Builder bus() {
    return VirtualThreadCommandBus.builder()
        .eventTypeRegistry(TYPES)
        .eventStore(store)
        .locker(new LocalStripedLocker(16));
  }

  private VirtualThreadCommandBus.Builder busOfTheOpenInterface() {
    return bus()
        .register(
            ORDER,
            OrderCommand.class,
            command -> AggregateId.of(command.id()),
            new OrderDecider<OrderCommand>())
        .commandNames(
            CommandNames.builder()
                .name("PlaceOrder", PlaceOrder.class)
                .name("CancelOrder", CancelOrder.class)
                .build());
  }

  @Test
  void aSealedInterfaceIsRefused() {
    var builder =
        bus()
            .register(
                ORDER,
                SealedOrderCommand.class,
                command -> AggregateId.of(command.id()),
                new OrderDecider<SealedOrderCommand>());

    assertThatThrownBy(builder::build)
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining(SealedCancelOrder.class.getName());
  }

  @Test
  void anOpenInterfaceWithANamedImplementationIsRefusedAsASealedOneIs() {
    Throwable sealed =
        catchThrowable(
            () ->
                bus()
                    .register(
                        ORDER,
                        SealedOrderCommand.class,
                        command -> AggregateId.of(command.id()),
                        new OrderDecider<SealedOrderCommand>())
                    .build());

    try (var bus = busOfTheOpenInterface().build()) {
      Throwable open = catchThrowable(() -> bus.execute(new CancelOrder("1")));

      assertThat(open).hasSameClassAs(sealed);
      assertThat(open.getMessage())
          .isEqualTo(
              sealed
                  .getMessage()
                  .replace(SealedCancelOrder.class.getName(), CancelOrder.class.getName()));
    }
  }

  /** The refusal comes before the interceptors, the decider and the inbox, on every dispatch. */
  @Test
  void aRefusedCommandRunsNothingAndStoresNothing() {
    var reached = new ArrayList<String>();
    var deadLetters = new InMemoryDeadLetterQueue();
    var inbox = new InMemoryCommandInbox();
    var observer =
        new CommandInterceptor() {
          @Override
          public boolean before(CommandInterceptor.CommandContext context) {
            reached.add("before");
            return true;
          }

          @Override
          public void onError(CommandInterceptor.CommandContext context, Throwable error) {
            reached.add("onError");
          }
        };
    var key = IdempotencyKey.of("key-1");
    try (var bus =
        busOfTheOpenInterface()
            .eventStore(store.withCommandInbox(inbox))
            .commandInbox(inbox)
            .deadLetterQueue(deadLetters)
            .objectMapper(new ObjectMapper())
            .interceptors(observer)
            .build()) {
      for (int i = 0; i < 2; i++) {
        assertThatThrownBy(() -> bus.execute(new CancelOrder("1"), key))
            .isInstanceOf(IllegalStateException.class)
            .hasMessageContaining(CancelOrder.class.getName());
      }
      assertThatThrownBy(() -> bus.executeAsync(new CancelOrder("1")).join())
          .hasRootCauseInstanceOf(IllegalStateException.class);
    }

    assertThat(reached).isEmpty();
    assertThat(store.load(StreamId.of(ORDER, AggregateId.of("1"))).events()).isEmpty();
    assertThat(deadLetters.all()).isEmpty();
    assertThat(inbox.find(key)).isEmpty();
  }

  /** The control of the next test: the same bus executes a command without an annotation. */
  @Test
  void aCommandWithoutARoleIsExecuted() {
    try (var bus = busOfTheOpenInterface().build()) {
      bus.execute(new PlaceOrder("1"));
    }

    assertThat(store.load(StreamId.of(ORDER, AggregateId.of("1"))).events()).hasSize(1);
  }

  @Test
  void aCommandThatRequiresARoleIsNeverExecutedWithoutOne() {
    try (var bus = busOfTheOpenInterface().interceptors(ENFORCEMENT).build()) {
      assertThatThrownBy(() -> bus.execute(new CancelOrder("1")))
          .isInstanceOf(AuthorizationException.class);
    }
  }
}
