package org.streamrune.runtime;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ch.qos.logback.classic.spi.ILoggingEvent;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.streamrune.core.AggregateState;
import org.streamrune.core.AuthorizationException;
import org.streamrune.core.Command;
import org.streamrune.core.CommandNames;
import org.streamrune.core.Decider;
import org.streamrune.core.DomainEvent;
import org.streamrune.core.EventTypeRegistry;
import org.streamrune.core.RequireRole;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.UserAuthority;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.StreamId;
import org.streamrune.test.InMemoryEventStore;

/**
 * A command bus registered with an open interface, whose implementations it knows by the {@link
 * CommandNames} it is given. A role that one of them requires and that nothing enforces is named in
 * one {@code WARN} line at build time, and the bus is built: an application can keep the annotation
 * as documentation of a role it checks in another layer. A sealed interface is refused. With the
 * enforcing interceptor the command needs its role either way.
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
  void anOpenInterfaceWithANamedImplementationIsBuiltWithOneWarning() {
    assertThat(warningsOfBuilding(busOfTheOpenInterface()))
        .singleElement()
        .satisfies(
            line ->
                assertThat(line)
                    .contains(CancelOrder.class.getName())
                    .contains("executes them for every caller")
                    .contains("AnnotationAuthorizationInterceptor")
                    .doesNotContain(PlaceOrder.class.getName()));
  }

  @Test
  void nothingIsLoggedWhenTheInterceptorEnforcesTheRole() {
    assertThat(warningsOfBuilding(busOfTheOpenInterface().interceptors(ENFORCEMENT))).isEmpty();
  }

  /** The {@code WARN} lines of the check while {@code builder} builds its bus. */
  private static List<String> warningsOfBuilding(VirtualThreadCommandBus.Builder builder) {
    var logger =
        (ch.qos.logback.classic.Logger)
            org.slf4j.LoggerFactory.getLogger(AuthorizationConfigurationValidator.class);
    var appender = new ch.qos.logback.core.read.ListAppender<ILoggingEvent>();
    appender.start();
    logger.addAppender(appender);
    try (var _ = builder.build()) {
      return appender.list.stream().map(ILoggingEvent::getFormattedMessage).toList();
    } finally {
      logger.detachAppender(appender);
    }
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
  void withTheInterceptorACommandThatRequiresARoleIsNeverExecutedWithoutOne() {
    try (var bus = busOfTheOpenInterface().interceptors(ENFORCEMENT).build()) {
      assertThatThrownBy(() -> bus.execute(new CancelOrder("1")))
          .isInstanceOf(AuthorizationException.class);
    }
  }
}
