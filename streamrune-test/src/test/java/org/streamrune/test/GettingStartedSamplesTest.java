package org.streamrune.test;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.BooleanSupplier;
import java.util.function.Function;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.streamrune.core.AggregateState;
import org.streamrune.core.Command;
import org.streamrune.core.Decider;
import org.streamrune.core.DomainEvent;
import org.streamrune.core.DomainException;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.projection.Projection;
import org.streamrune.core.projection.ProjectionDeliveryMode;
import org.streamrune.core.projection.ProjectionErrorStrategy;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.ProjectionName;
import org.streamrune.runtime.MultiProjectionRunner;
import org.streamrune.runtime.StreamRune;

/**
 * Compiles and runs the code of {@code docs/guide/getting-started.md}, from the events to a
 * projection that runs beside the facade; when one changes, change the other.
 */
class GettingStartedSamplesTest {

  sealed interface OrderEvent extends DomainEvent
      permits OrderEvent.OrderCreated, OrderEvent.OrderConfirmed, OrderEvent.OrderCancelled {

    /** Emitted when an order is first placed. */
    record OrderCreated(String orderId, String customerId) implements OrderEvent {}

    /** Emitted when an order is confirmed for fulfilment. */
    record OrderConfirmed(String orderId) implements OrderEvent {}

    /** Emitted when an order is cancelled, preserving the reason for audit. */
    record OrderCancelled(String orderId, String reason) implements OrderEvent {}
  }

  record OrderState(String orderId, String customerId, OrderStatus status)
      implements AggregateState {

    /** Initial state — no fields populated, stream version is 0. */
    public OrderState() {
      this(null, null, OrderStatus.NEW);
    }

    public OrderState withStatus(OrderStatus newStatus) {
      return new OrderState(orderId, customerId, newStatus);
    }
  }

  enum OrderStatus {
    NEW,
    CONFIRMED,
    CANCELLED
  }

  sealed interface OrderCommand extends Command
      permits OrderCommand.CreateOrder, OrderCommand.ConfirmOrder, OrderCommand.CancelOrder {

    record CreateOrder(String orderId, String customerId) implements OrderCommand {}

    record ConfirmOrder(String orderId) implements OrderCommand {}

    record CancelOrder(String orderId, String reason) implements OrderCommand {}
  }

  static class OrderDecider implements Decider<OrderCommand, OrderState, OrderEvent> {

    @Override
    public OrderState initialState() {
      return new OrderState();
    }

    @Override
    public List<OrderEvent> decide(OrderCommand cmd, OrderState state) {
      return switch (cmd) {
        case OrderCommand.CreateOrder c -> {
          if (state.orderId() != null)
            throw new DomainException("Order " + c.orderId() + " already exists");
          yield List.of(new OrderEvent.OrderCreated(c.orderId(), c.customerId()));
        }

        case OrderCommand.ConfirmOrder c -> {
          if (state.orderId() == null)
            throw new DomainException("Order " + c.orderId() + " does not exist");
          if (state.status() != OrderStatus.NEW)
            throw new DomainException("Cannot confirm an order with status " + state.status());
          yield List.of(new OrderEvent.OrderConfirmed(c.orderId()));
        }

        case OrderCommand.CancelOrder c -> {
          if (state.orderId() == null)
            throw new DomainException("Order " + c.orderId() + " does not exist");
          if (state.status() == OrderStatus.CANCELLED)
            throw new DomainException("Order is already cancelled");
          yield List.of(new OrderEvent.OrderCancelled(c.orderId(), c.reason()));
        }
      };
    }

    @Override
    public OrderState evolve(OrderState state, OrderEvent evt) {
      return switch (evt) {
        case OrderEvent.OrderCreated e ->
            new OrderState(e.orderId(), e.customerId(), OrderStatus.NEW);
        case OrderEvent.OrderConfirmed e -> state.withStatus(OrderStatus.CONFIRMED);
        case OrderEvent.OrderCancelled e -> state.withStatus(OrderStatus.CANCELLED);
      };
    }
  }

  static class OrderRegistry implements Projection {

    private final Map<String, String> statusByOrderId = new ConcurrentHashMap<>();

    @Override
    public void process(List<EventEnvelope> batch) {
      for (var envelope : batch) {
        switch (envelope.event()) {
          case OrderEvent.OrderCreated e -> statusByOrderId.put(e.orderId(), "NEW");
          case OrderEvent.OrderConfirmed e -> statusByOrderId.put(e.orderId(), "CONFIRMED");
          case OrderEvent.OrderCancelled e -> statusByOrderId.put(e.orderId(), "CANCELLED");
          default -> {} // ignore unrelated events
        }
      }
    }

    public String statusFor(String orderId) {
      return statusByOrderId.get(orderId);
    }
  }

  static final AggregateType ORDER = AggregateType.of("order");

  @Test
  @Timeout(60)
  void theRunnerBesideTheFacadeAppliesTheEventOfACommand() throws Exception {
    var typeRegistry =
        SimpleEventTypeRegistry.builder()
            .registerEvent(OrderEvent.OrderCreated.class)
            .registerEvent(OrderEvent.OrderConfirmed.class)
            .registerEvent(OrderEvent.OrderCancelled.class)
            .registerState("OrderState", OrderState.class)
            .build();
    Function<OrderCommand, AggregateId> orderId =
        cmd ->
            switch (cmd) {
              case OrderCommand.CreateOrder c -> AggregateId.of(c.orderId());
              case OrderCommand.ConfirmOrder c -> AggregateId.of(c.orderId());
              case OrderCommand.CancelOrder c -> AggregateId.of(c.orderId());
            };

    var eventStore = new InMemoryEventStore(typeRegistry);
    var streamRune =
        StreamRune.builder()
            .eventStore(eventStore)
            .eventTypeRegistry(typeRegistry)
            .register(ORDER, OrderCommand.class, orderId, new OrderDecider())
            .build();

    var registry = new OrderRegistry();
    var offsetStore = new InMemoryOffsetStore();

    var projections =
        MultiProjectionRunner.builder()
            .eventStore(eventStore)
            .register(
                ProjectionName.of("order_registry"),
                registry,
                ProjectionErrorStrategy.HALT,
                ProjectionDeliveryMode.AT_LEAST_ONCE_IDEMPOTENT,
                offsetStore.subscriptionCheckpoint())
            .build();

    projections.start();

    streamRune.execute(new OrderCommand.CreateOrder("ord-1", "cust-42"));
    waitUntil(() -> "NEW".equals(registry.statusFor("ord-1")));

    // On shutdown: the runner first, then the facade.
    projections.stop();
    streamRune.close();

    assertEquals(
        GlobalOffset.of(1), offsetStore.getLastOffset(ProjectionName.of("order_registry")));
  }

  private static void waitUntil(BooleanSupplier reached) throws InterruptedException {
    long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
    while (!reached.getAsBoolean()) {
      if (System.nanoTime() > deadline) {
        throw new AssertionError("not reached within 30 s");
      }
      Thread.sleep(10);
    }
  }
}
