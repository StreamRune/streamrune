package example.quickstart;

import java.util.List;
import org.streamrune.core.AggregateState;
import org.streamrune.core.Command;
import org.streamrune.core.Decider;
import org.streamrune.core.DomainEvent;
import org.streamrune.core.DomainException;

// The order aggregate of docs/QUICKSTART.md, sections 3 and 4.

sealed interface OrderEvent extends DomainEvent
    permits OrderPlaced, OrderConfirmed, OrderCancelled {
  String orderId();
}

record OrderPlaced(String orderId, String productId, int quantity) implements OrderEvent {}

record OrderConfirmed(String orderId) implements OrderEvent {}

record OrderCancelled(String orderId, String reason) implements OrderEvent {}

sealed interface OrderCommand extends Command permits PlaceOrder, ConfirmOrder, CancelOrder {
  String orderId();
}

record PlaceOrder(String orderId, String productId, int quantity) implements OrderCommand {}

record ConfirmOrder(String orderId) implements OrderCommand {}

record CancelOrder(String orderId, String reason) implements OrderCommand {}

record OrderState(String orderId, boolean placed, boolean confirmed, boolean cancelled)
    implements AggregateState {
  static final OrderState EMPTY = new OrderState(null, false, false, false);
}

final class OrderDecider implements Decider<OrderCommand, OrderState, OrderEvent> {

  @Override
  public OrderState initialState() {
    return OrderState.EMPTY;
  }

  @Override
  public List<OrderEvent> decide(OrderCommand command, OrderState state) {
    return switch (command) {
      case PlaceOrder cmd -> {
        if (state.placed()) {
          throw new DomainException("Order " + cmd.orderId() + " already exists");
        }
        yield List.of(new OrderPlaced(cmd.orderId(), cmd.productId(), cmd.quantity()));
      }
      case ConfirmOrder cmd -> {
        if (!state.placed()) {
          throw new DomainException("Order " + cmd.orderId() + " does not exist");
        }
        if (state.cancelled()) {
          throw new DomainException("Order " + cmd.orderId() + " is cancelled");
        }
        if (state.confirmed()) {
          throw new DomainException("Order " + cmd.orderId() + " is already confirmed");
        }
        yield List.of(new OrderConfirmed(cmd.orderId()));
      }
      case CancelOrder cmd -> {
        if (!state.placed()) {
          throw new DomainException("Order " + cmd.orderId() + " does not exist");
        }
        if (state.cancelled()) {
          throw new DomainException("Order " + cmd.orderId() + " is already cancelled");
        }
        yield List.of(new OrderCancelled(cmd.orderId(), cmd.reason()));
      }
    };
  }

  @Override
  public OrderState evolve(OrderState state, OrderEvent event) {
    return switch (event) {
      case OrderPlaced e -> new OrderState(e.orderId(), true, false, false);
      case OrderConfirmed _ -> new OrderState(state.orderId(), true, true, state.cancelled());
      case OrderCancelled _ -> new OrderState(state.orderId(), true, state.confirmed(), true);
    };
  }
}
