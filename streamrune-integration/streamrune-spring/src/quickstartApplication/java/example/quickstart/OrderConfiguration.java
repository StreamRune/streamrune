package example.quickstart;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.streamrune.core.EventTypeRegistry;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.runtime.DeciderRegistration;

/** The configuration of {@code docs/QUICKSTART.md}, section 8. */
@Configuration
public class OrderConfiguration {

  static final AggregateType ORDER = AggregateType.of("order");

  /**
   * The application's event types.
   *
   * @return the registry
   */
  @Bean
  public EventTypeRegistry eventTypeRegistry() {
    return SimpleEventTypeRegistry.builder()
        .registerEvent("OrderPlaced", OrderPlaced.class)
        .registerEvent("OrderConfirmed", OrderConfirmed.class)
        .registerEvent("OrderCancelled", OrderCancelled.class)
        // Snapshots (streamrune.snapshot-every-n-events) store the state under this name.
        .registerState("OrderState", OrderState.class)
        .build();
  }

  /**
   * The sealed root, as in step 6: one registration for every OrderCommand.
   *
   * @return the registration
   */
  @Bean
  public DeciderRegistration<OrderCommand, OrderState, OrderEvent> orderRegistration() {
    return new DeciderRegistration<>(
        ORDER, OrderCommand.class, cmd -> AggregateId.of(cmd.orderId()), new OrderDecider());
  }
}
