package example.quickstart;

import java.util.List;
import org.springframework.stereotype.Component;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.ProjectionConfig;
import org.streamrune.core.projection.BaseProjection;
import org.streamrune.core.projection.ProjectionDeliveryMode;
import org.streamrune.core.projection.ProjectionRepository;

/** The projection of {@code docs/QUICKSTART.md}, section 8, "A read model". */
@Component
@ProjectionConfig(
    name = OrderSummaryProjection.NAME,
    deliveryMode = ProjectionDeliveryMode.TRANSACTIONAL_LOCAL)
public class OrderSummaryProjection extends BaseProjection {

  /** The projection's name. */
  public static final String NAME = "order_summary";

  /**
   * Creates the projection.
   *
   * @param repository the default read-model store's repository
   */
  public OrderSummaryProjection(ProjectionRepository repository) {
    super(repository, NAME);
  }

  @Override
  public void process(List<EventEnvelope> batch) {
    for (EventEnvelope envelope : batch) {
      switch (envelope.event()) {
        case OrderPlaced e ->
            save(e.orderId(), new OrderSummary(e.orderId(), e.productId(), e.quantity(), "PLACED"));
        case OrderConfirmed e -> changeStatus(e.orderId(), "CONFIRMED");
        case OrderCancelled e -> changeStatus(e.orderId(), "CANCELLED");
        default -> {} // events of other aggregates
      }
    }
  }

  private void changeStatus(String orderId, String status) {
    findById(orderId, OrderSummary.class)
        .ifPresent(
            s -> save(orderId, new OrderSummary(s.orderId(), s.productId(), s.quantity(), status)));
  }
}
