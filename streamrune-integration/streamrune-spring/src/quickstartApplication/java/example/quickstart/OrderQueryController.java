package example.quickstart;

import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.streamrune.core.projection.ProjectionRepository;
import org.streamrune.core.types.ProjectionName;

/** The query controller of {@code docs/QUICKSTART.md}, section 8, "A read model". */
@RestController
@RequestMapping("/orders")
public class OrderQueryController {
  private final ProjectionRepository readModels;

  /**
   * Creates the controller.
   *
   * @param readModels the default read-model store's repository
   */
  public OrderQueryController(ProjectionRepository readModels) {
    this.readModels = readModels;
  }

  /**
   * Reads an order's summary.
   *
   * @param id the order's id
   * @return the summary, or {@code 404} while the projection has not applied the order
   */
  @GetMapping("/{id}")
  public ResponseEntity<OrderSummary> summary(@PathVariable String id) {
    return readModels
        .findById(ProjectionName.of(OrderSummaryProjection.NAME), id, OrderSummary.class)
        .map(ResponseEntity::ok)
        .orElse(ResponseEntity.notFound().build());
  }
}
