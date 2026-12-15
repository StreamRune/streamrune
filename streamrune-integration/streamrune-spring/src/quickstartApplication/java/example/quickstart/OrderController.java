package example.quickstart;

import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.streamrune.core.CommandBus;

/** The controller of {@code docs/QUICKSTART.md}, section 8. */
@RestController
@RequestMapping("/orders")
public class OrderController {
  private final CommandBus commandBus;

  /**
   * Creates the controller.
   *
   * @param commandBus the command bus
   */
  public OrderController(CommandBus commandBus) {
    this.commandBus = commandBus;
  }

  /**
   * Places an order.
   *
   * @param command the command
   * @return the order's stream id
   */
  @PostMapping
  public String placeOrder(@RequestBody PlaceOrder command) {
    CommandBus.CommandResult result = commandBus.execute(command);
    return result.streamId().toString();
  }

  /**
   * Confirms an order.
   *
   * @param id the order's id
   * @return the order's stream id
   */
  @PostMapping("/{id}/confirm")
  public String confirmOrder(@PathVariable String id) {
    return commandBus.execute(new ConfirmOrder(id)).streamId().toString();
  }
}
