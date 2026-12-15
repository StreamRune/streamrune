package example.quickstart;

/**
 * The read model of {@code docs/QUICKSTART.md}, section 8.
 *
 * @param orderId the order's id
 * @param productId the ordered product
 * @param quantity the ordered quantity
 * @param status the order's status
 */
public record OrderSummary(String orderId, String productId, int quantity, String status) {}
