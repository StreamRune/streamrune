package org.streamrune.core;

import java.util.List;
import java.util.Objects;

/**
 * Defines ordering for paginated queries.
 *
 * <p>Immutable. Factory methods cover the common cases.
 *
 * <p>How a field compares is the reader's: a projection repository sorts a read-model field by its
 * JSON text in code-point order and breaks ties by the row id (see {@link
 * org.streamrune.core.projection.ProjectionRepository#findAll(
 * org.streamrune.core.types.ProjectionName, Class, PageRequest)}), so a number or an instant of
 * varying printed length is not in value order there.
 *
 * @param orders the orders, applied in list order
 */
public record Sort(List<Order> orders) {

  /** Copies the orders into an immutable list. */
  public Sort {
    orders = List.copyOf(orders);
  }

  private static final Sort UNSORTED = new Sort(List.of());

  /**
   * Returns a Sort with no ordering specified.
   *
   * @return a sort with no orders
   */
  public static Sort unsorted() {
    return UNSORTED;
  }

  /**
   * Returns a Sort with a single ascending order on {@code field}.
   *
   * @param field the name of the field to sort on
   * @return a sort with one ascending order on the field
   */
  public static Sort by(String field) {
    return new Sort(List.of(new Order(field, SortDirection.ASC)));
  }

  /**
   * Returns a Sort with a single order on {@code field} in the given direction.
   *
   * @param field the name of the field to sort on
   * @param dir the sort direction
   * @return a sort with one order on the field
   */
  public static Sort by(String field, SortDirection dir) {
    return new Sort(List.of(new Order(field, dir)));
  }

  /**
   * A single field + direction pair.
   *
   * @param field the name of the field to sort on
   * @param direction the sort direction
   */
  public record Order(String field, SortDirection direction) {

    /** Checks that the field is not blank and that the direction is set. */
    public Order {
      Objects.requireNonNull(field, "field");
      if (field.isBlank()) {
        throw new IllegalArgumentException("field must not be blank");
      }
      Objects.requireNonNull(direction, "direction");
    }
  }
}
