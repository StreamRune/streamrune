package org.streamrune.core;

import java.util.Objects;

/**
 * Pagination request. Zero-based page index.
 *
 * <p>Maximum page size is 1000 entries to prevent runaway queries.
 *
 * @param page the zero-based page index
 * @param size the number of elements per page, from 1 to 1000
 * @param sort the sort order
 */
public record PageRequest(int page, int size, Sort sort) {

  /** Checks the page index, the page size and the sort order. */
  public PageRequest {
    if (page < 0) {
      throw new IllegalArgumentException("page must be >= 0");
    }
    if (size < 1) {
      throw new IllegalArgumentException("size must be >= 1");
    }
    if (size > 1000) {
      throw new IllegalArgumentException("size must be <= 1000");
    }
    Objects.requireNonNull(sort, "sort");
  }

  /**
   * Creates a {@link PageRequest} with no sorting.
   *
   * @param page the zero-based page index
   * @param size the number of elements per page
   * @return a request for the page with no sorting
   */
  public static PageRequest of(int page, int size) {
    return new PageRequest(page, size, Sort.unsorted());
  }

  /**
   * Creates a {@link PageRequest} with the provided sort.
   *
   * @param page the zero-based page index
   * @param size the number of elements per page
   * @param sort the sort order
   * @return a request for the page with the given sort
   */
  public static PageRequest of(int page, int size, Sort sort) {
    return new PageRequest(page, size, sort);
  }

  /**
   * Returns the row offset for use in SQL {@code OFFSET} clauses: {@code page * size}, computed in
   * {@code long} (it exceeds {@link Integer#MAX_VALUE} from page 2147484 at size 1000).
   *
   * @return the row offset of this page
   */
  public long offset() {
    return (long) page * size;
  }
}
