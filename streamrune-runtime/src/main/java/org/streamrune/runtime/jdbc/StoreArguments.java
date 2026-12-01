package org.streamrune.runtime.jdbc;

import org.streamrune.core.Internal;

/**
 * The argument checks the dead-letter and saga stores share, held once so every backend and the
 * in-memory test stores refuse a bad argument with the same message.
 *
 * @hidden
 */
@Internal
public final class StoreArguments {

  private StoreArguments() {}

  /**
   * Refuses a missing argument.
   *
   * @param value the argument
   * @param name the argument's name, used in the message
   * @throws IllegalArgumentException if {@code value} is {@code null}
   */
  public static void requireArgument(Object value, String name) {
    if (value == null) {
      throw new IllegalArgumentException(name + " is required");
    }
  }

  /**
   * Refuses a page size that is not positive.
   *
   * @param limit the page size
   * @throws IllegalArgumentException if {@code limit} is zero or negative
   */
  public static void requirePositiveLimit(int limit) {
    if (limit <= 0) {
      throw new IllegalArgumentException("limit must be > 0");
    }
  }
}
