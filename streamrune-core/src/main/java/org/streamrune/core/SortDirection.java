package org.streamrune.core;

/**
 * Direction for sort orders.
 *
 * <p><b>Closed.</b> This enum never gains a constant, so a {@code switch} over it may list both
 * without a {@code default} branch.
 */
public enum SortDirection {
  /** Ascending order. */
  ASC,
  /** Descending order. */
  DESC
}
