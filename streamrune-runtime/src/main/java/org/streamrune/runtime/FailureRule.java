package org.streamrune.runtime;

import org.streamrune.core.projection.ProjectionErrorStrategy;

/** What a {@link ProjectionConsumer} does with a chunk that fails. */
enum FailureRule {
  /** Try the chunk again, and halt the projection at the bound. */
  HALT,
  /** Move the checkpoint past a chunk that is not worth another try. */
  SKIP,
  /** Record such a chunk in the dead-letter store, then move the checkpoint past it. */
  DLQ,
  /**
   * Let the failure of a chunk, and the rejection of its commit, out of {@link
   * ProjectionConsumer#applyChunk} as it is. Nothing is logged or recorded in a health entry: the
   * caller has the exception. No strategy of an application leads here.
   */
  THROW;

  /** The rule for the strategy an application chose. */
  static FailureRule of(ProjectionErrorStrategy strategy) {
    return switch (strategy) {
      case HALT -> HALT;
      case SKIP -> SKIP;
      case DLQ -> DLQ;
    };
  }
}
