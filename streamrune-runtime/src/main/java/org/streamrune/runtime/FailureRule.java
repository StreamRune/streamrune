package org.streamrune.runtime;

import org.streamrune.core.projection.ProjectionErrorStrategy;

/** What a {@link ProjectionConsumer} does with a chunk that fails. */
enum FailureRule {
  /** Try the chunk again, and halt the projection at the bound. */
  HALT,
  /** Move the checkpoint past a chunk that is not worth another try. */
  SKIP,
  /** Record such a chunk in the dead-letter store, then move the checkpoint past it. */
  DLQ;

  /** The rule for the strategy an application chose. */
  static FailureRule of(ProjectionErrorStrategy strategy) {
    return switch (strategy) {
      case HALT -> HALT;
      case SKIP -> SKIP;
      case DLQ -> DLQ;
    };
  }
}
