package org.streamrune.core.subscription;

import org.streamrune.core.projection.OffsetStore;

/**
 * Where in the global stream a subscription without a recorded start begins. The offset a position
 * stands for is what {@link OffsetStore#beginAt} records.
 */
public enum StartPosition {

  /** The first event of the global stream: offset {@code 0} is recorded. */
  BEGINNING,

  /**
   * The head of the global stream at the moment the start is recorded: the offset of the last event
   * stored, or {@code 0} on an empty store. No event at or before it is delivered.
   */
  HEAD
}
