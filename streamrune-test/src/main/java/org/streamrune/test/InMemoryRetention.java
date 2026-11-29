package org.streamrune.test;

/**
 * The batch size of the in-memory stores' retention deletes. They delete in batches as the
 * PostgreSQL and SQLite stores do, through the same loop ({@code RetentionBatches}), so a {@link
 * org.streamrune.core.StopSignal} stops them between batches the same way.
 */
final class InMemoryRetention {

  /** The most rows one batch of an in-memory retention delete removes. */
  static final int DELETE_BATCH_SIZE = 1000;

  private InMemoryRetention() {}
}
