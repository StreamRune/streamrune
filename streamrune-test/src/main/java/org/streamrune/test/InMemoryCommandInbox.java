package org.streamrune.test;

import java.time.Instant;
import java.util.Iterator;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import org.streamrune.core.CommandInbox;
import org.streamrune.core.StopSignal;
import org.streamrune.core.types.IdempotencyKey;
import org.streamrune.runtime.jdbc.RetentionBatches;

/**
 * In-memory {@link CommandInbox} for tests. Atomicity of claim+append is provided by the caller
 * (the in-memory event store appends under its global append lock).
 */
public final class InMemoryCommandInbox implements CommandInbox {

  private final ConcurrentHashMap<IdempotencyKey, InboxResult> rows = new ConcurrentHashMap<>();

  /** Creates an empty inbox. */
  public InMemoryCommandInbox() {}

  @Override
  public Optional<InboxResult> find(IdempotencyKey key) {
    return Optional.ofNullable(rows.get(key));
  }

  /**
   * Records a processed command. Called by {@link InMemoryEventStore#appendWithKey} under its lock.
   *
   * @param result the processed command and its result
   */
  public void record(InboxResult result) {
    rows.put(result.key(), result);
  }

  /**
   * Replaces the processed time of the row recorded under {@code key}, so a test can age it without
   * waiting.
   *
   * @throws IllegalStateException if no row is recorded under {@code key}
   */
  void setProcessedAt(IdempotencyKey key, Instant processedAt) {
    Objects.requireNonNull(processedAt, "processedAt is required");
    InboxResult aged =
        rows.computeIfPresent(
            key,
            (k, row) ->
                new InboxResult(
                    row.key(),
                    row.commandType(),
                    row.streamId(),
                    row.finalVersion(),
                    row.globalOffsets(),
                    processedAt));
    if (aged == null) {
      throw new IllegalStateException("no row is recorded under " + key);
    }
  }

  /**
   * {@inheritDoc}
   *
   * <p>Deletes in batches of up to 1000 rows, as the PostgreSQL and SQLite inboxes do.
   *
   * @throws NullPointerException if {@code cutoff} is {@code null}, as on Postgres
   * @throws IllegalArgumentException if {@code stop} is {@code null}
   */
  @Override
  public int deleteProcessedBefore(Instant cutoff, StopSignal stop) {
    Objects.requireNonNull(cutoff, "cutoff");
    return RetentionBatches.deleteUntilDrainedOrStopped(stop, () -> deleteBatch(cutoff));
  }

  private int deleteBatch(Instant cutoff) {
    int deleted = 0;
    Iterator<Map.Entry<IdempotencyKey, InboxResult>> it = rows.entrySet().iterator();
    while (deleted < InMemoryRetention.DELETE_BATCH_SIZE && it.hasNext()) {
      Map.Entry<IdempotencyKey, InboxResult> row = it.next();
      // Removes the row only while it is still the one judged, as the database's re-check does:
      // a row rewritten or removed meanwhile is neither deleted nor counted.
      if (row.getValue().processedAt().isBefore(cutoff)
          && rows.remove(row.getKey(), row.getValue())) {
        deleted++;
      }
    }
    return deleted;
  }
}
