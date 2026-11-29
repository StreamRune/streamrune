package org.streamrune.runtime.jdbc;

import org.streamrune.core.Internal;
import org.streamrune.core.StopSignal;

/**
 * The batch loop of the stores' retention deletes: one batch after another, each deleting and
 * committing up to the store's batch size, until a batch deletes nothing or the caller's {@link
 * StopSignal} asks to stop.
 *
 * <p>The signal is consulted before every batch, the first one included, so a stop never splits a
 * batch: every batch that ran committed whole, and the rows it deleted stay deleted. The loop ends
 * on a batch that deletes nothing, not on one that deletes fewer rows than the batch size: a
 * concurrent writer that removes or rewrites a candidate inside a batch's window makes that batch
 * delete fewer rows although eligible rows remain, and the next batch reads a fresh snapshot.
 *
 * <p>The PostgreSQL and SQLite stores run their retention deletes through it, and so do the test
 * kit's in-memory stores, so every backend stops between batches the same way.
 *
 * @hidden
 */
@Internal
public final class RetentionBatches {

  /**
   * One batch of a retention delete: deletes and commits up to the store's batch size.
   *
   * @param <X> the checked exception a batch throws, {@code RuntimeException} for none
   */
  @FunctionalInterface
  public interface Batch<X extends Exception> {

    /**
     * Deletes and commits one batch.
     *
     * @return the number of rows the batch deleted; {@code 0} ends the loop
     * @throws X if the batch fails; the loop lets it propagate unwrapped
     */
    int delete() throws X;
  }

  private RetentionBatches() {}

  /**
   * Runs {@code batch} until it deletes nothing or {@code stop} asks to stop.
   *
   * @param stop consulted before every batch
   * @param batch one batch of the delete
   * @param <X> the checked exception a batch throws
   * @return the number of rows every batch that ran deleted together
   * @throws IllegalArgumentException if {@code stop} is null; no batch runs
   * @throws X the first batch failure; the batches before it stay committed
   */
  public static <X extends Exception> int deleteUntilDrainedOrStopped(
      StopSignal stop, Batch<X> batch) throws X {
    if (stop == null) {
      throw new IllegalArgumentException("stop is required");
    }
    int total = 0;
    while (!stop.stopRequested()) {
      int deleted = batch.delete();
      if (deleted == 0) {
        break;
      }
      total += deleted;
    }
    return total;
  }
}
