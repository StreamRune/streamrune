package org.streamrune.core.projection;

import java.util.List;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.ProjectionName;

/**
 * Persistent store for failed projection batches.
 *
 * <p>Implementations are responsible for durably persisting dead-letter entries so that operators
 * can inspect, replay, or discard failed batches without losing audit information.
 */
public interface ProjectionDeadLetterStore {

  /**
   * Persists a dead-letter entry. An entry is identified by its projection name and {@code
   * fromOffset}; saving one for a batch the store already holds (the batch failed again after a
   * replay attempt) refreshes the stored entry instead of adding a second one: {@code errorType},
   * {@code errorMessage} and {@code failedAt} take the new values, and {@code attempts} becomes the
   * larger of the stored count plus one and the new entry's count, so it never decreases, and stops
   * at {@link Integer#MAX_VALUE}. The last write counts, also when its failure is the older one.
   *
   * <p><b>A range never gets shorter.</b> {@code toOffset} and {@code batchSize} take the new
   * values unless the stored entry reaches further. A runner that lost its lease can finish a write
   * after the next leader has recorded a longer batch from the same offset and moved the checkpoint
   * past it; the entry is then the only record of the events at its end. The store must decide this
   * in the write itself, not from an earlier read.
   *
   * @param entry the entry to save; must not be null
   * @throws IllegalArgumentException if {@code entry} is null
   */
  void save(ProjectionDeadLetterEntry entry);

  /**
   * Returns up to {@code limit} dead-letter entries for the given projection, ordered oldest first
   * — by {@code failedAt} ascending, tie-broken by {@code fromOffset} ascending — so a limited read
   * surfaces the oldest dead-letters first and a backlog larger than {@code limit} still drains
   * from the oldest range.
   *
   * @param projectionName the name of the projection; must not be null or blank
   * @param limit maximum number of entries to return; must be > 0
   * @return an immutable list of matching entries; never null
   * @throws IllegalArgumentException if {@code projectionName} is null or {@code limit} is not
   *     positive
   */
  List<ProjectionDeadLetterEntry> read(ProjectionName projectionName, int limit);

  /**
   * Returns up to {@code limit} dead-letter entries across all projections, ordered oldest first —
   * by {@code failedAt} ascending, tie-broken by {@code fromOffset} ascending — so a limited read
   * surfaces the oldest dead-letters first and a backlog larger than {@code limit} still drains
   * from the oldest range.
   *
   * @param limit maximum number of entries to return; must be > 0
   * @return an immutable list of entries; never null
   * @throws IllegalArgumentException if {@code limit} is not positive
   */
  List<ProjectionDeadLetterEntry> readAll(int limit);

  /**
   * Removes the dead-letter entry identified by projection name and starting offset.
   *
   * @param projectionName the name of the projection; must not be null or blank
   * @param fromOffset the start offset of the batch to discard; must not be null
   * @throws IllegalArgumentException if {@code projectionName} or {@code fromOffset} is null
   */
  void discard(ProjectionName projectionName, GlobalOffset fromOffset);

  /**
   * Removes the dead-letter entry of a batch that was replayed, unless a longer range has been
   * saved for it since {@code replayed} was read: the events at its end were not replayed then, and
   * the entry stays.
   *
   * <p><b>A store of your own, and a decorator, should override this.</b> The stores of the
   * framework decide it in one conditional delete. The default can only read the entry again and
   * then call {@link #discard(ProjectionName, GlobalOffset)}: an entry that grows between the two
   * is removed with the events at its end. That takes a runner that gives up a batch of the same
   * projection at that moment, in this process or in another one: with the default, stop the runner
   * before a replay. A decorator forwards this method to its delegate, or it gets the default
   * instead of the delegate's conditional delete. The default also reads the backlog up to the
   * entry, for each entry replayed.
   *
   * @param replayed the entry as it was read before the replay; must not be null
   * @return {@code false} when nothing was removed: the entry covers a longer range by now, is gone
   *     already, or {@link #read} did not return it to the default
   * @throws IllegalArgumentException if {@code replayed} is null
   */
  default boolean discard(ProjectionDeadLetterEntry replayed) {
    if (replayed == null) {
      throw new IllegalArgumentException("replayed is required");
    }
    // The oldest entries come first, and a replay takes the oldest: as a rule only entries it kept
    // lie before this one. Many of those, or an entry that has grown or is gone, cost more reads.
    int found = -1;
    for (int limit = 100; ; limit = (int) Math.min(limit * 10L, Integer.MAX_VALUE)) {
      List<ProjectionDeadLetterEntry> stored = read(replayed.projectionName(), limit);
      for (ProjectionDeadLetterEntry now : stored) {
        if (now.fromOffset().equals(replayed.fromOffset())) {
          if (now.toOffset().value() > replayed.toOffset().value()) {
            return false;
          }
          discard(replayed.projectionName(), replayed.fromOffset());
          return true;
        }
      }
      // A store may return fewer than it was asked for. It has no more when a larger limit brings
      // nothing new.
      if (stored.size() == found || limit == Integer.MAX_VALUE) {
        return false;
      }
      found = stored.size();
    }
  }

  /**
   * Returns the current projection dead-letter backlog — the total number of dead-letter entries
   * across all projections (permanent read-model holes the runner advanced its checkpoint past).
   * Read-only: it takes no claim/lease, so it is safe to call while the runners poll. Used for
   * backlog observability — the projection runners sample it once per cycle and report it as the
   * {@code streamrune.projections.dead_letter_backlog} gauge, so un-replayed ranges stay visible
   * after a failure burst ends even though the projection reports itself health-UP.
   *
   * <p>The default throws {@link UnsupportedOperationException}: a store that does not support
   * counting is simply excluded from the depth gauge (the runners degrade gracefully after the
   * first throw, exactly like {@code DeadLetterQueue.countPending()} on the command DLQ);
   * dead-letter capture and replay are unaffected. Override it to enable the gauge. The framework's
   * {@code PostgresProjectionDeadLetterStore}, {@code SqliteProjectionDeadLetterStore} and {@code
   * InMemoryProjectionDeadLetterStore} all override it.
   *
   * @return the number of dead-letter entries across all projections (never negative)
   * @throws UnsupportedOperationException if the implementation does not support counting
   */
  default long countPending() {
    throw new UnsupportedOperationException(
        getClass().getName()
            + " does not support countPending() — override it to enable the projection dead-letter"
            + " depth gauge (streamrune.projections.dead_letter_backlog).");
  }
}
