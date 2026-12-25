package org.streamrune.core.projection;

import java.util.Optional;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.ProjectionName;

/**
 * Tracks the last processed global offset for each projection.
 *
 * <p><b>Single-writer requirement.</b> At most one runner should process a given {@code
 * projectionName} at a time. Deployments running multiple instances of the same projection
 * coordinate via {@link org.streamrune.core.subscription.SubscriptionLeadership single-active-
 * consumer leadership} (leader election); the offset guard below is the defense-in-depth backstop
 * for the unavoidable failover window.
 *
 * <p><b>Ordering.</b> Runners save the offset only <em>after</em> the batch has been processed
 * (save-after-process). A crash between processing and saving causes the batch to be redelivered —
 * the at-least-once contract that {@link Projection} implementations must tolerate via idempotence.
 * Offsets passed to {@link #saveOffset} are expected to be monotonically increasing per projection
 * name. The PostgreSQL/JDBC implementations <b>do</b> reject regressions via a monotonic guard: a
 * save that would move the offset backward (or sideways) is a silent no-op (0 rows updated, no
 * exception), so a stale replica racing after a failover cannot regress the checkpoint.
 *
 * <p><b>Reset caveat.</b> Because the guard blocks regressions, an intentional offset
 * <em>reset</em> or rebuild (e.g. replaying a projection from 0 after a read-model schema change)
 * must <b>not</b> go through {@link #saveOffset} — use {@link #reset} (or the equivalent direct
 * {@code UPDATE ... SET last_offset = 0} by an operator), never a save. Reset the offset store the
 * projection actually reads: its checkpoint target's ({@link CheckpointTarget#checkpoints()}). A
 * projection routed to a read-model store keeps its checkpoint in that store ({@link
 * ReadModelStore#checkpoints()}, e.g. {@code readmodel_checkpoint} in the store's database); only
 * one on the event store's subscription checkpoint keeps it in the event store's offset store
 * ({@code subscription_checkpoint}). Resetting another store's row rewinds nothing the projection
 * reads. A runner that holds the registration resets the right one itself ({@code
 * ProjectionRunner#reset}, {@code MultiProjectionRunner#reset}).
 *
 * <p><b>Shared namespace.</b> The offset table is keyed by a plain string. Subscriptions that
 * checkpoint their delivery position in the same table pass a {@link ProjectionName} wrapping their
 * subscription name — the SQL column is unchanged; only the Java type at the call site is
 * strengthened.
 */
public interface OffsetStore {

  /**
   * Returns the last processed global offset for the given projection.
   *
   * <p>Note: {@link GlobalOffset#initial()} (offset 0) doubles as the "nothing stored yet"
   * sentinel; a projection that has genuinely processed up to offset 0 is indistinguishable from
   * one that never ran. This is safe because global offsets assigned by the event store start at 1.
   *
   * @param projectionName unique name of the projection
   * @return the last offset, or {@link GlobalOffset#initial()} if no offset has been stored
   */
  GlobalOffset getLastOffset(ProjectionName projectionName);

  /**
   * Saves the last processed global offset for the given projection. The PostgreSQL/JDBC
   * implementations apply a monotonic guard: a save that would move the offset backward or sideways
   * is a silent no-op. Use the rebuild/reset path — not this method — to intentionally rewind a
   * checkpoint (see class contract).
   *
   * @param projectionName unique name of the projection
   * @param offset the global offset to save
   */
  void saveOffset(ProjectionName projectionName, GlobalOffset offset);

  /**
   * Rewinds the projection's checkpoint to {@link GlobalOffset#initial()} (offset 0), the rebuild
   * path referenced in the class contract. Unlike {@link #saveOffset}, this <b>bypasses the
   * monotonic guard</b>: the whole point of a reset is to move the offset backward so the next run
   * replays from the beginning, which the guard would otherwise reject as a regression.
   *
   * <p>Default implementation throws {@link UnsupportedOperationException}. A default that
   * delegates to {@code saveOffset(name, GlobalOffset.initial())} would be harmless for unguarded
   * stores, but for a guarded implementation (PostgreSQL/JDBC/guarded in-memory) that delegation is
   * silently rejected by the very guard {@code saveOffset} applies (0 rows updated, no exception,
   * per the class contract), so a projection rebuild would appear to succeed while never actually
   * rewinding. This mirrors the repo's default-method policy of failing loudly, never silently (see
   * {@code DeadLetterQueue}'s default-method policy). Implementations <b>must override</b> this
   * with a direct unguarded write (see {@code PostgresOffsetStore}). An unguarded store (whose
   * {@code saveOffset} has no monotonic guard to begin with) may override this with the one-line
   * {@code saveOffset(projectionName, GlobalOffset.initial())} delegation explicitly — that is a
   * visible, deliberate choice, unlike inheriting a silent default.
   *
   * <p>A store that records starts ({@link #beginAt}) records offset {@code 0} as the start: the
   * replay begins at the first event, and a later {@link #beginAt} changes nothing. To make a name
   * one that has never begun, {@link #discard} it.
   *
   * @param projectionName unique name of the projection to reset
   * @throws UnsupportedOperationException if not overridden
   */
  default void reset(ProjectionName projectionName) {
    throw new UnsupportedOperationException(
        "reset() is not implemented by this OffsetStore. If saveOffset(...) applies a monotonic"
            + " guard (as PostgreSQL/JDBC/guarded in-memory implementations do per the class"
            + " contract), delegating to saveOffset would silently no-op the rewind instead of"
            + " actually resetting the checkpoint — a projection rebuild would appear to succeed"
            + " while never rewinding. Override reset() with a direct unguarded write (see"
            + " PostgresOffsetStore), or — if this store has no guard — override it to explicitly"
            + " delegate to saveOffset(projectionName, GlobalOffset.initial()).");
  }

  /**
   * Records {@code start} as the offset the projection begins after, and as its checkpoint, if the
   * name has never begun: no start is recorded for it and its checkpoint is absent or at offset
   * {@code 0}. Otherwise nothing changes. The next event delivered after {@code true} is the first
   * one above {@code start}.
   *
   * <p>The check and the write are one atomic step. When several instances call this at once, one
   * of them gets {@code true} and its {@code start} stands; the others get {@code false} and read
   * the checkpoint that stands with {@link #getLastOffset}. A recorded start of {@code 0} counts as
   * a start: a projection that began on an empty store does not begin again.
   *
   * <p>A later {@link #saveOffset} moves the checkpoint and leaves the start. The stored fencing
   * epoch is not touched.
   *
   * <p>Default implementation throws {@link UnsupportedOperationException}: a store that cannot
   * record a start must not answer as if it had. A store that wraps another one forwards this
   * method, {@link #startOffset} and {@link #discard}, or it hides that the wrapped store records
   * starts.
   *
   * @param projectionName unique name of the projection
   * @param start the offset to begin after; {@link GlobalOffset#initial()} begins at the first
   *     event. An offset above the event store's highest one is the caller's error, which this
   *     method does not check: the projection would skip the events up to it, and the startup
   *     schema validation refuses such a checkpoint
   * @return {@code true} if this call recorded the start, {@code false} if the name had begun
   *     before
   * @throws UnsupportedOperationException if not overridden
   */
  default boolean beginAt(ProjectionName projectionName, GlobalOffset start) {
    throw new UnsupportedOperationException(
        "beginAt() is not implemented by this OffsetStore, so it cannot record where a projection"
            + " begins. Implement beginAt(), startOffset() and discard(), or, if this store wraps"
            + " another one, forward them to it.");
  }

  /**
   * The offset recorded as the projection's start, by {@link #beginAt} or as {@code 0} by {@link
   * #reset}.
   *
   * <p>Empty when no start is recorded: the name has never begun, or its checkpoint was written by
   * {@link #saveOffset} or a batch commit alone. The default implementation is always empty: a
   * store that records no start has none to report. So an empty answer does not tell whether the
   * store records starts; only the {@link UnsupportedOperationException} of {@link #beginAt} does.
   *
   * @param projectionName unique name of the projection
   * @return the recorded start, or empty if none is recorded
   */
  default Optional<GlobalOffset> startOffset(ProjectionName projectionName) {
    return Optional.empty();
  }

  /**
   * Deletes the projection's checkpoint, its recorded start and its fencing epoch, so the name is
   * one that has never begun: {@link #getLastOffset} answers {@link GlobalOffset#initial()} and the
   * next {@link #beginAt} records a start. A name without a checkpoint is left as it is. The
   * projection's read models and its dead letters stay.
   *
   * <p>Call it only while the projection is stopped on every instance. A running one keeps its
   * position in the store alone, so its next read starts at the first event, and without the stored
   * epoch a superseded leader's commit is not refused.
   *
   * <p>Default implementation throws {@link UnsupportedOperationException}.
   *
   * @param projectionName unique name of the projection to discard
   * @throws UnsupportedOperationException if not overridden
   */
  default void discard(ProjectionName projectionName) {
    throw new UnsupportedOperationException(
        "discard() is not implemented by this OffsetStore, so the projection's checkpoint was not"
            + " deleted. Implement beginAt(), startOffset() and discard(), or, if this store wraps"
            + " another one, forward them to it.");
  }

  /**
   * The name of the event store's subscription checkpoint, {@value}: the {@link
   * CheckpointTarget#name()} of {@link #subscriptionCheckpoint()}.
   */
  String SUBSCRIPTION_CHECKPOINT = "subscription_checkpoint";

  /**
   * This store as the event store's subscription checkpoint: the pair an event-store backend uses
   * for event listeners and for at-least-once projections that are routed to no read-model store.
   *
   * <p>The default pairs this store with {@link AtomicBatchProcessor#nonAtomicAtLeastOnce()}, which
   * saves each batch's checkpoint into this store after the batch; it does not fence the
   * checkpoint, so routing refuses it under real leadership. A store that can fence its checkpoint
   * overrides this with a processor that commits where this store reads.
   *
   * <p>Meaningful only on the offset store that holds the event store's subscription checkpoint (or
   * a test double standing in for it). A read-model store's checkpoints are never it, and should
   * override this to refuse, as {@code PostgresReadModelCheckpoints} does: that store's pair is
   * {@link ReadModelStore#checkpointTarget()}.
   *
   * @return the pair, named {@value #SUBSCRIPTION_CHECKPOINT}
   */
  default CheckpointTarget subscriptionCheckpoint() {
    return new CheckpointTarget(
        SUBSCRIPTION_CHECKPOINT, this, AtomicBatchProcessor.nonAtomicAtLeastOnce());
  }
}
