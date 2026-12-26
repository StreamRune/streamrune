package org.streamrune.core.projection;

/**
 * Defines how a projection runner handles a failed batch.
 *
 * <ul>
 *   <li>{@link #HALT} — retry the batch from the checkpoint, and stop the runner when it keeps
 *       failing.
 *   <li>{@link #SKIP} — log the failure, move the checkpoint past the batch and continue.
 *   <li>{@link #DLQ} — record the failed range in the dead-letter store, move the checkpoint past
 *       it and continue.
 * </ul>
 *
 * <p>{@code SKIP} and {@code DLQ} give a batch up at once only when its failure is {@link
 * ProjectionErrorClass#POISON}. A {@link ProjectionErrorClass#TRANSIENT} failure, as the runner's
 * {@link ProjectionErrorClassifier} decides, is retried from the checkpoint with capped exponential
 * backoff, and the batch is given up when it has failed 50 times in a row, after up to about 45
 * minutes of waiting. The projection processes nothing else meanwhile. The count is kept in memory
 * for the batch at the checkpoint: a restart, or a new leader, starts it again. When one process
 * loses the lease and gets it back, a scheduled runner goes on with the count it had, and a
 * continuous runner starts it again. A failure that says that the database or the key store serves
 * nobody, such as a lost connection to it, is not counted: the batch is retried for as long as that
 * lasts. {@link ProjectionErrorClassifier#DEFAULT} retries a deadlock, a serialization failure or a
 * lock timeout; a row the database refuses (a violated constraint, a value too long) and an
 * exception of the projection's own logic give the batch up at once.
 */
public enum ProjectionErrorStrategy {

  /**
   * Retry the failed batch from the checkpoint with backoff, and stop the projection runner with an
   * error once the same batch has failed a bounded number of consecutive times. An outage of the
   * database counts too.
   */
  HALT,

  /**
   * Move the checkpoint past the failed batch and continue; the range is recorded nowhere but in a
   * WARN, and {@code streamrune.projections.skipped} counts the batch. A transient failure is
   * retried from the checkpoint first, as under {@link #DLQ}.
   *
   * <p>Under {@link ProjectionDeliveryMode#TRANSACTIONAL_LOCAL} and {@link
   * ProjectionDeliveryMode#EXTERNAL_EFFECT} the failed batch's writes roll back, so the whole batch
   * is missing from the read model. Under {@link ProjectionDeliveryMode#AT_LEAST_ONCE_IDEMPOTENT}
   * the writes the projection made before it threw stand: the skipped batch may be <b>partially
   * applied</b>. Prefer {@link #DLQ} there, which records the range for a replay that an idempotent
   * projection completes.
   */
  SKIP,

  /**
   * Record the failed batch's offset range in the dead-letter store, move the checkpoint past it
   * and continue. A transient failure is retried from the checkpoint first; {@code
   * ProjectionDeadLetterReplayer} applies a recorded range later.
   */
  DLQ
}
