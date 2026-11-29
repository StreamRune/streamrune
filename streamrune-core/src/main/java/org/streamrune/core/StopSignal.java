package org.streamrune.core;

/**
 * Asks a batched store operation to stop between batches. The retention deletes take one ({@link
 * CommandInbox#deleteProcessedBefore}, {@link DeadLetterQueue#deleteOlderThan}, {@link
 * org.streamrune.core.outbox.OutboxStore#deleteDelivered}, {@link
 * org.streamrune.core.outbox.OutboxStore#deleteSkipped}, {@link
 * org.streamrune.core.saga.SagaDeadLetterStore#deleteOlderThan}): a purge of a large backlog runs
 * many batches, and the caller that started it, a retention sweeper, may be closed while it runs.
 *
 * <p>An operation that takes a signal deletes in bounded batches, each committed on its own (the
 * stores the framework ships delete up to 1000 rows per batch). It consults {@link
 * #stopRequested()} before every batch, the first one included. Once it answers {@code true}, no
 * further batch starts and the operation returns the number of rows the batches already committed
 * deleted. A batch in flight is never split: it commits whole or not at all, so a stopped purge
 * leaves only whole committed batches deleted, and the next call continues with the rows that
 * remain.
 *
 * <p>The signal is polled, not pushed, so it works whatever the store does with the thread's
 * interrupt flag: a connection pool that catches an interrupt while it waits for a connection, and
 * clears the flag, does not hide a stop the signal reports. The retention sweepers pass a signal
 * that turns {@code true} once {@code close()} releases their sweep thread; a caller that never
 * stops passes {@link #NEVER}.
 *
 * <p>An implementation must be cheap and must not throw: it is called once per batch, on the thread
 * running the operation.
 */
@FunctionalInterface
public interface StopSignal {

  /** A signal that never asks to stop: the operation runs until no eligible row remains. */
  StopSignal NEVER = () -> false;

  /**
   * Whether the operation should stop before its next batch.
   *
   * @return {@code true} to start no further batch
   */
  boolean stopRequested();
}
