package org.streamrune.core;

/**
 * Thrown when an event store operation — appending events, loading aggregates, saving snapshots —
 * fails for infrastructure reasons such as connection errors, serialization failures, or schema
 * problems. The shipped stores of every other port (outbox, saga, dead-letter, audit, checkpoint,
 * command inbox, read-model repository) report their own failures with it by the same rule.
 *
 * <p><b>What a store wraps.</b> An operation of a store runs in three parts, and where a failure
 * arises decides how it is reported:
 *
 * <ol>
 *   <li><b>Before any I/O</b>, the store checks its arguments and its state. A refusal there is an
 *       {@link IllegalArgumentException}, a {@link NullPointerException} or an {@link
 *       IllegalStateException}, never wrapped: the caller's input or call is wrong.
 *   <li><b>The storage</b>: borrowing a connection, the statements, binding a value, decoding a
 *       stored value into objects, and the commit. A failure there is an {@code
 *       EventStoreException} with the original as its cause, and:
 *       <ul>
 *         <li>a failure of the borrow, a statement or the commit carries an {@link
 *             java.sql.SQLException} in its cause chain, also when the application's {@code
 *             DataSource} failed with an unchecked exception (the store converts it at the borrow).
 *             The callers of the framework read that chain as a failure a retry may heal, except
 *             that a saga's forward command reads an {@link IllegalArgumentException} anywhere in
 *             the chain as permanent;
 *         <li>a stored value that cannot be decoded (a corrupt row) is a plain {@code
 *             EventStoreException} whose direct cause is the decode failure, with no {@link
 *             java.sql.SQLException} in the chain: retrying does not heal it.
 *       </ul>
 *   <li><b>The store's own code</b> between storage calls. A {@link RuntimeException} raised there
 *       is a bug and passes unchanged, as does an unchecked failure of a statement on an
 *       instrumented or proxied connection: only the borrow converts unchecked failures. The one
 *       exception is an {@link UnsupportedOperationException} raised in an operation a runner
 *       probes for a capability (the outbox and saga counts and the outbox blockage sample on both
 *       backends, and on SQLite every write and the dead-letter counts and lookups), whether by the
 *       driver, a connection wrapper or the store's own work: it is reported as an {@code
 *       EventStoreException} with it as the cause, because a runner reads a bare one as "this store
 *       does not implement it" and would switch the feature off for the process.
 * </ol>
 *
 * <p>An exception of a callback the caller supplied passes unchanged: a projection updater's, an
 * outbox event mapper's. An after-commit action that throws is logged and never fails the committed
 * batch. A store never reports an {@link Error} raised on its caller's thread as a store failure,
 * and never swallows one before a commit. Two places handle an {@link Error} that is not the
 * caller's: the group-commit hand-off reports a batcher thread's {@link Error} to each waiting
 * caller as an {@code EventStoreException} caused by an {@link java.sql.SQLException}, and the
 * signals after a commit isolate one, so that a committed write never fails. A method's own
 * {@code @throws} names any translation particular to it: a SQLite write from inside the thread's
 * own projection batch, for one, is an {@link IllegalStateException} with no {@link
 * java.sql.SQLException} in its chain, a misuse no retry heals.
 *
 * <p>{@link StoreBusyException} is the one subtype that reports a condition of the storage: a lock
 * or a permit the operation needed was not granted in time; it keeps its {@link
 * java.sql.SQLException} cause. The other subtypes report a stored event this reader cannot read
 * ({@link EventDeserializationException}, {@link UnknownEventTypeException}, {@link
 * EventSchemaAheadException}), {@link UnregisteredEventClassException} a class with no name to be
 * stored under, and {@link ReadModelSerializationException} a read model the mapper cannot write.
 *
 * <p>Deliberately <b>not</b> the supertype of {@link OptimisticLockException} or {@link
 * LockException}: a version conflict is an expected, retryable concurrency-control signal (the
 * command bus retries it automatically), not a store failure, and lock acquisition is a separate
 * concern. Callers wrapping store operations must catch those types explicitly — {@code catch
 * (EventStoreException e)} alone does not see them. The other typed failures a store raises stand
 * outside it too: {@link org.streamrune.core.projection.ProjectionCommitFencedException} (an {@link
 * OptimisticLockException}), {@link
 * org.streamrune.core.projection.ProjectionCheckpointSaveException} (a batch was applied and its
 * checkpoint could not be saved), {@link org.streamrune.core.saga.SagaStateSerializationException},
 * {@link org.streamrune.core.outbox.OutboxOrderingViolationException} (an {@link
 * IllegalArgumentException}), and a crypto backend's {@link
 * org.streamrune.core.crypto.CryptoOperationException}.
 */
public class EventStoreException extends RuntimeException {

  /**
   * Creates an exception with the given message.
   *
   * @param message the detail message
   */
  public EventStoreException(String message) {
    super(message);
  }

  /**
   * Creates an exception with the given message and cause.
   *
   * @param message the detail message
   * @param cause the cause of the failure
   */
  public EventStoreException(String message, Throwable cause) {
    super(message, cause);
  }
}
