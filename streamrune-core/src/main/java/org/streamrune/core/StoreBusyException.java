package org.streamrune.core;

/**
 * A store refused an operation because a lock or a permit it needed was not granted in time.
 * Nothing was stored, and the same operation can succeed later, once the holder lets go: for
 * example a SQLite write whose write lock was not granted within {@code busy_timeout}, or a
 * PostgreSQL append that gave up its wait for an append permit, its batch, its idempotency key or
 * its saga's fence lock at its deadline.
 *
 * <p>It keeps the {@link java.sql.SQLException} that reports the refusal as its cause, so every
 * classifier of a failure reads it as a condition of the storage that a retry may heal, as it reads
 * a plain {@link EventStoreException} with such a cause: the command bus counts it toward its
 * circuit breaker, a projection retries it, and a saga's forward command is tried again at the next
 * delivery instead of being compensated.
 *
 * <p>It is the one subtype of {@link EventStoreException} that reports a condition of the storage;
 * the others report a stored event this reader cannot read ({@link EventDeserializationException},
 * {@link UnknownEventTypeException}, {@link EventSchemaAheadException}). A backend may still report
 * some busy conditions as a plain {@link EventStoreException}, so a caller that retries busy
 * failures also retries the plain type.
 */
public class StoreBusyException extends EventStoreException {

  /**
   * Creates the refusal.
   *
   * @param message what the store refused and why, for the operator
   * @param cause the failure that reports the refusal, an {@link java.sql.SQLException} for the
   *     shipped stores
   */
  public StoreBusyException(String message, Throwable cause) {
    super(message, cause);
  }
}
