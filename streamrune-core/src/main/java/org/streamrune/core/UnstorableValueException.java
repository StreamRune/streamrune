package org.streamrune.core;

/**
 * An event store refused a value of an append or a snapshot save because a backend could not store
 * it, or the store could not read it back: a string holding U+0000, a number PostgreSQL's {@code
 * numeric} cannot hold, a value longer or nested deeper than the store's {@code ObjectMapper}
 * reads. Every shipped store applies the same rules, on PostgreSQL, on SQLite and in memory, and
 * refuses before anything is written: no event, no claimed key, no outbox entry, no audit row and
 * no subject key.
 *
 * <p>It is an {@link IllegalArgumentException}: the caller's input is wrong and stays wrong, so the
 * command bus neither dead-letters the command nor counts it toward the circuit breaker (see {@link
 * CommandFailureClassification}), and an endpoint maps it to a {@code 400}. The message names the
 * place of the value in the JSON (a JSON Pointer such as {@code /customer/name}) and the rule it
 * breaks, never the value itself.
 */
public class UnstorableValueException extends IllegalArgumentException {

  /**
   * Creates the exception.
   *
   * @param message what was refused and why, without the value
   */
  public UnstorableValueException(String message) {
    super(message);
  }
}
