package org.streamrune.core.backend;

import java.util.Locale;

/**
 * How an event store sends its appends to the database. The mode changes the latency of an append
 * and how many appends one commit serves, not the outcome of an append: each one is stored or
 * refused exactly as in the other mode. The integrations read it from {@code
 * streamrune.event-store.append-mode}; the PostgreSQL event store runs both modes, and the SQLite
 * backend refuses {@link #GROUP_COMMIT} at start, since SQLite has one writer.
 */
public enum AppendMode {

  /**
   * Each append is its own transaction on a connection of its own; the store bounds how many are in
   * the database at a time. The default.
   */
  SINGLE_FLIGHT,

  /**
   * One thread of the event store commits the appends that queued while its previous batch ran as
   * one transaction, so one commit, and one flush of the write-ahead log, serves them all. Each
   * append is decided on its own. When the outcome of a batch is unknown, as after a lost
   * connection, it is unknown for every append of the batch: a keyed append repeated with its key
   * is answered from the recorded result, an append without a key carries the risk of a
   * single-flight append whose outcome is unknown, for every append of the batch at once. It pays
   * off where the commit's flush is slow and many appends arrive together; an application that
   * needs exactly once sends its commands with idempotency keys in either mode.
   */
  GROUP_COMMIT;

  /**
   * The mode a configuration value names: {@code single-flight} or {@code group-commit}, in any
   * case.
   *
   * @param value the configured value
   * @return the mode it names
   * @throws IllegalArgumentException if {@code value} names neither mode, also when it is {@code
   *     null}; the message names both values
   */
  public static AppendMode parse(String value) {
    return switch (value == null ? "" : value.toLowerCase(Locale.ROOT)) {
      case "single-flight" -> SINGLE_FLIGHT;
      case "group-commit" -> GROUP_COMMIT;
      default ->
          throw new IllegalArgumentException(
              "The append mode must be single-flight or group-commit; got: "
                  + (value == null ? "null" : "'" + value + "'"));
    };
  }
}
