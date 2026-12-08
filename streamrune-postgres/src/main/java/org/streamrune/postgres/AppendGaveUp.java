package org.streamrune.postgres;

import java.sql.SQLTimeoutException;
import org.streamrune.core.EventStoreException;
import org.streamrune.core.StoreBusyException;

/**
 * The exceptions of an append that gave up a wait, for a permit or for a lock another transaction
 * holds. The append stored nothing.
 *
 * <p>Their cause is an {@link SQLTimeoutException} with the SQLState of a statement that ran into
 * its bound ({@code 57014}), because that is what happened to the append as a whole: it ran out of
 * its time, or was cancelled, for a reason that lies with the database's load and not with the
 * command. Every classifier of a failure reads it like the cancelled statement of an append that
 * waited inside the database. A saga's forward command is tried again at the next delivery and its
 * flow is not undone. It is no connection failure.
 *
 * <p>An append whose deadline passed is a {@link StoreBusyException}: a permit or a lock it needed
 * was not granted in time. An interrupted one is a plain {@link EventStoreException}.
 */
final class AppendGaveUp {

  private static final String QUERY_CANCELED = "57014";

  private AppendGaveUp() {}

  /**
   * The deadline passed: a {@link StoreBusyException}.
   *
   * @param shownStream the stream, already sanitized for a message
   * @param waitingFor what the append waited for
   */
  static StoreBusyException expired(
      AppendDeadline deadline, String shownStream, String waitingFor) {
    String message =
        "Append to stream '"
            + shownStream
            + "' gave up after "
            + deadline.millis()
            + " ms waiting for "
            + waitingFor;
    return new StoreBusyException(message, new SQLTimeoutException(message, QUERY_CANCELED));
  }

  /**
   * The thread was interrupted; the caller keeps or restores its interrupt status.
   *
   * @param interrupt the interrupt, the cause of the cause
   */
  static EventStoreException interrupted(
      InterruptedException interrupt, String shownStream, String waitingFor) {
    String message =
        "Append to stream '" + shownStream + "' was interrupted waiting for " + waitingFor;
    return new EventStoreException(
        message, new SQLTimeoutException(message, QUERY_CANCELED, interrupt));
  }
}
