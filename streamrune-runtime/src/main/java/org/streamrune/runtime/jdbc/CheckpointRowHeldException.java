package org.streamrune.runtime.jdbc;

import org.streamrune.core.EventStoreException;
import org.streamrune.core.Internal;

/**
 * A projection's checkpoint row stayed locked by another transaction for longer than a batch or a
 * takeover stamp waits. Nothing ran: no event reached the projection, and the row is as it was.
 *
 * <p>The holder is a batch whose instance stopped answering or lost its connection, or a running
 * dead-letter replay. The events are not at fault, so the runners never hand this to the error
 * strategy, which would skip or dead-letter a healthy batch or halt: they back off, read again from
 * the checkpoint and go on once the row is free, however long that takes.
 *
 * @hidden
 */
@Internal
public final class CheckpointRowHeldException extends EventStoreException {

  /**
   * Creates the exception for a wait on a locked checkpoint row.
   *
   * @param message what waited, for which row and how long
   * @param cause the driver's failure
   */
  public CheckpointRowHeldException(String message, Throwable cause) {
    super(message, cause);
  }
}
