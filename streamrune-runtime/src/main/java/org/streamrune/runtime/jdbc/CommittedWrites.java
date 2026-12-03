package org.streamrune.runtime.jdbc;

import org.slf4j.Logger;
import org.streamrune.core.Internal;

/**
 * The rule both backends' stores follow once a write's COMMIT returned: the write succeeded, and
 * the call returns the work's own result.
 *
 * <p>A store write ends with cleanup after its COMMIT: closing the connection (which gives a pooled
 * connection back to its pool) and, where the store switched autocommit off, restoring it. Once the
 * COMMIT returned (or, on a connection in autocommit, once the work's last statement returned), the
 * write is durable, and a {@link java.sql.SQLException} or {@link RuntimeException} from that
 * cleanup changes nothing the caller can act on. Reporting it as a failure would make the caller
 * act on a write that is in the database: a dead-lettered range replayed a second time, an outbox
 * entry published again, a stale compare-and-set reported as a storage failure instead of as the
 * stale view it is. So the store logs it at WARN through {@link #cleanupFailed} and returns. A
 * failing close usually says something about the pool or the network, which is why it is logged. A
 * cleanup that fails after the work or its COMMIT failed goes through {@link
 * #cleanupFailedOnFailure}.
 *
 * <p>What stays a failure: anything before the COMMIT (rolled back), the COMMIT itself (its outcome
 * is unknown, and the caller's rerun resolves it), and an {@link Error} from the cleanup, which
 * propagates.
 *
 * <p><b>Helper rules.</b> It touches no connection: each backend's transaction shell runs the
 * cleanup and hands its failure here. It logs through the store's {@link Logger}, so the WARN keeps
 * the store's category.
 *
 * @hidden
 */
@Internal
public final class CommittedWrites {

  /** What the cleanup after a COMMIT is, named in the WARN. */
  public enum Cleanup {
    /** Closing the connection, which gives a pooled connection back to its pool. */
    CLOSE("closing its connection"),
    /** Restoring the connection's autocommit flag after the COMMIT. */
    AUTOCOMMIT_RESTORE("restoring its connection's autoCommit");

    private final String shown;

    Cleanup(String shown) {
      this.shown = shown;
    }
  }

  private CommittedWrites() {}

  /**
   * Logs at WARN that {@code cleanup} failed after the COMMIT of {@code transaction} returned; the
   * caller then returns the write's result.
   *
   * @param log the store's logger
   * @param transaction what the write is (a constant, never an id)
   * @param cleanup the cleanup that failed
   * @param failure its failure
   */
  public static void cleanupFailed(
      Logger log, String transaction, Cleanup cleanup, Exception failure) {
    log.warn(
        "The {} transaction committed, then {} failed; its result is returned: {}",
        transaction,
        cleanup.shown,
        failure.toString());
  }

  /**
   * Logs at WARN that closing the connection failed after {@code transaction} returned a result
   * without a commit and was rolled back (a keyed append whose key another command claimed, or that
   * was refused a lock and is sent again); the caller then goes on with that result.
   *
   * @param log the store's logger
   * @param transaction what the write is (a constant, never an id)
   * @param failure the failure of the close
   */
  public static void closeFailedAfterRollback(Logger log, String transaction, Exception failure) {
    log.warn(
        "The {} transaction stored nothing and was rolled back, then closing its connection failed;"
            + " the operation goes on: {}",
        transaction,
        failure.toString());
  }

  /**
   * Decides what a cleanup failure does when the work or its COMMIT failed first: {@code inFlight}
   * stays the failure thrown, with {@code cleanupFailure} added to it as suppressed, except in two
   * cases. The same throwable thrown twice (the JVM throws one preallocated {@link
   * OutOfMemoryError} from both places) stays itself and nothing is added, because suppressing a
   * throwable on itself throws an {@link IllegalArgumentException} that would replace it. An {@link
   * Error} from the cleanup is never demoted under a failure that is not an {@code Error}: it is
   * thrown, with {@code inFlight} added to it as suppressed.
   *
   * @param inFlight the failure of the work or of its COMMIT
   * @param cleanupFailure the failure of the cleanup that followed it
   * @throws Error {@code cleanupFailure}, when it is an {@code Error} and {@code inFlight} is not
   */
  public static void cleanupFailedOnFailure(Throwable inFlight, Throwable cleanupFailure) {
    if (cleanupFailure == inFlight) {
      return;
    }
    if (cleanupFailure instanceof Error error && !(inFlight instanceof Error)) {
      error.addSuppressed(inFlight);
      throw error;
    }
    inFlight.addSuppressed(cleanupFailure);
  }
}
