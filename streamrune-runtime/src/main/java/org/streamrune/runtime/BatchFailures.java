package org.streamrune.runtime;

import java.net.SocketException;
import java.net.UnknownHostException;
import java.net.http.HttpConnectTimeoutException;
import java.sql.SQLException;
import org.streamrune.core.DatabaseOutage;
import org.streamrune.core.crypto.CryptoMappingException;
import org.streamrune.core.crypto.CryptoOperationException;
import org.streamrune.core.projection.ProjectionErrorClass;

/**
 * The failures in a row of one projection batch, and whether {@code SKIP} and {@code DLQ} try it
 * again.
 *
 * <p>A failure is of one of three kinds. One the classifier calls {@code POISON} gives the batch up
 * at once. An outage, which says that the database or the key store serves nobody, is retried for
 * as long as it lasts and counts towards no bound: giving the batch up would leave a hole in the
 * read model for a reason that has nothing to do with its events. Any other transient failure is
 * retried up to the runner's bound, because the projection itself may cause it on every try: a
 * statement that never ends within its timeout, a lock the batch holds against itself, a table that
 * does not exist.
 *
 * @param inARow all failures of the batch since it last went through
 * @param outages those of them that were an outage
 * @param lastIsOutage whether the last of them was one
 */
record BatchFailures(int inARow, int outages, boolean lastIsOutage) {

  static final BatchFailures NONE = new BatchFailures(0, 0, false);

  private static final int MAX_DEPTH = 50;

  /** These failures and {@code failure} after them. */
  BatchFailures and(Throwable failure) {
    boolean outage = isOutage(failure);
    return new BatchFailures(inARow + 1, outage ? outages + 1 : outages, outage);
  }

  /**
   * Whether the batch is tried again after the last of these failures instead of given up.
   *
   * @param lastClass what the classifier calls the last failure
   * @param bound the failures in a row, outages not counted, after which a batch is given up
   */
  boolean isRetried(ProjectionErrorClass lastClass, int bound) {
    return lastClass == ProjectionErrorClass.TRANSIENT
        && (lastIsOutage || inARow - outages < bound);
  }

  /** For the WARN of a retry. */
  String describe(int bound) {
    return outages == 0
        ? "attempt " + inARow + "/" + bound
        : "attempt %d, %d of them in an outage and not counted, %d/%d"
            .formatted(inARow, outages, inARow - outages, bound);
  }

  /**
   * Whether {@code failure} or one of its causes says that the database or the key store serves
   * nobody. A failure of the network is evidence only below a failure of the key store: one that
   * the projection's own call meets speaks for one destination, and the next batch may need
   * another.
   */
  static boolean isOutage(Throwable failure) {
    Throwable cause = failure;
    boolean keyStore = false;
    for (int depth = 0; cause != null && depth < MAX_DEPTH; depth++, cause = cause.getCause()) {
      if ((cause instanceof SQLException sql && DatabaseOutage.isOutage(sql))
          || (keyStore && isUnreachable(cause))) {
        return true;
      }
      keyStore |=
          cause instanceof CryptoOperationException && !(cause instanceof CryptoMappingException);
    }
    return false;
  }

  /** A refused, unreachable or reset connection, or a host nobody knows; not a slow answer. */
  private static boolean isUnreachable(Throwable cause) {
    return cause instanceof SocketException
        || cause instanceof UnknownHostException
        || cause instanceof HttpConnectTimeoutException;
  }
}
