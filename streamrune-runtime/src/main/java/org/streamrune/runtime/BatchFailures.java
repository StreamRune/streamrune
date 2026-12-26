package org.streamrune.runtime;

import java.net.SocketException;
import java.net.UnknownHostException;
import java.net.http.HttpConnectTimeoutException;
import java.sql.SQLException;
import java.sql.SQLRecoverableException;
import java.sql.SQLTimeoutException;
import java.sql.SQLTransientConnectionException;
import java.util.Locale;
import java.util.Set;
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

  /**
   * SQLSTATE classes that say the database serves nobody: connection exception, invalid
   * authorization (a refused login), insufficient resources, operator intervention, system error.
   */
  private static final Set<String> OUTAGE_CLASSES = Set.of("08", "28", "53", "57", "58");

  /**
   * Codes of those classes that one statement or transaction can cause by itself, every time it
   * runs: {@code out_of_memory} (also more locks than the server has room for), {@code
   * configuration_limit_exceeded} and {@code query_canceled} (a statement timeout). {@code
   * protocol_violation} ({@code 08P01}) is not among them: PgBouncer answers it when the server
   * behind it is down, although also for a query above its {@code query_timeout}.
   */
  private static final Set<String> CAUSED_BY_THE_STATEMENT = Set.of("53200", "53400", "57014");

  /** {@code read_only_sql_transaction}: a connection to a primary that became a replica. */
  private static final String READ_ONLY = "25006";

  /**
   * SQLite's {@code NOMEM}, {@code IOERR}, {@code FULL} and {@code CANTOPEN}; the driver reports no
   * SQLSTATE.
   */
  private static final Set<Integer> SQLITE_OUTAGES = Set.of(7, 10, 13, 14);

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
      if ((cause instanceof SQLException sql && isOutage(sql))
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

  private static boolean isOutage(SQLException e) {
    if (e instanceof SQLTransientConnectionException || e instanceof SQLRecoverableException) {
      return true; // a pool that has no connection to give among them
    }
    String state = e.getSQLState();
    if (state != null && !state.isBlank()) {
      return state.equals(READ_ONLY)
          || (state.length() >= 2
              && OUTAGE_CLASSES.contains(state.substring(0, 2))
              && !CAUSED_BY_THE_STATEMENT.contains(state));
    }
    if (e.getErrorCode() != 0) {
      return SQLITE_OUTAGES.contains(e.getErrorCode() & 0xff); // the primary result code
    }
    // Agroal has no exception type of its own for its acquisition timeout.
    return !(e instanceof SQLTimeoutException)
        && e.getMessage() != null
        && e.getMessage().toLowerCase(Locale.ROOT).contains("acquisition timeout");
  }
}
