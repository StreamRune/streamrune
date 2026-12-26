package org.streamrune.core;

import java.sql.SQLException;
import java.sql.SQLNonTransientConnectionException;
import java.sql.SQLRecoverableException;
import java.sql.SQLTimeoutException;
import java.sql.SQLTransientConnectionException;
import java.util.Locale;
import java.util.Set;

/**
 * The one list of what JDBC reports when a database serves nobody: it is down, cannot be reached,
 * refuses logins, has no connection or disk space left, or its pool has no connection to give.
 *
 * <p>Three places ask it. {@code SKIP} and {@code DLQ} projections retry such a failure without a
 * limit, the dead-letter retry runner counts no attempt for it, and a page of saga steps starts no
 * further step. Each adds to the list what only its own question needs.
 *
 * @hidden
 */
@Internal
public final class DatabaseOutage {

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

  private DatabaseOutage() {}

  /**
   * Whether {@code failure} itself says that the database serves nobody; its causes are not read.
   *
   * @param failure one link of a cause chain
   * @return {@code true} for an outage
   */
  public static boolean isOutage(SQLException failure) {
    if (failure instanceof SQLTransientConnectionException
        || failure instanceof SQLNonTransientConnectionException
        || failure instanceof SQLRecoverableException) {
      return true; // a pool that has no connection to give among them
    }
    String state = failure.getSQLState();
    if (state != null && !state.isBlank()) {
      return state.equals(READ_ONLY)
          || (state.length() >= 2
              && OUTAGE_CLASSES.contains(state.substring(0, 2))
              && !CAUSED_BY_THE_STATEMENT.contains(state));
    }
    if (failure.getErrorCode() != 0) {
      return SQLITE_OUTAGES.contains(failure.getErrorCode() & 0xff); // the primary result code
    }
    return isAcquisitionTimeout(failure);
  }

  /**
   * Whether {@code failure} is the acquisition timeout of Agroal, the pool of Quarkus, which has no
   * exception type, SQLSTATE or error code of its own for it.
   *
   * @param failure one link of a cause chain
   * @return {@code true} for a pool that had no connection to give in time
   */
  static boolean isAcquisitionTimeout(SQLException failure) {
    return !(failure instanceof SQLTimeoutException)
        && failure.getSQLState() == null
        && failure.getErrorCode() == 0
        && failure.getMessage() != null
        && failure.getMessage().toLowerCase(Locale.ROOT).contains("acquisition timeout");
  }

  /**
   * Whether {@code failure} or one of its causes is an {@linkplain #isOutage(SQLException) outage}.
   *
   * @param failure the failure as it was thrown; may be {@code null}
   * @return {@code true} for an outage
   */
  public static boolean isOutageAnywhere(Throwable failure) {
    Throwable c = failure;
    for (int depth = 0;
        c != null && depth < ConnectionFailureClassifier.MAX_CAUSE_DEPTH;
        depth++, c = c.getCause()) {
      if (c instanceof SQLException sql && isOutage(sql)) {
        return true;
      }
    }
    return false;
  }
}
