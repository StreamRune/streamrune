package org.streamrune.postgres;

import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import org.streamrune.runtime.jdbc.Causes;

/**
 * A bound on how long the statements of a transaction wait for a lock: {@code lock_timeout}, set
 * for the transaction only, so it works behind a transaction-pooling PgBouncer and leaves nothing
 * on the connection. The server enforces it, so a wait also ends when its client is gone. It bounds
 * waiting, never work: a statement that holds its locks runs as long as it needs.
 *
 * <p>A stricter {@code lock_timeout} of the session, the role or the database is kept. A wait that
 * outlasts the bound fails with SQLState {@code 55P03} ({@code lock_not_available}).
 */
final class LockWait {

  /**
   * The bound on a wait for a projection's checkpoint row, and on a write that waits for the batch
   * it was called from. Below the default lease TTL (15 s), so a leader that waits reports it
   * within its first lease.
   */
  static final Duration DEFAULT = Duration.ofSeconds(10);

  private static final String LOCK_NOT_AVAILABLE = "55P03";
  private static final String QUERY_CANCELED = "57014";
  private static final String TRANSACTION_TIMEOUT = "25P04";

  // The CTE is materialized, so own_bound is read before set_config replaces it.
  private static final String SET_BOUND =
      "WITH own AS MATERIALIZED (SELECT current_setting('lock_timeout') AS own_bound)"
          + " SELECT own_bound, set_config('lock_timeout',"
          + " CASE WHEN own_bound::interval = interval '0' OR own_bound::interval > ?::interval"
          + " THEN ? ELSE own_bound END, true) FROM own";

  /** The expression that sets {@code lock_timeout} back to {@link Bound#own()}. */
  static final String RESTORE = "set_config('lock_timeout', ?, true)";

  private final String limit;

  /**
   * @param limit the longest wait, at least one millisecond
   */
  LockWait(Duration limit) {
    if (limit == null || limit.toMillis() < 1L) {
      throw new IllegalArgumentException("limit must be at least 1ms");
    }
    this.limit = limit.toMillis() + "ms";
  }

  /**
   * The {@code lock_timeout} of a transaction, as PostgreSQL prints it.
   *
   * @param own the value the transaction had before {@link #begin}
   * @param inForce the value it has since
   */
  record Bound(String own, String inForce) {}

  /**
   * Bounds the lock waits of the rest of {@code transaction}.
   *
   * @param transaction an open transaction, or a connection with autocommit off that begins one
   */
  Bound begin(Connection transaction) throws SQLException {
    try (var ps = transaction.prepareStatement(SET_BOUND)) {
      ps.setString(1, limit);
      ps.setString(2, limit);
      try (var rs = ps.executeQuery()) {
        rs.next();
        return new Bound(rs.getString(1), rs.getString(2));
      }
    }
  }

  /** Whether {@code failure} reports a lock wait that outlasted its bound. */
  static boolean ranOut(Throwable failure) {
    SQLException sql = Causes.find(failure, SQLException.class);
    return sql != null && LOCK_NOT_AVAILABLE.equals(sql.getSQLState());
  }

  /**
   * Whether the server ended {@code failure}'s statement by the bound, by canceling it, as a {@code
   * statement_timeout} below the bound does, or with its session, as a {@code transaction_timeout}
   * below the bound does (PostgreSQL 17 and later). For a statement that does nothing but wait: one
   * that works can be canceled for its work.
   */
  static boolean endedByServer(SQLException failure) {
    return ranOut(failure)
        || QUERY_CANCELED.equals(failure.getSQLState())
        || TRANSACTION_TIMEOUT.equals(failure.getSQLState());
  }
}
