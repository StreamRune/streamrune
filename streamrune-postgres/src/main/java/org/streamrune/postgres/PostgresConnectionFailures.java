package org.streamrune.postgres;

import java.sql.SQLException;
import org.streamrune.core.ConnectionFailureClassifier;

/** What PostgreSQL reports, beyond the generic JDBC rules, when the server is unreachable. */
public final class PostgresConnectionFailures {
  private PostgresConnectionFailures() {}

  /**
   * 57P01 admin shutdown, 57P02 crash shutdown, 57P03 cannot connect now, 53300 too many
   * connections.
   */
  public static final ConnectionFailureClassifier CLASSIFIER =
      ConnectionFailureClassifier.genericAndSqlStates("57P01", "57P02", "57P03", "53300");

  /**
   * Whether {@code e}, thrown by a text that ends with its own {@code COMMIT}, leaves it open
   * whether that {@code COMMIT} ran: a lost connection (class {@code 08}), a transaction or a
   * session the server ended ({@code 25P04}, {@code 57P01}-{@code 57P03}), or a failure without
   * SQLSTATE, as when a result is missing. Any other server error leaves the session alive and
   * proves that nothing was committed.
   */
  static boolean outcomeUnknown(SQLException e) {
    String state = e.getSQLState();
    return state == null
        || state.startsWith("08")
        || state.equals("25P04")
        || state.equals("57P01")
        || state.equals("57P02")
        || state.equals("57P03");
  }
}
