package org.streamrune.postgres;

import java.sql.SQLException;
import org.postgresql.util.PSQLException;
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

  /** {@code out_of_memory}: raised by the server, or by the driver while it reads a result. */
  private static final String OUT_OF_MEMORY = "53200";

  /**
   * Whether {@code e}, thrown by a text that ends with its own {@code COMMIT}, leaves it open
   * whether that {@code COMMIT} ran: a failure without SQLSTATE, as when a result is missing, or
   * one that carries, itself or in a link of its {@code getCause()} and {@code getNextException()}
   * chains (as {@link PostgresAppendFailures} reads them), a lost connection (class {@code 08}), a
   * transaction or a session the server ended ({@code 25P04}, {@code 57P01}-{@code 57P03}), or an
   * out of memory ({@code 53200}) the server did not report. The driver raises that one itself when
   * it runs out of memory while it reads a result, and reads on to the end of the text first, so
   * the {@code COMMIT} may have run. The whole chains are read, as for the refusals that end or
   * retry a batch, so that a wrapped loss is never taken for a refusal. Any other server error
   * leaves the session alive and proves that nothing was committed.
   */
  static boolean outcomeUnknown(SQLException e) {
    return e.getSQLState() == null
        || PostgresAppendFailures.anyLink(e, PostgresConnectionFailures::unknownState);
  }

  private static boolean unknownState(SQLException link) {
    String state = link.getSQLState();
    if (state == null) {
      return false;
    }
    return state.startsWith("08")
        || state.equals("25P04")
        || state.equals("57P01")
        || state.equals("57P02")
        || state.equals("57P03")
        || (state.equals(OUT_OF_MEMORY)
            && !(link instanceof PSQLException driver && driver.getServerErrorMessage() != null));
  }
}
