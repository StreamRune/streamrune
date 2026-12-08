package org.streamrune.runtime.jdbc;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Objects;
import javax.sql.DataSource;
import org.streamrune.core.Internal;

/**
 * The one way a JDBC store borrows a connection from the application's {@link DataSource}.
 *
 * <p>The application wires the data source, and it may be a routing, lazy, transaction-aware or
 * container proxy whose {@link DataSource#getConnection()} fails with an unchecked exception (no
 * target bound, a context being torn down) instead of an {@link SQLException}. Either is a failure
 * of the storage, not of the store's code, so the borrow reports both as an {@link SQLException}:
 * the store wraps it as it wraps any failed statement, and the classifiers of a failure read it as
 * a condition of the storage that a retry may heal. One exception is the classifier of a saga's
 * forward command: an {@link IllegalArgumentException} anywhere in the chain is permanent evidence
 * for it, so a data source that fails with one, or with one as a cause, still compensates the
 * command.
 *
 * @hidden
 */
@Internal
public final class Connections {

  private Connections() {}

  /**
   * Borrows a connection from {@code dataSource}; the caller closes it. An {@link SQLException} of
   * the borrow propagates unchanged; any other {@link Exception} (a {@link RuntimeException}, or a
   * checked exception the data source lets out undeclared) becomes an {@link SQLException} with it
   * as the cause (no SQLState), and so does a {@code null} connection; an {@link Error} propagates
   * unchanged.
   *
   * @param dataSource the data source to borrow from
   * @return the borrowed connection
   * @throws NullPointerException if {@code dataSource} is {@code null}, before the borrow
   * @throws SQLException if the borrow fails
   */
  public static Connection borrow(DataSource dataSource) throws SQLException {
    Objects.requireNonNull(dataSource, "dataSource is required");
    Connection conn;
    try {
      conn = dataSource.getConnection();
    } catch (SQLException e) {
      throw e;
    } catch (Exception e) {
      // A RuntimeException, or a checked exception a data source or a driver wrapper lets out
      // undeclared (a sneaky throw, a Kotlin data source).
      throw new SQLException(
          "Borrowing a connection from the DataSource failed with " + e.getClass().getName(), e);
    }
    if (conn == null) {
      throw new SQLException("Borrowing a connection from the DataSource returned null");
    }
    return conn;
  }
}
