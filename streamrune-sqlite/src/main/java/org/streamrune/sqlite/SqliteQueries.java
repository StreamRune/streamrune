package org.streamrune.sqlite;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import javax.sql.DataSource;
import org.streamrune.core.EventStoreException;
import org.streamrune.runtime.jdbc.Connections;
import org.streamrune.runtime.jdbc.StoredValues;

/**
 * The read scaffolding the SQLite stores share: open a connection, bind the parameters, run the
 * query, map the rows. A failure of the borrow or a statement, and a stored value the row mapping
 * cannot decode ({@link StoredValues#decode}), is an {@link EventStoreException} that carries the
 * caller's message; any other unchecked exception, of a binder for one, propagates unchanged. Each
 * call runs on its own pooled connection, outside any write transaction.
 *
 * <p>An {@link UnsupportedOperationException} the driver raises is reported as a store failure too:
 * the runners read one from a store's counting or lookup read as "this store cannot answer" and
 * switch a gauge or a lookup off for the process.
 */
final class SqliteQueries {

  private SqliteQueries() {}

  /** Binds a statement's parameters. */
  @FunctionalInterface
  interface Binder {
    void bind(PreparedStatement ps) throws SQLException;
  }

  /** Maps the current row of a result set. */
  @FunctionalInterface
  interface RowReader<T> {
    T read(ResultSet rs) throws SQLException;
  }

  /** The binder of a statement without parameters. */
  static final Binder NO_PARAMETERS = ps -> {};

  /**
   * Every row {@code sql} finds, mapped by {@code reader}, in result order.
   *
   * @return an unmodifiable list
   * @throws EventStoreException with {@code failureMessage} when the query fails or a row does not
   *     decode
   */
  static <T> List<T> list(
      DataSource dataSource,
      RowReader<T> reader,
      String sql,
      String failureMessage,
      Binder binder) {
    try (Connection conn = Connections.borrow(dataSource);
        PreparedStatement ps = conn.prepareStatement(sql)) {
      binder.bind(ps);
      List<T> rows = new ArrayList<>();
      try (ResultSet rs = ps.executeQuery()) {
        while (rs.next()) {
          rows.add(StoredValues.decode(failureMessage, () -> reader.read(rs)));
        }
      }
      return List.copyOf(rows);
    } catch (SQLException | UnsupportedOperationException e) {
      throw new EventStoreException(failureMessage, e);
    }
  }

  /**
   * The first column of the first row {@code sql} finds, as a {@code long}: a {@code count(*)}.
   *
   * @return that value, or 0 when the query finds no row
   * @throws EventStoreException with {@code failureMessage} when the query fails
   */
  static long count(DataSource dataSource, String sql, String failureMessage, Binder binder) {
    try (Connection conn = Connections.borrow(dataSource);
        PreparedStatement ps = conn.prepareStatement(sql)) {
      binder.bind(ps);
      try (ResultSet rs = ps.executeQuery()) {
        return rs.next() ? rs.getLong(1) : 0L;
      }
    } catch (SQLException | UnsupportedOperationException e) {
      throw new EventStoreException(failureMessage, e);
    }
  }
}
