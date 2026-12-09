package org.streamrune.sqlite;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import java.io.PrintWriter;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.Statement;
import java.util.logging.Logger;
import javax.sql.DataSource;

/** Data sources for the tests: the required connection settings, or one of them changed. */
final class TestDatabases {

  /** The connection settings StreamRune requires, as JDBC URL parameters. */
  static final String REQUIRED_SETTINGS =
      "journal_mode=WAL&synchronous=FULL&foreign_keys=true&busy_timeout=5000"
          + "&transaction_mode=IMMEDIATE&secure_delete=true";

  private TestDatabases() {}

  /** A data source on {@code file} with every required setting. */
  static DataSource dataSource(Path file) {
    return url("jdbc:sqlite:file:" + file + "?" + REQUIRED_SETTINGS);
  }

  /** A data source on {@code file} with the required settings followed by {@code override}. */
  static DataSource dataSource(Path file, String override) {
    return url("jdbc:sqlite:file:" + file + "?" + REQUIRED_SETTINGS + "&" + override);
  }

  /**
   * A HikariCP pool of two connections on {@code file}, the smallest StreamRune supports, with
   * every required setting, whose borrow waits at most ten seconds. A {@link SqliteDatabase} on it
   * holds one connection for its writes once it wrote, so a call that holds the other one while it
   * borrows again waits for itself and fails instead of hanging. The caller closes it.
   */
  static HikariDataSource smallestPool(Path file, String name) {
    HikariConfig config = new HikariConfig();
    config.setJdbcUrl("jdbc:sqlite:file:" + file + "?" + REQUIRED_SETTINGS);
    config.setMaximumPoolSize(2);
    config.setConnectionTimeout(10_000);
    config.setPoolName(name);
    return new HikariDataSource(config);
  }

  /**
   * A writer on {@code dataSource} for the database file {@code file} (canonical), as a closed
   * handle's: each write borrows a connection of its own, waits for the file's write mutex (at most
   * five seconds), runs and returns it. A test that calls a store helper with a data source of its
   * own (a recording, failing or switchable one) writes through it, and sees each write on a
   * connection of its own.
   */
  static SqliteWriter borrowingWriter(DataSource dataSource, Path file) {
    SqliteWriter writer = new SqliteWriter(dataSource, file, 5_000);
    writer.close();
    return writer;
  }

  /**
   * A data source on exactly {@code url}: every connection comes from the driver with the URL
   * alone, as a pool such as HikariCP creates them, so the URL parameters are the connection
   * settings.
   */
  static DataSource url(String url) {
    return withInitSql(url, null);
  }

  /**
   * A data source on exactly {@code url} that runs {@code initSql} on each new connection, as a
   * pool's connection initialization does; {@code null} runs nothing.
   */
  static DataSource withInitSql(String url, String initSql) {
    return new DataSource() {
      @Override
      public Connection getConnection() throws SQLException {
        Connection connection = DriverManager.getConnection(url);
        if (initSql != null) {
          try (Statement statement = connection.createStatement()) {
            statement.execute(initSql);
          }
        }
        return connection;
      }

      @Override
      public Connection getConnection(String user, String password) throws SQLException {
        return getConnection();
      }

      @Override
      public PrintWriter getLogWriter() {
        return null;
      }

      @Override
      public void setLogWriter(PrintWriter out) {}

      @Override
      public void setLoginTimeout(int seconds) {}

      @Override
      public int getLoginTimeout() {
        return 0;
      }

      @Override
      public Logger getParentLogger() throws SQLFeatureNotSupportedException {
        throw new SQLFeatureNotSupportedException();
      }

      @Override
      public <T> T unwrap(Class<T> type) throws SQLException {
        throw new SQLException("not a wrapper");
      }

      @Override
      public boolean isWrapperFor(Class<?> type) {
        return false;
      }

      @Override
      public String toString() {
        return url;
      }
    };
  }
}
