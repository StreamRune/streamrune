package org.streamrune.postgres;

import java.io.PrintWriter;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.util.Objects;
import java.util.logging.Logger;
import javax.sql.DataSource;

/**
 * The application's {@code DataSource} as {@link PostgresAppendSignal} lends it to its listener
 * when no pool of its own can be opened from its settings: every call goes to it, and it is not a
 * {@code HikariDataSource} or a {@link ListenDataSource}, so {@link PgNotificationListener} draws
 * its connection from it as it is and never closes it.
 */
final class BorrowedDataSource implements DataSource {

  private final DataSource application;

  BorrowedDataSource(DataSource application) {
    this.application = Objects.requireNonNull(application, "application is required");
  }

  @Override
  public Connection getConnection() throws SQLException {
    return application.getConnection();
  }

  @Override
  public Connection getConnection(String username, String password) throws SQLException {
    return application.getConnection(username, password);
  }

  @Override
  public PrintWriter getLogWriter() throws SQLException {
    return application.getLogWriter();
  }

  @Override
  public void setLogWriter(PrintWriter out) throws SQLException {
    application.setLogWriter(out);
  }

  @Override
  public void setLoginTimeout(int seconds) throws SQLException {
    application.setLoginTimeout(seconds);
  }

  @Override
  public int getLoginTimeout() throws SQLException {
    return application.getLoginTimeout();
  }

  @Override
  public Logger getParentLogger() throws SQLFeatureNotSupportedException {
    return application.getParentLogger();
  }

  @Override
  public <T> T unwrap(Class<T> iface) throws SQLException {
    return application.unwrap(iface);
  }

  @Override
  public boolean isWrapperFor(Class<?> iface) throws SQLException {
    return application.isWrapperFor(iface);
  }

  @Override
  public String toString() {
    return "BorrowedDataSource[" + application + "]";
  }
}
