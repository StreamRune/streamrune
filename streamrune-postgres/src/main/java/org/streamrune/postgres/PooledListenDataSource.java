package org.streamrune.postgres;

import com.zaxxer.hikari.HikariDataSource;
import java.io.PrintWriter;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.util.Objects;
import java.util.logging.Logger;
import javax.sql.DataSource;

/**
 * The {@link ListenDataSource} {@link PostgresNotificationSubscription#createListenDataSource}
 * returns, and the one {@link PostgresAppendSignal} listens on: every call goes to the pool behind
 * it, and {@link #unwrap} hands that pool out. {@link #close()} closes the pool: a HikariCP pool,
 * or any other pool that is {@link AutoCloseable}.
 */
final class PooledListenDataSource implements ListenDataSource {

  private static final org.slf4j.Logger log =
      org.slf4j.LoggerFactory.getLogger(PooledListenDataSource.class);

  private final DataSource pool;

  PooledListenDataSource(DataSource pool) {
    this.pool = Objects.requireNonNull(pool, "pool is required");
  }

  @Override
  public Connection getConnection() throws SQLException {
    return pool.getConnection();
  }

  @Override
  public Connection getConnection(String username, String password) throws SQLException {
    return pool.getConnection(username, password);
  }

  @Override
  public PrintWriter getLogWriter() throws SQLException {
    return pool.getLogWriter();
  }

  @Override
  public void setLogWriter(PrintWriter out) throws SQLException {
    pool.setLogWriter(out);
  }

  @Override
  public void setLoginTimeout(int seconds) throws SQLException {
    pool.setLoginTimeout(seconds);
  }

  @Override
  public int getLoginTimeout() throws SQLException {
    return pool.getLoginTimeout();
  }

  @Override
  public Logger getParentLogger() throws SQLFeatureNotSupportedException {
    return pool.getParentLogger();
  }

  @Override
  public <T> T unwrap(Class<T> iface) throws SQLException {
    if (iface.isInstance(this)) {
      return iface.cast(this);
    }
    if (iface.isInstance(pool)) {
      return iface.cast(pool);
    }
    return pool.unwrap(iface);
  }

  @Override
  public boolean isWrapperFor(Class<?> iface) throws SQLException {
    return iface.isInstance(this) || iface.isInstance(pool) || pool.isWrapperFor(iface);
  }

  @Override
  public void close() {
    if (pool instanceof HikariDataSource hikari) {
      hikari.close();
    } else if (pool instanceof AutoCloseable closeable) {
      try {
        closeable.close();
      } catch (Exception e) {
        log.warn("Could not close the LISTEN pool", e);
      }
    }
  }

  @Override
  public String toString() {
    return "ListenDataSource["
        + (pool instanceof HikariDataSource hikari
            ? hikari.getPoolName()
            : pool.getClass().getName())
        + "]";
  }
}
