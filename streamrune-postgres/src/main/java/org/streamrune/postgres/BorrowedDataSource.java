package org.streamrune.postgres;

import java.io.PrintWriter;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.logging.Logger;
import javax.sql.DataSource;
import org.postgresql.PGConnection;
import org.postgresql.ds.PGSimpleDataSource;
import org.postgresql.jdbc.PgConnection;

/**
 * A {@code DataSource} of the application as the {@code LISTEN} side uses it: connections are drawn
 * from it, and nothing about it is changed. HikariCP sets the login timeout of the {@code
 * DataSource} a pool is opened over, and the application's own pool may connect through the same
 * object: {@link #setLoginTimeout} and {@link #setLogWriter} are kept here and never reach it.
 *
 * <p>Used in two places. {@link PostgresAppendSignal} lends the application's {@code DataSource} to
 * its listener as {@link #BorrowedDataSource(DataSource)} when no pool of its own can be opened
 * from its settings: it is not a {@code HikariDataSource} or a {@link ListenDataSource}, so {@link
 * PgNotificationListener} draws its connection from it as it is and never closes it. {@link
 * PostgresNotificationSubscription#createListenPool} opens its pool of one over {@link
 * #underAListenPool} when the application's HikariCP pool is configured over a {@code DataSource}
 * instance or a JNDI name.
 */
final class BorrowedDataSource implements DataSource {

  private static final org.slf4j.Logger log =
      org.slf4j.LoggerFactory.getLogger(BorrowedDataSource.class);

  private final DataSource application;

  /** Whether a pool of one connects through this view, so its connections are the pool's own. */
  private final boolean underAListenPool;

  /** The end of the application name of the sessions; {@code null} leaves their name alone. */
  private final String applicationName;

  private final AtomicBoolean pooledHandleReported = new AtomicBoolean();

  private volatile int loginTimeoutSeconds;
  private volatile PrintWriter logWriter;

  BorrowedDataSource(DataSource application) {
    this(application, false, null);
  }

  private BorrowedDataSource(
      DataSource application, boolean underAListenPool, String applicationName) {
    this.application = Objects.requireNonNull(application, "application is required");
    this.underAListenPool = underAListenPool;
    this.applicationName = applicationName;
  }

  /**
   * The view a {@code LISTEN} pool of one connects through. A driver connection it hands out is new
   * and belongs to that pool, so its session is named {@code applicationName}, after the
   * application name it connected with; and a {@code PGSimpleDataSource} connects through a copy of
   * its settings, with {@code tcpKeepAlive} on when it was configured with its property setters and
   * they left it unset. After {@code setUrl} the copy keeps the instance's own value, off by
   * default: the driver then reports every property with a value, so an unset one cannot be told
   * from one set to {@code false}. A connection that is not the driver's own may be the handle of
   * another pool, which gets it back later: it is used as it is.
   */
  static BorrowedDataSource underAListenPool(DataSource application, String applicationName) {
    return new BorrowedDataSource(application, true, applicationName);
  }

  @Override
  public Connection getConnection() throws SQLException {
    return prepared(source().getConnection());
  }

  @Override
  public Connection getConnection(String username, String password) throws SQLException {
    return prepared(source().getConnection(username, password));
  }

  /**
   * The {@code DataSource} to connect through: the application's, or for the driver's own {@code
   * PGSimpleDataSource} a copy of its settings as they are at this moment. A subclass may connect
   * in a way of its own, so it is never copied.
   */
  private DataSource source() {
    if (!underAListenPool || application.getClass() != PGSimpleDataSource.class) {
      return application;
    }
    var settings = (PGSimpleDataSource) application;
    String url = settings.getUrl();
    var copy = new PGSimpleDataSource();
    copy.setUrl(url);
    copy.setUser(settings.getUser());
    copy.setPassword(settings.getPassword());
    if (PostgresNotificationSubscription.urlParameter(url, "tcpKeepAlive") == null) {
      copy.setTcpKeepAlive(true);
    }
    return copy;
  }

  private Connection prepared(Connection connection) {
    if (!underAListenPool || connection == null) {
      return connection;
    }
    // The exact class: the handle of a pool may implement PGConnection as well.
    if (connection.getClass() != PgConnection.class) {
      if (pooledHandleReported.compareAndSet(false, true)) {
        log.warn(
            "The LISTEN connection comes from a {}, whose connections are not the PostgreSQL"
                + " driver's own: its session keeps the name that DataSource gives it, and when"
                + " that DataSource is a pool, LISTEN holds one of its connections for as long as"
                + " it listens. Size such a pool one connection larger.",
            application.getClass().getName());
      }
      return connection;
    }
    if (applicationName != null) {
      try {
        connection.setClientInfo(
            "ApplicationName",
            PostgresNotificationSubscription.listenApplicationName(
                ((PGConnection) connection).getParameterStatus("application_name"),
                applicationName));
      } catch (SQLException unnamed) {
        // The name only tells sessions apart in pg_stat_activity; a broken connection fails the
        // LISTEN that follows.
        log.debug("Could not name the LISTEN session {}", applicationName, unnamed);
      }
    }
    return connection;
  }

  @Override
  public PrintWriter getLogWriter() {
    return logWriter;
  }

  /** Kept here: the application's {@code DataSource} keeps its own log writer. */
  @Override
  public void setLogWriter(PrintWriter out) {
    logWriter = out;
  }

  /** Kept here: the application's {@code DataSource} keeps its own login timeout. */
  @Override
  public void setLoginTimeout(int seconds) {
    loginTimeoutSeconds = seconds;
  }

  @Override
  public int getLoginTimeout() {
    return loginTimeoutSeconds;
  }

  @Override
  public Logger getParentLogger() throws SQLFeatureNotSupportedException {
    return application.getParentLogger();
  }

  @Override
  public <T> T unwrap(Class<T> iface) throws SQLException {
    return iface.isInstance(application) ? iface.cast(application) : application.unwrap(iface);
  }

  @Override
  public boolean isWrapperFor(Class<?> iface) throws SQLException {
    return iface.isInstance(application) || application.isWrapperFor(iface);
  }

  @Override
  public String toString() {
    return "BorrowedDataSource[" + application + "]";
  }
}
