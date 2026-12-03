package org.streamrune.postgres;

import java.io.PrintWriter;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.sql.CallableStatement;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.logging.Logger;
import javax.sql.DataSource;
import org.postgresql.jdbc.PgStatement;

/**
 * A recording decorator over a real {@link DataSource}: every connection it hands out, and every
 * statement those connections create, is a {@link Proxy} that delegates to the real object and
 * appends what the store did to one transcript, in order, across connections.
 *
 * <p>The event vocabulary ({@code n} is the 1-based number of the connection, in the order they
 * were opened):
 *
 * <ul>
 *   <li>{@code open #n} — {@code getConnection} returned;
 *   <li>{@code #n autoCommit=<true|false>} — {@code setAutoCommit} (reading the mode is not
 *       recorded);
 *   <li>{@code #n prepare <sql>} — {@code prepareStatement} or {@code prepareCall};
 *   <li>{@code #n execute <sql>} — a statement ran SQL text handed to it ({@code execute}, {@code
 *       executeQuery}, {@code executeUpdate} or {@code executeLargeUpdate} with a SQL argument, the
 *       {@code createStatement()} path); a prepared statement's own execution is not recorded, its
 *       {@code prepare} event carries the SQL;
 *   <li>{@code #n fetchSize=<k>} and {@code #n queryTimeout=<seconds>} — the statement setters;
 *   <li>{@code #n queryTimeout=driver} — the statement was unwrapped to {@link PgStatement}, the
 *       way {@code StatementTimeout.applyTo} does before setting its millisecond timeout on the
 *       real statement (which still applies);
 *   <li>{@code #n commit}, {@code #n rollback}, {@code #n rollback to savepoint} — recorded before
 *       the real call, so a failing commit or rollback still leaves its event. A prepared text that
 *       ends with {@code COMMIT} (an {@link AppendFlight}) commits by itself and has no such event;
 *   <li>{@code #n close}.
 * </ul>
 *
 * <p>A connection the {@link AppendNotifier}'s thread borrows is handed out unrecorded: its NOTIFY
 * has no fixed place among the events of the threads a test drives.
 *
 * <p>Three fault and race hooks: {@link #beforePrepare} runs caller code on the real connection
 * right before a matching statement is prepared (a text that ends with {@code COMMIT}: is executed,
 * after the {@code commit()} in front of it), {@link #loseNextConnectionAfterCommit} closes the
 * real connection once its commit returned, and {@link #failNextCloseAfterCommit} makes a committed
 * connection's close fail after the real close. A commit is a {@code commit()} of an open
 * transaction, or the execution of a text that ends with {@code COMMIT}: a {@code commit()} before
 * any statement was executed is recorded and commits nothing.
 *
 * <p>Thread-safe: the transcript and the counters are guarded by this object.
 */
final class RecordingDataSource implements DataSource {

  /** Caller code a {@link #beforePrepare} hook runs. */
  @FunctionalInterface
  interface SqlHook {
    void run(Connection sameConnection) throws SQLException;
  }

  private record PendingHook(String sqlPrefix, SqlHook hook) {}

  private static final Set<String> SQL_EXECUTES =
      Set.of("execute", "executeQuery", "executeUpdate", "executeLargeUpdate");

  private final DataSource delegate;
  private final List<String> events = new ArrayList<>();
  private final List<PendingHook> hooks = new ArrayList<>();
  private int numbered;
  private int open;

  /** What the next close of a connection that committed throws; {@code null} for nothing. */
  private Throwable closeFailureAfterCommit;

  /** What the next close of any connection throws; {@code null} for nothing. */
  private Throwable closeFailure;

  /** What the next {@code setAutoCommit(true)} after a commit throws; {@code null} for nothing. */
  private Throwable restoreFailureAfterCommit;

  /** Whether the next commit closes the real connection once it returned. */
  private boolean loseNextConnectionAfterCommit;

  /** Whether the next commit throws once the real commit returned. */
  private boolean failNextCommitAfterItCommitted;

  RecordingDataSource(DataSource delegate) {
    if (delegate == null) {
      throw new IllegalArgumentException("delegate is required");
    }
    this.delegate = delegate;
  }

  /** Every event so far, in order, across connections. */
  synchronized List<String> transcript() {
    return List.copyOf(events);
  }

  /** The SQL of the {@code prepare} and {@code execute} events only, in order. */
  synchronized List<String> sql() {
    List<String> sql = new ArrayList<>();
    for (String event : events) {
      int space = event.indexOf(' ');
      if (event.startsWith("#") && space > 0) {
        String rest = event.substring(space + 1);
        if (rest.startsWith("prepare ")) {
          sql.add(rest.substring("prepare ".length()));
        } else if (rest.startsWith("execute ")) {
          sql.add(rest.substring("execute ".length()));
        }
      }
    }
    return List.copyOf(sql);
  }

  /** The connections opened since construction or the last {@link #clear()}. */
  synchronized int connectionsOpened() {
    return numbered;
  }

  /** The connections opened and not yet closed, at the moment of the call. */
  synchronized int openConnections() {
    return open;
  }

  /**
   * Runs {@code hook} once, on the real (unrecorded) connection the statement belongs to, right
   * before the first statement whose SQL starts with {@code sqlPrefix} is prepared. Every pending
   * hook that matches one statement runs, in registration order. Nothing a hook does is recorded;
   * the {@code prepare} event follows the hooks. The hooks of a text that ends with {@code COMMIT}
   * run right before it is executed, so that the {@code commit()} in front of it does not commit
   * what they did.
   */
  synchronized void beforePrepare(String sqlPrefix, SqlHook hook) {
    if (sqlPrefix == null || hook == null) {
      throw new IllegalArgumentException("sqlPrefix and hook are required");
    }
    hooks.add(new PendingHook(sqlPrefix, hook));
  }

  /**
   * Makes the next {@code close()} of a connection that committed (a {@code commit()} or a text
   * ending with {@code COMMIT} returned normally on it, or a statement ran on it in autocommit)
   * throw {@code SQLException("injected close failure")} after the real close ran and the {@code
   * close} event was recorded. One-shot.
   */
  synchronized void failNextCloseAfterCommit() {
    closeFailureAfterCommit = new SQLException("injected close failure");
  }

  /**
   * Makes the next {@code close()} of any connection, committed or not, throw {@code failure} after
   * the real close ran. One-shot.
   */
  synchronized void failNextClose(Throwable failure) {
    closeFailure = failure;
  }

  /**
   * Makes the next {@code setAutoCommit(true)} on a connection that committed throw {@code failure}
   * after the real call ran (the flag is restored). One-shot.
   */
  synchronized void failNextAutoCommitRestoreAfterCommit(Throwable failure) {
    restoreFailureAfterCommit = failure;
  }

  private synchronized Throwable consumeAnyCloseFailure() {
    Throwable failure = closeFailure;
    closeFailure = null;
    return failure;
  }

  private synchronized Throwable consumeRestoreFailure() {
    Throwable failure = restoreFailureAfterCommit;
    restoreFailureAfterCommit = null;
    return failure;
  }

  /**
   * As {@link #failNextCloseAfterCommit()}, but the close throws {@code failure} (an unchecked
   * exception or an {@link Error}).
   */
  synchronized void failNextCloseAfterCommitWith(Throwable failure) {
    closeFailureAfterCommit = failure;
  }

  /**
   * Makes the next commit commit on the real connection and then throw {@code
   * SQLException("injected commit failure")}: a commit whose outcome the caller cannot know.
   */
  synchronized void failNextCommitAfterItCommitted() {
    failNextCommitAfterItCommitted = true;
  }

  /**
   * Closes the real connection of the next commit, unrecorded: a connection that dies after its
   * commit. It is closed once the {@code commit()} returned, or once the statement that ran a text
   * ending with {@code COMMIT} is closed, its results read. One-shot.
   */
  synchronized void loseNextConnectionAfterCommit() {
    loseNextConnectionAfterCommit = true;
  }

  private synchronized boolean consumeConnectionLoss() {
    boolean lose = loseNextConnectionAfterCommit;
    loseNextConnectionAfterCommit = false;
    return lose;
  }

  /**
   * Forgets the transcript, restarts the connection numbering at {@code #1} and resets {@link
   * #connectionsOpened()}. {@link #openConnections()} keeps counting the connections still open;
   * pending hooks and the close-failure arm are kept.
   */
  synchronized void clear() {
    events.clear();
    numbered = 0;
  }

  private synchronized void record(String event) {
    events.add(event);
  }

  private synchronized int opened() {
    numbered++;
    open++;
    events.add("open #" + numbered);
    return numbered;
  }

  private synchronized void closed(int n) {
    open--;
    events.add("#" + n + " close");
  }

  private synchronized Throwable consumeCloseFailure() {
    Throwable failure = closeFailureAfterCommit;
    closeFailureAfterCommit = null;
    return failure;
  }

  private synchronized boolean consumeCommitFailure() {
    boolean fail = failNextCommitAfterItCommitted;
    failNextCommitAfterItCommitted = false;
    return fail;
  }

  /** Removes and returns every pending hook whose prefix {@code sql} starts with, in order. */
  private synchronized List<SqlHook> takeHooks(String sql) {
    List<SqlHook> matching = new ArrayList<>();
    for (var it = hooks.iterator(); it.hasNext(); ) {
      PendingHook pending = it.next();
      if (sql.startsWith(pending.sqlPrefix())) {
        matching.add(pending.hook());
        it.remove();
      }
    }
    return matching;
  }

  @Override
  public Connection getConnection() throws SQLException {
    if (AppendNotifier.THREAD_NAME.equals(Thread.currentThread().getName())) {
      return delegate.getConnection();
    }
    return wrap(delegate.getConnection());
  }

  @Override
  public Connection getConnection(String username, String password) throws SQLException {
    return wrap(delegate.getConnection(username, password));
  }

  private Connection wrap(Connection real) {
    int n = opened();
    return (Connection)
        Proxy.newProxyInstance(
            RecordingDataSource.class.getClassLoader(),
            new Class<?>[] {Connection.class},
            new ConnectionHandler(real, n));
  }

  private static Object invoke(Object target, Method method, Object[] args) throws Throwable {
    try {
      return method.invoke(target, args);
    } catch (InvocationTargetException e) {
      throw e.getCause();
    }
  }

  /** The connection proxy: records the connection events and wraps the statements it creates. */
  private final class ConnectionHandler implements InvocationHandler {

    private final Connection real;
    private final int n;
    private boolean committed;
    private boolean closed;

    ConnectionHandler(Connection real, int n) {
      this.real = real;
      this.n = n;
    }

    @Override
    public Object invoke(Object proxy, Method method, Object[] args) throws Throwable {
      String name = method.getName();
      switch (name) {
        case "setAutoCommit" -> record("#" + n + " autoCommit=" + args[0]);
        case "commit" -> record("#" + n + " commit");
        case "rollback" ->
            record(
                "#"
                    + n
                    + (args == null || args.length == 0 ? " rollback" : " rollback to savepoint"));
        case "prepareStatement", "prepareCall" -> {
          String sql = (String) args[0];
          if (!sql.endsWith("COMMIT")) {
            runHooks(sql);
          }
          record("#" + n + " prepare " + sql);
        }
        case "close" -> {
          return close();
        }
        case "equals" -> {
          return proxy == args[0];
        }
        case "hashCode" -> {
          return System.identityHashCode(proxy);
        }
        case "toString" -> {
          return "RecordingConnection#" + n + "[" + real + "]";
        }
        default -> {
          // delegated below
        }
      }
      boolean commits = "commit".equals(name) && Borrowing.inTransaction(real);
      Object result = RecordingDataSource.invoke(real, method, args);
      switch (name) {
        case "commit" -> {
          if (!commits) {
            return result;
          }
          committed = true;
          if (consumeConnectionLoss()) {
            real.close();
          }
          if (consumeCommitFailure()) {
            throw new SQLException("injected commit failure");
          }
        }
        case "setAutoCommit" -> {
          Throwable failure =
              committed && Boolean.TRUE.equals(args[0]) ? consumeRestoreFailure() : null;
          if (failure != null) {
            throw failure;
          }
        }
        case "createStatement", "prepareStatement", "prepareCall" -> {
          String sql =
              args != null && args.length > 0 && args[0] instanceof String text ? text : "";
          return wrapStatement((Statement) result, (Connection) proxy, method.getReturnType(), sql);
        }
        default -> {
          // nothing to record
        }
      }
      return result;
    }

    private Object close() throws Throwable {
      if (closed) {
        real.close();
        return null;
      }
      closed = true;
      try {
        real.close();
      } finally {
        closed(n);
      }
      Throwable failure = committed ? consumeCloseFailure() : null;
      if (failure == null) {
        failure = consumeAnyCloseFailure();
      }
      if (failure != null) {
        throw failure;
      }
      return null;
    }

    private void runHooks(String sql) throws SQLException {
      for (SqlHook hook : takeHooks(sql)) {
        hook.run(real);
      }
    }

    private Statement wrapStatement(
        Statement statement, Connection connection, Class<?> type, String sql) {
      Class<?> iface =
          CallableStatement.class.isAssignableFrom(type)
              ? CallableStatement.class
              : PreparedStatement.class.isAssignableFrom(type)
                  ? PreparedStatement.class
                  : Statement.class;
      return (Statement)
          Proxy.newProxyInstance(
              RecordingDataSource.class.getClassLoader(),
              new Class<?>[] {iface},
              new StatementHandler(statement, connection, n, this, sql));
    }
  }

  /** The statement proxy: records the statement settings and the SQL a statement is handed. */
  private final class StatementHandler implements InvocationHandler {

    private final Statement real;
    private final Connection connection;
    private final int n;
    private final ConnectionHandler owner;

    /** The prepared text; empty for a statement that is handed its text. */
    private final String text;

    /** Whether the prepared text ends with {@code COMMIT}. */
    private final boolean commits;

    StatementHandler(
        Statement real, Connection connection, int n, ConnectionHandler owner, String text) {
      this.real = real;
      this.connection = connection;
      this.n = n;
      this.owner = owner;
      this.text = text;
      this.commits = text.endsWith("COMMIT");
    }

    @Override
    public Object invoke(Object proxy, Method method, Object[] args) throws Throwable {
      String name = method.getName();
      boolean hasArgs = args != null && args.length > 0;
      switch (name) {
        case "setFetchSize" -> record("#" + n + " fetchSize=" + args[0]);
        case "setQueryTimeout" -> record("#" + n + " queryTimeout=" + args[0]);
        case "unwrap" -> {
          if (args[0] == PgStatement.class) {
            record("#" + n + " queryTimeout=driver");
          }
        }
        case "getConnection" -> {
          return connection;
        }
        case "equals" -> {
          return proxy == args[0];
        }
        case "hashCode" -> {
          return System.identityHashCode(proxy);
        }
        case "toString" -> {
          return "RecordingStatement#" + n + "[" + real + "]";
        }
        default -> {
          if (hasArgs && SQL_EXECUTES.contains(name) && args[0] instanceof String sql) {
            record("#" + n + " execute " + sql);
          }
        }
      }
      if (commits && "execute".equals(name)) {
        owner.runHooks(text);
      }
      Object result = RecordingDataSource.invoke(real, method, args);
      if (SQL_EXECUTES.contains(name) && inAutoCommit()) {
        // A statement in autocommit is a transaction of its own, committed when it returns.
        owner.committed = true;
      }
      if (commits && "execute".equals(name)) {
        owner.committed = true;
        if (consumeCommitFailure()) {
          throw new SQLException("injected commit failure");
        }
      }
      if (commits && "close".equals(name) && owner.committed && consumeConnectionLoss()) {
        owner.real.close();
      }
      return result;
    }

    private boolean inAutoCommit() {
      try {
        return owner.real.getAutoCommit();
      } catch (SQLException e) {
        return false;
      }
    }
  }

  @Override
  public PrintWriter getLogWriter() throws SQLException {
    return delegate.getLogWriter();
  }

  @Override
  public void setLogWriter(PrintWriter out) throws SQLException {
    delegate.setLogWriter(out);
  }

  @Override
  public void setLoginTimeout(int seconds) throws SQLException {
    delegate.setLoginTimeout(seconds);
  }

  @Override
  public int getLoginTimeout() throws SQLException {
    return delegate.getLoginTimeout();
  }

  @Override
  public Logger getParentLogger() throws SQLFeatureNotSupportedException {
    return delegate.getParentLogger();
  }

  @Override
  public <T> T unwrap(Class<T> iface) throws SQLException {
    if (iface.isInstance(this)) {
      return iface.cast(this);
    }
    return delegate.unwrap(iface);
  }

  @Override
  public boolean isWrapperFor(Class<?> iface) throws SQLException {
    return iface.isInstance(this) || delegate.isWrapperFor(iface);
  }
}
