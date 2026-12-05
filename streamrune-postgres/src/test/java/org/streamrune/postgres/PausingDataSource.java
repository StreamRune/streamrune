package org.streamrune.postgres;

import java.io.PrintWriter;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.logging.Logger;
import javax.sql.DataSource;

/**
 * Test-only {@link DataSource} wrapper that stops a transaction at a chosen statement, or makes an
 * append that committed look failed to its caller.
 *
 * <ul>
 *   <li>{@link #pauseBefore(String)}: the first {@code prepareStatement} on any of the wrapper's
 *       connections whose SQL starts with the prefix parks its calling thread before the driver
 *       sees the statement, until {@link Pause#release()}. The transaction's backend is then
 *       <em>idle in transaction</em>, holding everything its earlier statements took.
 *   <li>{@link #pauseBeforeCommit()}: the next {@code commit()} of a transaction that executed a
 *       statement, on any of the wrapper's connections, parks its calling thread before the driver
 *       sends it, until {@link Pause#release()}; the transaction's backend is then idle in
 *       transaction, holding what its statements took.
 *   <li>{@link #loseTheAnswerOfTheNextAppend()}: the next statement whose text ends with its own
 *       {@code COMMIT} is executed — the transaction commits — and then throws a {@link
 *       SQLException} with SQLState {@code 08006}, as a connection lost while the server's answer
 *       was on the wire looks to the caller.
 * </ul>
 *
 * <p>Only the connection is wrapped, and the statement whose answer is lost: the other statements
 * are the driver's own, so {@code isWrapperFor(PgStatement.class)} holds for them, and {@code
 * unwrap}/{@code isWrapperFor} on the connection answer for the driver's connection.
 */
final class PausingDataSource implements DataSource {

  /** A pause armed by {@link #pauseBefore(String)}. */
  static final class Pause {
    private final String sqlPrefix;
    private final CountDownLatch paused = new CountDownLatch(1);
    private final CountDownLatch released = new CountDownLatch(1);

    private Pause(String sqlPrefix) {
      this.sqlPrefix = sqlPrefix;
    }

    /** Waits until a thread is parked at the statement. */
    void awaitPaused() throws InterruptedException {
      if (!paused.await(30, TimeUnit.SECONDS)) {
        throw new AssertionError("no statement starting with '" + sqlPrefix + "' was prepared");
      }
    }

    /** Lets the parked thread prepare its statement. */
    void release() {
      released.countDown();
    }

    private void park() {
      paused.countDown();
      try {
        if (!released.await(60, TimeUnit.SECONDS)) {
          throw new IllegalStateException("a paused statement was never released");
        }
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new IllegalStateException("interrupted while paused", e);
      }
    }
  }

  private final DataSource delegate;
  private final AtomicReference<Pause> armedPause = new AtomicReference<>();
  private final AtomicBoolean answerLost = new AtomicBoolean();
  private final AtomicReference<Pause> armedCommitPause = new AtomicReference<>();

  PausingDataSource(DataSource delegate) {
    this.delegate = delegate;
  }

  /** Arms a one-shot pause before the first statement whose SQL starts with {@code sqlPrefix}. */
  Pause pauseBefore(String sqlPrefix) {
    Pause pause = new Pause(sqlPrefix);
    armedPause.set(pause);
    return pause;
  }

  /** Arms a one-shot pause before the next commit of any of the wrapper's connections. */
  Pause pauseBeforeCommit() {
    Pause pause = new Pause("COMMIT");
    armedCommitPause.set(pause);
    return pause;
  }

  /** Arms a one-shot failure of the next append once the server has committed it. */
  void loseTheAnswerOfTheNextAppend() {
    answerLost.set(true);
  }

  @Override
  public Connection getConnection() throws SQLException {
    return wrap(delegate.getConnection());
  }

  @Override
  public Connection getConnection(String username, String password) throws SQLException {
    return wrap(delegate.getConnection(username, password));
  }

  private Connection wrap(Connection connection) {
    return (Connection)
        Proxy.newProxyInstance(
            Connection.class.getClassLoader(),
            new Class<?>[] {Connection.class},
            new Handler(connection));
  }

  private final class Handler implements InvocationHandler {
    private final Connection connection;

    Handler(Connection connection) {
      this.connection = connection;
    }

    @Override
    public Object invoke(Object proxy, Method method, Object[] args) throws Throwable {
      String name = method.getName();
      if ("prepareStatement".equals(name) && args != null && args[0] instanceof String sql) {
        Pause pause = armedPause.get();
        if (pause != null
            && sql.startsWith(pause.sqlPrefix)
            && armedPause.compareAndSet(pause, null)) {
          pause.park();
        }
        if (sql.endsWith("COMMIT") && answerLost.compareAndSet(true, false)) {
          return answerLost((PreparedStatement) call(method, args));
        }
      }
      if ("unwrap".equals(name) || "isWrapperFor".equals(name)) {
        return call(method, args);
      }
      if ("commit".equals(name)) {
        if (!Borrowing.inTransaction(connection)) {
          // Nothing was executed: the driver sends nothing.
          return call(method, args);
        }
        Pause commitPause = armedCommitPause.getAndSet(null);
        if (commitPause != null) {
          commitPause.park();
        }
      }
      return call(method, args);
    }

    private Object call(Method method, Object[] args) throws Throwable {
      return PausingDataSource.call(connection, method, args);
    }
  }

  /** {@code statement}, whose {@code execute()} fails after the driver's returned. */
  private static PreparedStatement answerLost(PreparedStatement statement) {
    return (PreparedStatement)
        Proxy.newProxyInstance(
            PreparedStatement.class.getClassLoader(),
            new Class<?>[] {PreparedStatement.class},
            (proxy, method, args) -> {
              Object result = call(statement, method, args);
              if ("execute".equals(method.getName())) {
                throw new SQLException(
                    "the connection was lost while the server's answer was on the wire", "08006");
              }
              return result;
            });
  }

  private static Object call(Object target, Method method, Object[] args) throws Throwable {
    try {
      return method.invoke(target, args);
    } catch (InvocationTargetException e) {
      throw e.getCause();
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
  public Logger getParentLogger() {
    return Logger.getLogger(Logger.GLOBAL_LOGGER_NAME);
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
