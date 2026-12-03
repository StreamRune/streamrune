package org.streamrune.postgres;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.concurrent.Callable;
import java.util.function.BooleanSupplier;
import javax.sql.DataSource;
import org.postgresql.core.BaseConnection;
import org.postgresql.core.TransactionState;

/** Test data sources and connections that differ from the real ones in one call. */
final class Borrowing {

  /** How a connection is borrowed. */
  @FunctionalInterface
  interface Borrow {
    Connection from(DataSource real) throws SQLException;
  }

  private Borrowing() {}

  /** {@code real}, whose {@code getConnection()} is {@code borrow}. */
  static DataSource through(DataSource real, Borrow borrow) {
    return (DataSource)
        Proxy.newProxyInstance(
            Borrowing.class.getClassLoader(),
            new Class<?>[] {DataSource.class},
            (_, method, args) ->
                "getConnection".equals(method.getName()) && args == null
                    ? borrow.from(real)
                    : invoke(real, method, args));
  }

  /** As {@link #through}, for the appends only: an append's NOTIFY gets a real connection. */
  static DataSource forAppends(DataSource real, Borrow borrow) {
    return through(
        real,
        source ->
            AppendNotifier.THREAD_NAME.equals(Thread.currentThread().getName())
                ? source.getConnection()
                : borrow.from(source));
  }

  /** {@code real}, which stays open when it is closed: a connection a pool takes back as it is. */
  static Connection keptOpen(Connection real) {
    return (Connection)
        Proxy.newProxyInstance(
            Borrowing.class.getClassLoader(),
            new Class<?>[] {Connection.class},
            (_, method, args) ->
                "close".equals(method.getName()) ? null : invoke(real, method, args));
  }

  /**
   * A connection that is fetched at its first statement, on that statement's thread: until then
   * {@code setAutoCommit} is remembered, and {@code commit}, {@code rollback} and {@code close} do
   * nothing.
   */
  static Connection lazy(Callable<Connection> fetch) {
    Connection[] target = new Connection[1];
    boolean[] autoCommit = {true};
    return (Connection)
        Proxy.newProxyInstance(
            Borrowing.class.getClassLoader(),
            new Class<?>[] {Connection.class},
            (_, method, args) -> {
              if (target[0] == null) {
                switch (method.getName()) {
                  case "setAutoCommit" -> {
                    autoCommit[0] = (boolean) args[0];
                    return null;
                  }
                  case "getAutoCommit" -> {
                    return autoCommit[0];
                  }
                  case "commit", "rollback", "close" -> {
                    return null;
                  }
                  default -> {
                    target[0] = fetch.call();
                    target[0].setAutoCommit(autoCommit[0]);
                  }
                }
              }
              return invoke(target[0], method, args);
            });
  }

  /** Whether {@code conn} has an open transaction, so that its {@code commit()} commits one. */
  static boolean inTransaction(Connection conn) throws SQLException {
    return conn.unwrap(BaseConnection.class).getTransactionState() != TransactionState.IDLE;
  }

  /** {@code real}, which refuses {@code commit()}, as a pool's in a JTA transaction does. */
  static Connection refusingCommit(Connection real) {
    return (Connection)
        Proxy.newProxyInstance(
            Borrowing.class.getClassLoader(),
            new Class<?>[] {Connection.class},
            (_, method, args) -> {
              if ("commit".equals(method.getName())) {
                throw new SQLException("Attempting to commit while taking part in a transaction");
              }
              return invoke(real, method, args);
            });
  }

  /** {@code real}; {@code closed} runs once it was closed. */
  static Connection onClose(Connection real, Runnable closed) {
    return (Connection)
        Proxy.newProxyInstance(
            Borrowing.class.getClassLoader(),
            new Class<?>[] {Connection.class},
            (_, method, args) -> {
              Object result = invoke(real, method, args);
              if ("close".equals(method.getName())) {
                closed.run();
              }
              return result;
            });
  }

  /** {@code real}, whose {@code rollback()} fails, not sent, whenever {@code refused} says so. */
  static Connection refusingRollback(Connection real, BooleanSupplier refused) {
    return (Connection)
        Proxy.newProxyInstance(
            Borrowing.class.getClassLoader(),
            new Class<?>[] {Connection.class},
            (_, method, args) -> {
              if ("rollback".equals(method.getName()) && refused.getAsBoolean()) {
                throw new SQLException("injected rollback failure");
              }
              return invoke(real, method, args);
            });
  }

  /** {@code real}; neither it nor its statements can be unwrapped. */
  static Connection refusingUnwrap(Connection real) {
    return refusingUnwrap(Connection.class, real);
  }

  private static <T> T refusingUnwrap(Class<T> type, Object real) {
    return type.cast(
        Proxy.newProxyInstance(
            Borrowing.class.getClassLoader(),
            new Class<?>[] {type},
            (_, method, args) ->
                switch (method.getName()) {
                  case "unwrap" -> throw new SQLException("nothing to unwrap here");
                  case "isWrapperFor" -> false;
                  default -> {
                    Object result = invoke(real, method, args);
                    yield result instanceof Statement || result instanceof Connection
                        ? refusingUnwrap(method.getReturnType(), result)
                        : result;
                  }
                }));
  }

  private static Object invoke(Object target, Method method, Object[] args) throws Throwable {
    try {
      return method.invoke(target, args);
    } catch (InvocationTargetException e) {
      throw e.getCause();
    }
  }
}
