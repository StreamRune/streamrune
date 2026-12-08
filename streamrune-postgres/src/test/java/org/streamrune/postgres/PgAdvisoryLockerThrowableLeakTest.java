package org.streamrune.postgres;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.PrintWriter;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.logging.Logger;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;

/**
 * {@link PgAdvisoryLocker#acquireLock} must release the already-checked-out connection on ANY
 * throwable on the acquire path — not just {@link java.sql.SQLException}. The {@code setAutoCommit}
 * try previously caught only SQLException, so a RuntimeException from a proxying/instrumented pool
 * leaked the pool slot; an Error from the lock-attempt block leaked it too; and the aggregate-id
 * hash was computed after checkout, outside every guard, so a null argument NPE'd with the
 * connection already borrowed.
 *
 * <p>Pure unit test — no PostgreSQL needed. A fake single-connection {@link DataSource} hands out a
 * proxied {@link Connection} that fails from {@code setAutoCommit} and records whether {@code
 * close()} ran.
 */
class PgAdvisoryLockerThrowableLeakTest {

  private enum FailMode {
    RUNTIME_ON_SET_AUTOCOMMIT,
    ERROR_ON_SET_AUTOCOMMIT
  }

  @Test
  void runtimeExceptionFromSetAutoCommit_releasesTheConnection() {
    var closed = new AtomicBoolean(false);
    var locker =
        new PgAdvisoryLocker(
            singleConnectionDataSource(closed, FailMode.RUNTIME_ON_SET_AUTOCOMMIT));

    assertThrows(
        RuntimeException.class,
        () -> locker.acquireLock(TestStreams.stream("victim"), Duration.ofSeconds(5)),
        "a RuntimeException from setAutoCommit must propagate");

    assertTrue(
        closed.get(),
        "a RuntimeException on the acquire path must close the checked-out connection (no leak)");
  }

  @Test
  void errorFromSetAutoCommit_releasesTheConnection() {
    var closed = new AtomicBoolean(false);
    var locker =
        new PgAdvisoryLocker(singleConnectionDataSource(closed, FailMode.ERROR_ON_SET_AUTOCOMMIT));

    assertThrows(
        Error.class,
        () -> locker.acquireLock(TestStreams.stream("victim"), Duration.ofSeconds(5)),
        "an Error on the acquire path must propagate");

    assertTrue(
        closed.get(),
        "an Error on the acquire path must close the checked-out connection (no leak)");
  }

  @Test
  void aRollbackAndACloseThatThrowAfterAFailureAreSuppressedOnIt_andTheConnectionIsClosed() {
    var closed = new AtomicBoolean(false);
    var primary = new IllegalStateException("connection is closed");
    var rollbackFailure = new IllegalStateException("rollback failed");
    var closeFailure = new IllegalStateException("close failed");
    Connection connection =
        (Connection)
            Proxy.newProxyInstance(
                Connection.class.getClassLoader(),
                new Class<?>[] {Connection.class},
                (proxy, method, args) ->
                    switch (method.getName()) {
                      case "setAutoCommit" -> throw primary;
                      case "rollback" -> throw rollbackFailure;
                      case "close" -> {
                        closed.set(true);
                        throw closeFailure;
                      }
                      case "hashCode" -> System.identityHashCode(proxy);
                      case "equals" -> proxy == args[0];
                      case "toString" -> "FakeConnection";
                      default -> defaultValue(method.getReturnType());
                    });
    var locker = new PgAdvisoryLocker(new SingleConnectionDataSource(() -> connection));

    var thrown =
        assertThrows(
            IllegalStateException.class,
            () -> locker.acquireLock(TestStreams.stream("victim"), Duration.ofSeconds(5)));

    assertSame(primary, thrown, "the acquisition's own failure propagates");
    assertArrayEquals(new Throwable[] {rollbackFailure, closeFailure}, thrown.getSuppressed());
    assertTrue(closed.get(), "close() runs although rollback() threw");
  }

  @Test
  void aRollbackAndACloseThatFailWithSqlExceptionsAfterAFailureAreSuppressedOnIt() {
    var primary = new IllegalStateException("connection is closed");
    var rollbackFailure = new SQLException("rollback failed", "08006");
    var closeFailure = new SQLException("close failed", "08006");
    Connection connection =
        stub(
            Connection.class,
            (method, args) ->
                switch (method) {
                  case "setAutoCommit" -> throw primary;
                  case "rollback" -> throw rollbackFailure;
                  case "close" -> throw closeFailure;
                  default -> null;
                });
    var locker = new PgAdvisoryLocker(new SingleConnectionDataSource(() -> connection));

    var thrown =
        assertThrows(
            IllegalStateException.class,
            () -> locker.acquireLock(TestStreams.stream("victim"), Duration.ofSeconds(5)));

    assertSame(primary, thrown, "the acquisition's own failure propagates");
    assertArrayEquals(new Throwable[] {rollbackFailure, closeFailure}, thrown.getSuppressed());
  }

  @Test
  void aCloseThatThrowsAfterAFailedCommitIsSuppressedOnTheCommitFailure() throws Exception {
    var rolledBack = new AtomicBoolean(false);
    var closed = new AtomicBoolean(false);
    var commitFailure = new SQLException("commit failed");
    var closeFailure = new SQLException("close failed");
    ResultSet granted =
        stub(
            ResultSet.class,
            (method, args) ->
                switch (method) {
                  case "next", "getBoolean" -> true;
                  default -> null;
                });
    PreparedStatement attempt =
        stub(
            PreparedStatement.class,
            (method, args) -> "executeQuery".equals(method) ? granted : null);
    Connection connection =
        stub(
            Connection.class,
            (method, args) ->
                switch (method) {
                  case "prepareStatement" -> attempt;
                  case "commit" -> throw commitFailure;
                  case "rollback" -> {
                    rolledBack.set(true);
                    yield null;
                  }
                  case "close" -> {
                    closed.set(true);
                    throw closeFailure;
                  }
                  default -> null;
                });
    var locker = new PgAdvisoryLocker(new SingleConnectionDataSource(() -> connection));
    AutoCloseable lock = locker.acquireLock(TestStreams.stream("held"), Duration.ZERO);

    var thrown = assertThrows(SQLException.class, lock::close);

    assertSame(commitFailure, thrown, "the commit failure propagates");
    assertArrayEquals(new Throwable[] {closeFailure}, thrown.getSuppressed());
    assertTrue(rolledBack.get(), "the failed commit is rolled back");
    assertTrue(closed.get(), "the connection is closed");
  }

  /** The answers of a stubbed JDBC object, by method name; {@code null} for the default value. */
  @FunctionalInterface
  private interface Answers {
    Object answer(String method, Object[] args) throws Throwable;
  }

  /** {@code type} answered by {@code answers}, with the default value where it gives none. */
  private static <T> T stub(Class<T> type, Answers answers) {
    return type.cast(
        Proxy.newProxyInstance(
            type.getClassLoader(),
            new Class<?>[] {type},
            (proxy, method, args) ->
                switch (method.getName()) {
                  case "hashCode" -> System.identityHashCode(proxy);
                  case "equals" -> proxy == args[0];
                  case "toString" -> type.getSimpleName();
                  default -> {
                    Object answer = answers.answer(method.getName(), args);
                    yield answer != null ? answer : defaultValue(method.getReturnType());
                  }
                }));
  }

  private static DataSource singleConnectionDataSource(AtomicBoolean closed, FailMode mode) {
    return new SingleConnectionDataSource(() -> fakeConnection(closed, mode));
  }

  private static Connection fakeConnection(AtomicBoolean closed, FailMode mode) {
    return (Connection)
        Proxy.newProxyInstance(
            Connection.class.getClassLoader(),
            new Class<?>[] {Connection.class},
            (proxy, method, args) ->
                switch (method.getName()) {
                  case "setAutoCommit" ->
                      throw mode == FailMode.RUNTIME_ON_SET_AUTOCOMMIT
                          ? new IllegalStateException("connection is closed")
                          : new AssertionError("driver linkage error");
                  case "close" -> {
                    closed.set(true);
                    yield null;
                  }
                  case "rollback", "commit" ->
                      null; // no-ops; closeAfterFailure calls rollback + close
                  case "isClosed" -> closed.get();
                  case "hashCode" -> System.identityHashCode(proxy);
                  case "equals" -> proxy == args[0];
                  case "toString" -> "FakeConnection";
                  default -> defaultValue(method.getReturnType());
                });
  }

  private static Object defaultValue(Class<?> returnType) {
    if (!returnType.isPrimitive()) {
      return null;
    }
    if (returnType == boolean.class) {
      return false;
    }
    if (returnType == void.class) {
      return null;
    }
    return 0;
  }

  /** Minimal single-connection {@link DataSource} that hands out the supplied connection. */
  private record SingleConnectionDataSource(java.util.function.Supplier<Connection> supplier)
      implements DataSource {
    @Override
    public Connection getConnection() {
      return supplier.get();
    }

    @Override
    public Connection getConnection(String username, String password) {
      return supplier.get();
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
    public Logger getParentLogger() {
      return null;
    }

    @Override
    public <T> T unwrap(Class<T> iface) {
      throw new UnsupportedOperationException("not needed for tests");
    }

    @Override
    public boolean isWrapperFor(Class<?> iface) {
      return false;
    }
  }
}
