package org.streamrune.postgres;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.sql.Connection;
import java.sql.SQLException;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;

/** The connections {@link ReadCommittedDataSource} hands out, against a mocked driver. */
class ReadCommittedDataSourceTest {

  @Test
  void aConnectionAtReadCommittedIsHandedOutAsItIs() throws SQLException {
    Connection connection = mock(Connection.class);
    when(connection.getTransactionIsolation()).thenReturn(Connection.TRANSACTION_READ_COMMITTED);
    DataSource dataSource = mock(DataSource.class);
    when(dataSource.getConnection()).thenReturn(connection);

    assertThat(ReadCommittedDataSource.of(dataSource).getConnection()).isSameAs(connection);
  }

  @Test
  void anotherIsolationIsSetToReadCommittedAndSetBackOnClose() throws SQLException {
    Connection connection = mock(Connection.class);
    when(connection.getTransactionIsolation()).thenReturn(Connection.TRANSACTION_SERIALIZABLE);
    when(connection.getAutoCommit()).thenReturn(false);
    DataSource dataSource = mock(DataSource.class);
    when(dataSource.getConnection("u", "p")).thenReturn(connection);

    Connection handed = ReadCommittedDataSource.of(dataSource).getConnection("u", "p");
    handed.close();

    var order = inOrder(connection);
    order.verify(connection).rollback();
    order.verify(connection).setTransactionIsolation(Connection.TRANSACTION_READ_COMMITTED);
    order.verify(connection).setTransactionIsolation(Connection.TRANSACTION_SERIALIZABLE);
    order.verify(connection).close();
  }

  @Test
  void aConnectionThatCannotBeSetIsClosedAndTheFailureThrown() throws SQLException {
    Connection connection = mock(Connection.class);
    when(connection.getTransactionIsolation()).thenThrow(new SQLException("gone"));

    assertThat(
            org.assertj.core.api.Assertions.catchThrowable(
                () -> ReadCommittedDataSource.readCommitted(connection)))
        .hasMessage("gone");
    verify(connection).close();
  }

  @Test
  void aRefusedRestoreIsTriedOnceMoreAfterARollback() throws SQLException {
    Connection connection = mock(Connection.class);
    org.mockito.Mockito.doThrow(new SQLException("in a transaction"))
        .doNothing()
        .when(connection)
        .setTransactionIsolation(Connection.TRANSACTION_REPEATABLE_READ);

    new ReadCommittedDataSource.Restoring(connection, Connection.TRANSACTION_REPEATABLE_READ)
        .close();

    var order = inOrder(connection);
    order.verify(connection).setTransactionIsolation(Connection.TRANSACTION_REPEATABLE_READ);
    order.verify(connection).rollback();
    order.verify(connection).setTransactionIsolation(Connection.TRANSACTION_REPEATABLE_READ);
    order.verify(connection).close();
  }

  @Test
  void aConnectionWhoseIsolationCannotBeSetBackIsClosedAllTheSame() throws SQLException {
    Connection connection = mock(Connection.class);
    org.mockito.Mockito.doThrow(new SQLException("broken"))
        .when(connection)
        .setTransactionIsolation(Connection.TRANSACTION_REPEATABLE_READ);
    org.mockito.Mockito.doThrow(new SQLException("broken")).when(connection).rollback();

    new ReadCommittedDataSource.Restoring(connection, Connection.TRANSACTION_REPEATABLE_READ)
        .close();

    verify(connection).close();
  }

  @Test
  void everyOtherMethodOfTheConnectionIsForwarded() throws Exception {
    for (Method method : Connection.class.getMethods()) {
      if (Modifier.isStatic(method.getModifiers())
          || method.isDefault()
          || method.getName().equals("close")) {
        continue;
      }
      Connection connection = mock(Connection.class);
      Object[] args = arguments(method);
      method.invoke(
          new ReadCommittedDataSource.Restoring(connection, Connection.TRANSACTION_SERIALIZABLE),
          args);
      method.invoke(verify(connection), args);
    }
  }

  @Test
  void theDataSourceForwardsItsOwnMethodsAndIsNotWrappedTwice() throws Exception {
    DataSource dataSource = mock(DataSource.class);
    DataSource wrapped = ReadCommittedDataSource.of(dataSource);

    assertThat(ReadCommittedDataSource.of(wrapped)).isSameAs(wrapped);
    assertThat(wrapped.unwrap(ReadCommittedDataSource.class)).isSameAs(wrapped);
    assertThat(wrapped.isWrapperFor(ReadCommittedDataSource.class)).isTrue();
    wrapped.unwrap(String.class);
    wrapped.isWrapperFor(String.class);
    wrapped.getLogWriter();
    wrapped.setLogWriter(null);
    wrapped.setLoginTimeout(3);
    wrapped.getLoginTimeout();
    wrapped.getParentLogger();

    verify(dataSource).unwrap(String.class);
    verify(dataSource).isWrapperFor(String.class);
    verify(dataSource).getLogWriter();
    verify(dataSource).setLogWriter(null);
    verify(dataSource).setLoginTimeout(3);
    verify(dataSource).getLoginTimeout();
    verify(dataSource).getParentLogger();
  }

  private static Object[] arguments(Method method) {
    Class<?>[] types = method.getParameterTypes();
    Object[] args = new Object[types.length];
    for (int i = 0; i < types.length; i++) {
      Class<?> type = types[i];
      args[i] =
          type == int.class
              ? Integer.valueOf(1)
              : type == boolean.class ? Boolean.TRUE : type == Class.class ? String.class : null;
    }
    return args;
  }
}
