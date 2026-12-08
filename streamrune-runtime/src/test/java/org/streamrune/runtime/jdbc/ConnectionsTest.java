package org.streamrune.runtime.jdbc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.sql.Connection;
import java.sql.SQLException;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;

class ConnectionsTest {

  @Test
  void borrowReturnsTheConnectionTheDataSourceLends() throws SQLException {
    DataSource dataSource = mock(DataSource.class);
    Connection conn = mock(Connection.class);
    when(dataSource.getConnection()).thenReturn(conn);

    assertThat(Connections.borrow(dataSource)).isSameAs(conn);
  }

  @Test
  void anSqlExceptionOfTheBorrowPropagatesUnchanged() throws SQLException {
    DataSource dataSource = mock(DataSource.class);
    SQLException refused = new SQLException("pool exhausted", "08001");
    when(dataSource.getConnection()).thenThrow(refused);

    assertThatThrownBy(() -> Connections.borrow(dataSource)).isSameAs(refused);
  }

  @Test
  void anUncheckedFailureOfTheBorrowBecomesAnSqlExceptionWithItAsCause() throws SQLException {
    DataSource dataSource = mock(DataSource.class);
    IllegalStateException routing = new IllegalStateException("no target data source bound");
    when(dataSource.getConnection()).thenThrow(routing);

    assertThatThrownBy(() -> Connections.borrow(dataSource))
        .isExactlyInstanceOf(SQLException.class)
        .hasMessageContaining("IllegalStateException")
        .hasCause(routing)
        .satisfies(e -> assertThat(((SQLException) e).getSQLState()).isNull());
  }

  @Test
  void anUndeclaredCheckedFailureOfTheBorrowBecomesAnSqlExceptionWithItAsCause()
      throws SQLException {
    DataSource dataSource = mock(DataSource.class);
    IOException undeclared = new IOException("socket closed");
    when(dataSource.getConnection()).thenAnswer(invocation -> sneakyThrow(undeclared));

    assertThatThrownBy(() -> Connections.borrow(dataSource))
        .isExactlyInstanceOf(SQLException.class)
        .hasMessageContaining("IOException")
        .hasCause(undeclared);
  }

  @Test
  void aNullConnectionOfTheBorrowIsAnSqlException() throws SQLException {
    DataSource dataSource = mock(DataSource.class);
    when(dataSource.getConnection()).thenReturn(null);

    assertThatThrownBy(() -> Connections.borrow(dataSource))
        .isExactlyInstanceOf(SQLException.class)
        .hasMessageContaining("null");
  }

  @SuppressWarnings("unchecked")
  private static <E extends Throwable> Connection sneakyThrow(Throwable failure) throws E {
    throw (E) failure;
  }

  @Test
  void anErrorOfTheBorrowPropagatesUnchanged() throws SQLException {
    DataSource dataSource = mock(DataSource.class);
    StackOverflowError error = new StackOverflowError();
    when(dataSource.getConnection()).thenThrow(error);

    assertThatThrownBy(() -> Connections.borrow(dataSource)).isSameAs(error);
  }

  @Test
  void aNullDataSourceIsRefusedBeforeTheBorrow() {
    assertThatThrownBy(() -> Connections.borrow(null))
        .isExactlyInstanceOf(NullPointerException.class)
        .hasMessage("dataSource is required");
  }
}
