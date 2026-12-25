package org.streamrune.postgres;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.sql.Connection;
import java.sql.SQLException;
import javax.sql.DataSource;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;

/** The failures of {@link PostgresTransactions#inOneTransaction} a real server does not produce. */
class PostgresTransactionsTest {

  private final DataSource dataSource = mock(DataSource.class);
  private final Connection connection = mock(Connection.class);

  /** The driver's connection under the pool's wrapper. */
  private final Connection physical = mock(Connection.class);

  @BeforeEach
  void aConnectionInAutocommit() throws SQLException {
    when(dataSource.getConnection()).thenReturn(connection);
    when(connection.getAutoCommit()).thenReturn(true);
    when(connection.unwrap(Connection.class)).thenReturn(physical);
  }

  private void run(PostgresTransactions.ConnectionWork<Void> work) throws SQLException {
    PostgresTransactions.inOneTransaction(
        dataSource, LoggerFactory.getLogger(getClass()), "test", work);
  }

  @Test
  void theWorkDoesNotRunWhenAutocommitCannotBeSwitchedOff() throws SQLException {
    var failure = new SQLException("no transaction");
    doThrow(failure).when(connection).setAutoCommit(false);

    assertThatThrownBy(
            () ->
                run(
                    conn -> {
                      throw new AssertionError("the work ran in autocommit");
                    }))
        .isSameAs(failure);

    verify(connection, never()).commit();
    verify(connection).close();
  }

  /** Switching autocommit on would commit the transaction that is still open. */
  @Test
  void afterAFailedRollbackTheConnectionIsAbortedAndAutocommitLeftOff() throws SQLException {
    var failure = new SQLException("the work failed");
    doThrow(new SQLException("the rollback failed")).when(connection).rollback();

    assertThatThrownBy(
            () ->
                run(
                    conn -> {
                      throw failure;
                    }))
        .isSameAs(failure);

    verify(physical).abort(any());
    verify(connection, never()).setAutoCommit(true);
    verify(connection, never()).commit();
    verify(connection).close();
  }
}
