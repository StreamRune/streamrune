package org.streamrune.postgres;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.spi.ILoggingEvent;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.time.Duration;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;

/**
 * The startup WARN of {@link PostgresEventStoreFactory} about a connection's network timeout: one
 * line when it is 0, or, with a statement bound, not above the bound plus one second; nothing when
 * it is above; and a DEBUG line instead of a failed start when it cannot be read.
 */
class PostgresEventStoreFactoryNetworkTimeoutTest {

  private static final Duration BOUND = Duration.ofSeconds(30);

  @Test
  void noNetworkTimeout_isOneWarn() throws SQLException {
    Connection connection = connectionWithNetworkTimeout(0);

    try (LogCapture logs = LogCapture.attach(PostgresEventStoreFactory.class)) {
      PostgresEventStoreFactory.warnOfAShortNetworkTimeout(dataSourceOf(connection), BOUND);

      assertThat(logs.events(Level.WARN))
          .extracting(ILoggingEvent::getFormattedMessage)
          .containsExactly(
              "The event store's connections have no network timeout: an append on a dead"
                  + " connection can wait for the server's answer for good (the PostgreSQL JDBC"
                  + " driver's TCP keep-alive is off by default): as many such appends as there"
                  + " are permits stop every append, and in group-commit mode one such batch does."
                  + " Set a network timeout of at least 32 s (socketTimeout=32 on the PostgreSQL JDBC driver), above the"
                  + " statement timeout plus one second; it bounds every statement on that pool, so"
                  + " keep it above the longest of them too.");
    }
    verify(connection).close();
  }

  @Test
  void aNetworkTimeoutNotAboveTheBoundPlusOneSecond_isOneWarn() throws SQLException {
    for (int networkTimeout : new int[] {10_000, 31_000}) {
      Connection connection = connectionWithNetworkTimeout(networkTimeout);

      try (LogCapture logs = LogCapture.attach(PostgresEventStoreFactory.class)) {
        PostgresEventStoreFactory.warnOfAShortNetworkTimeout(dataSourceOf(connection), BOUND);

        assertThat(logs.events(Level.WARN))
            .extracting(ILoggingEvent::getFormattedMessage)
            .containsExactly(
                "The event store's connections have a network timeout of "
                    + networkTimeout
                    + " ms, not above the statement timeout plus one second (31000 ms): the"
                    + " client can give up on an append the server still commits, and its outcome"
                    + " is unknown. Set a network timeout of at least 32 s (socketTimeout=32 on"
                    + " the PostgreSQL JDBC driver); it bounds every statement on that pool, so"
                    + " keep it above the longest of them too.");
      }
      verify(connection).close();
    }
  }

  @Test
  void theAdviceIsTheNextWholeSecondAboveTheBoundPlusOneSecond() throws SQLException {
    try (LogCapture logs = LogCapture.attach(PostgresEventStoreFactory.class)) {
      PostgresEventStoreFactory.warnOfAShortNetworkTimeout(
          dataSourceOf(connectionWithNetworkTimeout(0)), Duration.ofMillis(1_500));

      assertThat(logs.events(Level.WARN))
          .extracting(ILoggingEvent::getFormattedMessage)
          .singleElement()
          .asString()
          .contains("at least 3 s (socketTimeout=3 on the PostgreSQL JDBC driver)");
    }
  }

  @Test
  void aNetworkTimeoutAboveTheBoundPlusOneSecond_logsNothing() throws SQLException {
    Connection connection = connectionWithNetworkTimeout(31_001);

    try (LogCapture logs = LogCapture.attach(PostgresEventStoreFactory.class)) {
      PostgresEventStoreFactory.warnOfAShortNetworkTimeout(dataSourceOf(connection), BOUND);

      assertThat(logs.events(Level.WARN)).isEmpty();
      assertThat(logs.events(Level.DEBUG)).isEmpty();
    }
    verify(connection).close();
  }

  @Test
  void noStatementBound_warnsOfNoNetworkTimeoutWithoutANumber() throws SQLException {
    Connection connection = connectionWithNetworkTimeout(0);

    try (LogCapture logs = LogCapture.attach(PostgresEventStoreFactory.class)) {
      PostgresEventStoreFactory.warnOfAShortNetworkTimeout(dataSourceOf(connection), Duration.ZERO);

      assertThat(logs.events(Level.WARN))
          .extracting(ILoggingEvent::getFormattedMessage)
          .containsExactly(
              "The event store's connections have no network timeout and the store sets no"
                  + " statement timeout: an append on a dead connection can wait for the server's"
                  + " answer for good (the PostgreSQL JDBC driver's TCP keep-alive is off by"
                  + " default), and the appends that wait for its permit, or in group-commit mode"
                  + " for its batch, wait with it. Set a network timeout (socketTimeout on the PostgreSQL JDBC driver) above"
                  + " the longest statement on that pool.");
    }
    verify(connection).close();
  }

  @Test
  void noStatementBound_anyNetworkTimeoutLogsNothing() throws SQLException {
    Connection connection = connectionWithNetworkTimeout(1);

    try (LogCapture logs = LogCapture.attach(PostgresEventStoreFactory.class)) {
      PostgresEventStoreFactory.warnOfAShortNetworkTimeout(dataSourceOf(connection), Duration.ZERO);

      assertThat(logs.events(Level.WARN)).isEmpty();
    }
    verify(connection).close();
  }

  @Test
  void aTimeoutTheDriverCannotReport_isADebugLineWithItsType() throws SQLException {
    Connection connection = mock(Connection.class);
    when(connection.getNetworkTimeout())
        .thenThrow(new SQLFeatureNotSupportedException("not\nsupported"));

    try (LogCapture logs = LogCapture.attach(PostgresEventStoreFactory.class)) {
      PostgresEventStoreFactory.warnOfAShortNetworkTimeout(dataSourceOf(connection), BOUND);

      assertThat(logs.events(Level.WARN)).isEmpty();
      assertThat(logs.events(Level.DEBUG))
          .extracting(ILoggingEvent::getFormattedMessage)
          .containsExactly(
              "Could not read the network timeout of the event store's connections:"
                  + " java.sql.SQLFeatureNotSupportedException: not supported");
    }
    verify(connection).close();
  }

  @Test
  void aConnectionThatCannotBeBorrowed_isADebugLineWithItsType() throws SQLException {
    DataSource refusing = mock(DataSource.class);
    when(refusing.getConnection())
        .thenThrow(
            new SQLException(
                "HikariPool-1 - Connection is not available, request timed out after 30000ms"
                    + " (total=10, active=10, idle=0, waiting=3)"));
    DataSource broken = mock(DataSource.class);
    when(broken.getConnection()).thenThrow(new IllegalStateException(null, null));

    try (LogCapture logs = LogCapture.attach(PostgresEventStoreFactory.class)) {
      PostgresEventStoreFactory.warnOfAShortNetworkTimeout(refusing, BOUND);
      PostgresEventStoreFactory.warnOfAShortNetworkTimeout(broken, BOUND);

      assertThat(logs.events(Level.WARN)).isEmpty();
      assertThat(logs.events(Level.DEBUG))
          .extracting(ILoggingEvent::getFormattedMessage)
          .containsExactly(
              "Could not read the network timeout of the event store's connections:"
                  + " java.sql.SQLException: HikariPool-1 - Connection is not available, request"
                  + " timed out after 30000ms (total=10, active=10, idle=0, waiting=3)",
              "Could not read the network timeout of the event store's connections:"
                  + " java.lang.IllegalStateException");
    }
  }

  private static Connection connectionWithNetworkTimeout(int millis) throws SQLException {
    Connection connection = mock(Connection.class);
    when(connection.getNetworkTimeout()).thenReturn(millis);
    return connection;
  }

  private static DataSource dataSourceOf(Connection connection) throws SQLException {
    DataSource dataSource = mock(DataSource.class);
    when(dataSource.getConnection()).thenReturn(connection);
    return dataSource;
  }
}
