package org.streamrune.postgres;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import java.sql.SQLException;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Nested;
import org.streamrune.core.backend.AppendMode;
import org.streamrune.test.CommandNamesContract;
import org.streamrune.testsupport.PostgresTestImage;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * The command names contract against PostgreSQL, with the event store appending in single flight
 * and in group commit: the inbox rows and the dead-letter entries the bus writes, and both modes'
 * claim-loser branch.
 */
@Testcontainers
class PostgresCommandNamesContractTest {

  @Container
  static final PostgreSQLContainer PG =
      new PostgreSQLContainer(PostgresTestImage.NAME).withDatabaseName("command_names");

  private static HikariDataSource pool;

  @BeforeAll
  static void schema() {
    HikariConfig config = new HikariConfig();
    config.setJdbcUrl(PG.getJdbcUrl());
    config.setUsername(PG.getUsername());
    config.setPassword(PG.getPassword());
    config.setMaximumPoolSize(10);
    pool = new HikariDataSource(config);
    new PostgresEventStoreFactory(pool, CommandNamesContract.EVENT_TYPES).create().close();
  }

  @AfterAll
  static void closePool() {
    pool.close();
  }

  abstract static class OnPostgres extends CommandNamesContract {
    private PostgresEventStore events;

    abstract AppendMode mode();

    @Override
    protected Stores openStores() {
      try (var connection = pool.getConnection();
          var statement = connection.createStatement()) {
        statement.execute("TRUNCATE event_stream, command_inbox, dead_letter_queue");
      } catch (SQLException e) {
        throw new IllegalStateException(e);
      }
      var inbox = new PostgresCommandInbox(pool);
      events =
          new PostgresEventStoreFactory(pool, EVENT_TYPES)
              .appendMode(mode())
              .commandInbox(inbox)
              .create();
      return new Stores(events, inbox, new PostgresDeadLetterQueue(pool));
    }

    @AfterEach
    void closeTheStore() {
      if (events != null) {
        events.close();
      }
    }
  }

  @Nested
  class SingleFlight extends OnPostgres {
    @Override
    AppendMode mode() {
      return AppendMode.SINGLE_FLIGHT;
    }
  }

  @Nested
  class GroupCommit extends OnPostgres {
    @Override
    AppendMode mode() {
      return AppendMode.GROUP_COMMIT;
    }
  }
}
