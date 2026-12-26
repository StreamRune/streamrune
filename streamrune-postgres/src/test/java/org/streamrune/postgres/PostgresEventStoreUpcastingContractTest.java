package org.streamrune.postgres;

import java.sql.SQLException;
import org.junit.jupiter.api.BeforeAll;
import org.postgresql.ds.PGSimpleDataSource;
import org.streamrune.core.EventStore;
import org.streamrune.test.EventStoreContract.Setup;
import org.streamrune.test.EventStoreUpcastingContract;
import org.streamrune.testsupport.PostgresTestImage;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * The upcasting contract against {@link PostgresEventStore}, whose {@code jsonb} holds numerics.
 */
@Testcontainers
class PostgresEventStoreUpcastingContractTest extends EventStoreUpcastingContract {

  @Container
  static final PostgreSQLContainer PG =
      PostgresTestImage.container().withDatabaseName("event_store_upcasting_contract");

  static final PGSimpleDataSource DATA_SOURCE = new PGSimpleDataSource();

  @BeforeAll
  static void initSchema() {
    DATA_SOURCE.setUrl(PG.getJdbcUrl());
    DATA_SOURCE.setUser(PG.getUsername());
    DATA_SOURCE.setPassword(PG.getPassword());
    new PostgresEventStoreFactory(DATA_SOURCE, Setup.defaults().registry()).create();
  }

  @Override
  protected EventStore newStore(Setup setup) {
    try (var connection = DATA_SOURCE.getConnection();
        var statement = connection.createStatement()) {
      statement.execute("TRUNCATE event_stream, snapshot_store");
    } catch (SQLException e) {
      throw new IllegalStateException(e);
    }
    return reopen(null, setup);
  }

  @Override
  protected EventStore reopen(EventStore store, Setup setup) {
    return PostgresEventStore.create(
        DATA_SOURCE, setup.registry(), setup.crypto(), setup.upcasters());
  }
}
