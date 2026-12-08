package org.streamrune.postgres;

import static org.junit.jupiter.api.Assertions.assertThrows;

import java.sql.SQLException;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.postgresql.ds.PGSimpleDataSource;
import org.streamrune.core.projection.OffsetStore;
import org.streamrune.test.OffsetStoreContract;
import org.streamrune.test.StorageFailure;
import org.streamrune.testsupport.PostgresTestImage;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * The shared offset-store contract against {@code subscription_checkpoint} on the shipped baseline.
 */
@Testcontainers
class PostgresOffsetStoreContractTest extends OffsetStoreContract {

  @Container
  static final PostgreSQLContainer PG =
      new PostgreSQLContainer(PostgresTestImage.NAME).withDatabaseName("offset_store_contract");

  static PGSimpleDataSource dataSource;

  @BeforeAll
  static void initSchema() {
    dataSource = new PGSimpleDataSource();
    dataSource.setUrl(PG.getJdbcUrl());
    dataSource.setUser(PG.getUsername());
    dataSource.setPassword(PG.getPassword());
    // The shipped event-store baseline, applied the way the factory applies it.
    Flyway.configure()
        .dataSource(dataSource)
        .locations(PostgresEventStoreFactory.EVENT_STORE_MIGRATION_LOCATION)
        .table(PostgresEventStoreFactory.EVENT_STORE_HISTORY_TABLE)
        .load()
        .migrate();
  }

  @Override
  protected OffsetStore newStore() {
    try (var conn = dataSource.getConnection();
        var stmt = conn.createStatement()) {
      stmt.execute("DELETE FROM subscription_checkpoint");
    } catch (SQLException e) {
      throw new IllegalStateException(e);
    }
    return new PostgresOffsetStore(dataSource);
  }

  @Test
  void rejectsNullDataSource() {
    assertThrows(IllegalArgumentException.class, () -> new PostgresOffsetStore(null));
  }

  @Override
  protected boolean supportsStorageOutage() {
    return true;
  }

  /** A store over a data source of its own that wraps the shared one and fails every borrow. */
  @Override
  protected OffsetStore storeWithFailingStorage(StorageFailure kind) {
    var failing = new FaultInjectingDataSource(dataSource).failEveryCall(kind);
    return new PostgresOffsetStore(failing);
  }
}
