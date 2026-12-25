package org.streamrune.postgres;

import java.sql.SQLException;
import org.junit.jupiter.api.BeforeAll;
import org.postgresql.ds.PGSimpleDataSource;
import org.streamrune.core.projection.OffsetStore;
import org.streamrune.test.OffsetStoreStartContract;
import org.streamrune.test.StorageFailure;
import org.streamrune.testsupport.PostgresTestImage;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * The contract of recorded starts against {@code readmodel_checkpoint} on the shipped read-model
 * series, applied by {@link PostgresReadModelStore#create} alone: no event-store series.
 */
@Testcontainers
class PostgresReadModelCheckpointsStartContractTest extends OffsetStoreStartContract {

  @Container
  static final PostgreSQLContainer PG =
      PostgresTestImage.container().withDatabaseName("readmodel_checkpoints_contract");

  static PGSimpleDataSource dataSource;

  @BeforeAll
  static void initSchema() {
    dataSource = new PGSimpleDataSource();
    dataSource.setUrl(PG.getJdbcUrl());
    dataSource.setUser(PG.getUsername());
    dataSource.setPassword(PG.getPassword());
    PostgresReadModelStore.create(
        "postgres", dataSource, JdbcProjectionRepository.createObjectMapper(null), true, true);
  }

  @Override
  protected OffsetStore newStore() {
    try (var conn = dataSource.getConnection();
        var stmt = conn.createStatement()) {
      stmt.execute("DELETE FROM readmodel_checkpoint");
    } catch (SQLException e) {
      throw new IllegalStateException(e);
    }
    return new PostgresReadModelCheckpoints(dataSource);
  }

  @Override
  protected boolean supportsStorageOutage() {
    return true;
  }

  /** Checkpoints over a data source of their own that fails every borrow. */
  @Override
  protected OffsetStore storeWithFailingStorage(StorageFailure kind) {
    return new PostgresReadModelCheckpoints(
        new FaultInjectingDataSource(dataSource).failEveryCall(kind));
  }
}
