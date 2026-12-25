package org.streamrune.postgres;

import java.util.List;
import java.util.function.Consumer;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Nested;
import org.postgresql.ds.PGSimpleDataSource;
import org.streamrune.core.StreamRuneMetrics;
import org.streamrune.core.projection.ProjectionRepository;
import org.streamrune.core.types.ProjectionName;
import org.streamrune.core.types.SubjectId;
import org.streamrune.test.InMemoryCryptoEngine;
import org.streamrune.test.ProjectionRepositoryBulkContract;
import org.streamrune.test.StorageFailure;
import org.streamrune.testsupport.PostgresTestImage;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * The bulk contract on the JDBC repository and on its transaction-scoped view, with a crypto-aware
 * mapper, over a database with a linguistic default collation.
 */
@Testcontainers
class JdbcProjectionRepositoryBulkContractTest {

  @Container
  static final PostgreSQLContainer PG =
      PostgresTestImage.container()
          .withDatabaseName("streamrune_bulk_contract")
          .withEnv("POSTGRES_INITDB_ARGS", "--locale-provider=icu --icu-locale=en-US");

  static final InMemoryCryptoEngine ENGINE = new InMemoryCryptoEngine();
  static PGSimpleDataSource dataSource;
  static JdbcProjectionRepository repo;

  @BeforeAll
  static void initSchema() {
    dataSource = new PGSimpleDataSource();
    dataSource.setUrl(PG.getJdbcUrl());
    dataSource.setUser(PG.getUsername());
    dataSource.setPassword(PG.getPassword());
    ReadModelTestSchema.apply(dataSource);
    repo =
        new JdbcProjectionRepository(
            dataSource,
            JdbcProjectionRepository.createObjectMapper(ENGINE, StreamRuneMetrics.NOOP));
  }

  private abstract static class OnPostgres extends ProjectionRepositoryBulkContract {
    @Override
    protected ProjectionRepository repository() {
      return repo;
    }

    @Override
    protected boolean supportsBatches() {
      return true;
    }

    @Override
    protected void inBatch(ProjectionName name, Consumer<ProjectionRepository> work) {
      repo.executeReplay(name, List.of(), work::accept);
    }

    @Override
    protected boolean encryptsReadModels() {
      return true;
    }

    @Override
    protected void forgetSubject(String subjectId) {
      ENGINE.deleteKey(SubjectId.of(subjectId));
    }
  }

  @Nested
  class Repository extends OnPostgres {
    @Override
    protected boolean runsEachCallInOneTransaction() {
      return true;
    }

    @Override
    protected boolean supportsStorageOutage() {
      return true;
    }

    @Override
    protected ProjectionRepository storeWithFailingStorage(StorageFailure kind) {
      return new JdbcProjectionRepository(
          new FaultInjectingDataSource(dataSource).failEveryCall(kind));
    }
  }

  @Nested
  class TransactionScopedView extends OnPostgres {
    @Override
    protected boolean runsInBatch() {
      return true;
    }
  }
}
