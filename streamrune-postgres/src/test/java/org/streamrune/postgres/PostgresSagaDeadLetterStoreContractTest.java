package org.streamrune.postgres;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import org.junit.jupiter.api.BeforeAll;
import org.postgresql.ds.PGSimpleDataSource;
import org.streamrune.core.EventTypeRegistry;
import org.streamrune.core.saga.SagaDeadLetterStore;
import org.streamrune.core.saga.SagaStore;
import org.streamrune.core.types.EventType;
import org.streamrune.test.SagaDeadLetterStoreContract;
import org.streamrune.test.StorageFailure;
import org.streamrune.testsupport.PostgresTestImage;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

@Testcontainers
class PostgresSagaDeadLetterStoreContractTest extends SagaDeadLetterStoreContract {

  /** A small retention batch, so the stop cases run a purge of several batches cheaply. */
  private static final int RETENTION_BATCH = 3;

  @Container
  static final PostgreSQLContainer PG =
      new PostgreSQLContainer(PostgresTestImage.NAME).withDatabaseName("saga_dlq_contract");

  static PGSimpleDataSource dataSource;
  static ObjectMapper objectMapper;

  @BeforeAll
  static void initSchema() {
    dataSource = new PGSimpleDataSource();
    dataSource.setUrl(PG.getJdbcUrl());
    dataSource.setUser(PG.getUsername());
    dataSource.setPassword(PG.getPassword());
    objectMapper = new ObjectMapper().registerModule(new JavaTimeModule());
    EventTypeRegistry typeRegistry =
        new EventTypeRegistry() {
          @Override
          public Class<?> resolveEventType(EventType eventType) {
            return Object.class;
          }

          @Override
          public Class<?> resolveStateType(String stateType) {
            return Object.class;
          }

          @Override
          public java.util.Collection<Class<?>> registeredTypes() {
            return java.util.List.of();
          }
        };
    new PostgresEventStoreFactory(dataSource, typeRegistry).create();
  }

  @Override
  protected SagaStore newSagaStore() {
    try (var conn = dataSource.getConnection();
        var stmt = conn.createStatement()) {
      stmt.execute("DELETE FROM saga_dead_letters");
      stmt.execute("DELETE FROM saga_state");
    } catch (Exception e) {
      throw new IllegalStateException(e);
    }
    return new PostgresSagaStore(dataSource, objectMapper);
  }

  @Override
  protected SagaDeadLetterStore newStore(SagaStore sagaStore) {
    var store = new PostgresSagaDeadLetterStore(dataSource);
    store.retentionBatchSize(RETENTION_BATCH);
    return store;
  }

  @Override
  protected int retentionDeleteBatchSize() {
    return RETENTION_BATCH;
  }

  @Override
  protected boolean supportsStorageOutage() {
    return true;
  }

  /** A store over a data source of its own that wraps the shared one and fails every borrow. */
  @Override
  protected SagaDeadLetterStore storeWithFailingStorage(StorageFailure kind) {
    return new PostgresSagaDeadLetterStore(
        new FaultInjectingDataSource(dataSource).failEveryCall(kind));
  }
}
