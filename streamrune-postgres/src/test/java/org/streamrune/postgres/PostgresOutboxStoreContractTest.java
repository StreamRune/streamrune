package org.streamrune.postgres;

import java.time.Duration;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Nested;
import org.postgresql.ds.PGSimpleDataSource;
import org.streamrune.core.EventTypeRegistry;
import org.streamrune.core.outbox.OutboxOrderingMode;
import org.streamrune.core.outbox.OutboxStore;
import org.streamrune.core.types.EventType;
import org.streamrune.test.OutboxStoreContract;
import org.streamrune.test.OutboxStoreValueContract;
import org.streamrune.test.StorageFailure;
import org.streamrune.testsupport.PostgresTestImage;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

/** The shared ordering-mode contract against the real claim SQL on the V001 schema. */
@Testcontainers
class PostgresOutboxStoreContractTest extends OutboxStoreContract {

  /** A small retention batch, so the stop cases run a purge of several batches cheaply. */
  private static final int RETENTION_BATCH = 3;

  @Container
  static final PostgreSQLContainer PG =
      PostgresTestImage.container().withDatabaseName("outbox_store_contract");

  static PGSimpleDataSource dataSource;

  @BeforeAll
  static void initSchema() {
    dataSource = new PGSimpleDataSource();
    dataSource.setUrl(PG.getJdbcUrl());
    dataSource.setUser(PG.getUsername());
    dataSource.setPassword(PG.getPassword());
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
  protected OutboxStore newStore(OutboxOrderingMode mode) {
    try (var conn = dataSource.getConnection();
        var stmt = conn.createStatement()) {
      stmt.execute("DELETE FROM outbox_events");
    } catch (Exception e) {
      throw new IllegalStateException(e);
    }
    var store = new PostgresOutboxStore(dataSource, Duration.ofMinutes(4), mode);
    store.retentionBatchSize(RETENTION_BATCH);
    return store;
  }

  @Override
  protected OutboxStore sameDataWithMode(OutboxStore store, OutboxOrderingMode mode) {
    // The same table, a second relay with a different mode — no DELETE here.
    var relay = new PostgresOutboxStore(dataSource, Duration.ofMinutes(4), mode);
    relay.retentionBatchSize(RETENTION_BATCH);
    return relay;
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
  protected OutboxStore storeWithFailingStorage(StorageFailure kind) {
    var failing = new FaultInjectingDataSource(dataSource).failEveryCall(kind);
    return new PostgresOutboxStore(failing);
  }

  /** {@link OutboxStoreValueContract} on the same store. */
  @Nested
  class StoredValues extends OutboxStoreValueContract {
    @Override
    protected OutboxStore newStore(OutboxOrderingMode mode) {
      return PostgresOutboxStoreContractTest.this.newStore(mode);
    }
  }
}
