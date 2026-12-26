package org.streamrune.postgres;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Instant;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.postgresql.ds.PGSimpleDataSource;
import org.streamrune.core.DeadLetterQueue;
import org.streamrune.core.DeadLetterQueue.DeadLetterPublishRequest;
import org.streamrune.core.UnstorableValueException;
import org.streamrune.core.types.CommandId;
import org.streamrune.test.DeadLetterQueueContract;
import org.streamrune.test.DeadLetterQueueValueContract;
import org.streamrune.test.StorageFailure;
import org.streamrune.testsupport.PostgresTestImage;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * The shared {@link DeadLetterQueue} contract against the real SQL on the shipped baseline schema.
 */
@Testcontainers
class PostgresDeadLetterQueueContractTest extends DeadLetterQueueContract {

  /** A small retention batch, so the stop cases run a purge of several batches cheaply. */
  private static final int RETENTION_BATCH = 3;

  @Container
  static final PostgreSQLContainer PG =
      PostgresTestImage.container().withDatabaseName("dlq_contract");

  static PGSimpleDataSource dataSource;

  @BeforeAll
  static void initSchema() {
    dataSource = new PGSimpleDataSource();
    dataSource.setUrl(PG.getJdbcUrl());
    dataSource.setUser(PG.getUsername());
    dataSource.setPassword(PG.getPassword());
    org.flywaydb.core.Flyway.configure()
        .dataSource(dataSource)
        .locations(PostgresEventStoreFactory.EVENT_STORE_MIGRATION_LOCATION)
        .table(PostgresEventStoreFactory.EVENT_STORE_HISTORY_TABLE)
        .load()
        .migrate();
  }

  @Override
  protected DeadLetterQueue newQueue() {
    try (var conn = dataSource.getConnection();
        var stmt = conn.createStatement()) {
      stmt.execute("DELETE FROM dead_letter_queue");
    } catch (Exception e) {
      throw new IllegalStateException(e);
    }
    var queue = new PostgresDeadLetterQueue(dataSource);
    queue.retentionBatchSize(RETENTION_BATCH);
    return queue;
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
  protected DeadLetterQueue storeWithFailingStorage(StorageFailure kind) {
    var failing = new FaultInjectingDataSource(dataSource).failEveryCall(kind);
    return new PostgresDeadLetterQueue(failing);
  }

  /** The message the SQLite and in-memory queues give, on every Jackson version. */
  @Test
  void aPropertyNameWithAnEscapedHalfOfASurrogatePairIsRefusedByItsPlace() {
    DeadLetterQueue queue = newQueue();
    var payload =
        new DeadLetterPublishRequest(
            "{\"\\ude00\":1}",
            "Note",
            CommandId.of("c-1"),
            null,
            "E",
            "boom",
            1,
            Instant.EPOCH,
            null,
            null,
            null,
            null);
    assertThatThrownBy(() -> queue.publish(payload))
        .isInstanceOf(UnstorableValueException.class)
        .hasMessage(
            "Failed to publish to dead letter queue: c-1: the property name at the root holds half"
                + " of a surrogate pair written as an escape, which PostgreSQL's jsonb cannot"
                + " store");
    assertThat(queue.read(10)).isEmpty();
  }

  /** {@link DeadLetterQueueValueContract} on the same queue. */
  @Nested
  class StoredValues extends DeadLetterQueueValueContract {
    @Override
    protected DeadLetterQueue newQueue() {
      return PostgresDeadLetterQueueContractTest.this.newQueue();
    }
  }
}
