package org.streamrune.sqlite;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.io.TempDir;
import org.streamrune.core.saga.SagaDeadLetterStore;
import org.streamrune.core.saga.SagaStore;
import org.streamrune.test.EventStoreContract;
import org.streamrune.test.SagaDeadLetterStoreContract;
import org.streamrune.test.StorageFailure;

/**
 * The shared saga dead-letter contract: a {@link SqliteSagaDeadLetterStore} and the {@link
 * SqliteSagaStore} whose rows it shields, on one database, a fresh file for each test.
 */
class SqliteSagaDeadLetterStoreContractTest extends SagaDeadLetterStoreContract {

  /** A small retention batch, so the stop cases run a purge of several batches cheaply. */
  private static final int RETENTION_BATCH = 3;

  @TempDir Path dir;

  private final List<SqliteDatabase> handles = new ArrayList<>();
  private SqliteDatabase current;
  private int files;

  @AfterEach
  void closeHandles() {
    handles.forEach(SqliteDatabase::close);
  }

  @Override
  protected SagaStore newSagaStore() {
    current = SqliteDatabase.open(TestDatabases.dataSource(dir.resolve("dead-" + files++ + ".db")));
    handles.add(current);
    new SqliteEventStoreFactory(current, EventStoreContract.Setup.defaults().registry()).create();
    return new SqliteSagaStore(current, new ObjectMapper().registerModule(new JavaTimeModule()));
  }

  @Override
  protected SagaDeadLetterStore newStore(SagaStore sagaStore) {
    var store = new SqliteSagaDeadLetterStore(current);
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

  /** A store on a database file of its own whose data source fails once the store is built. */
  @Override
  protected SagaDeadLetterStore storeWithFailingStorage(StorageFailure kind) {
    var outage = StorageOutages.eventStoreDatabase(dir.resolve("outage-" + files++ + ".db"));
    var store = new SqliteSagaDeadLetterStore(outage.database());
    outage.begin(kind);
    return store;
  }
}
