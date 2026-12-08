package org.streamrune.sqlite;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.io.TempDir;
import org.streamrune.core.DeadLetterQueue;
import org.streamrune.test.DeadLetterQueueContract;
import org.streamrune.test.EventStoreContract;
import org.streamrune.test.StorageFailure;

/**
 * The shared command dead-letter contract against {@code dead_letter_queue} of a database the event
 * store's factory migrated, a fresh file for each queue.
 */
class SqliteDeadLetterQueueContractTest extends DeadLetterQueueContract {

  /** A small retention batch, so the stop cases run a purge of several batches cheaply. */
  private static final int RETENTION_BATCH = 3;

  @TempDir Path dir;

  private final List<SqliteDatabase> handles = new ArrayList<>();
  private int files;

  @AfterEach
  void closeHandles() {
    handles.forEach(SqliteDatabase::close);
  }

  @Override
  protected DeadLetterQueue newQueue() {
    SqliteDatabase database =
        SqliteDatabase.open(TestDatabases.dataSource(dir.resolve("dlq-" + files++ + ".db")));
    handles.add(database);
    new SqliteEventStoreFactory(database, EventStoreContract.Setup.defaults().registry()).create();
    var queue = new SqliteDeadLetterQueue(database);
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

  /** A store on a database file of its own whose data source fails once the store is built. */
  @Override
  protected DeadLetterQueue storeWithFailingStorage(StorageFailure kind) {
    var outage = StorageOutages.eventStoreDatabase(dir.resolve("outage-" + files++ + ".db"));
    var store = new SqliteDeadLetterQueue(outage.database());
    outage.begin(kind);
    return store;
  }
}
