package org.streamrune.sqlite;

import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.io.TempDir;
import org.streamrune.core.outbox.OutboxOrderingMode;
import org.streamrune.core.outbox.OutboxStore;
import org.streamrune.test.EventStoreContract;
import org.streamrune.test.OutboxStoreContract;
import org.streamrune.test.OutboxStoreValueContract;
import org.streamrune.test.StorageFailure;

/**
 * The shared ordering-mode contract against {@link SqliteOutboxStore}, on {@code outbox_events} of
 * a database the event store's factory migrated, a fresh file for each store.
 */
class SqliteOutboxStoreContractTest extends OutboxStoreContract {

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
  protected OutboxStore newStore(OutboxOrderingMode mode) {
    SqliteDatabase database =
        SqliteDatabase.open(TestDatabases.dataSource(dir.resolve("outbox-" + files++ + ".db")));
    handles.add(database);
    new SqliteEventStoreFactory(database, EventStoreContract.Setup.defaults().registry()).create();
    var store = new SqliteOutboxStore(database, Duration.ofMinutes(4), mode);
    store.retentionBatchSize(RETENTION_BATCH);
    return store;
  }

  /** A second relay over the same file, through a handle of its own, with another mode. */
  @Override
  protected OutboxStore sameDataWithMode(OutboxStore store, OutboxOrderingMode mode) {
    SqliteDatabase database = handles.getLast();
    SqliteDatabase second = SqliteDatabase.open(TestDatabases.dataSource(database.file()));
    handles.add(second);
    var relay = new SqliteOutboxStore(second, Duration.ofMinutes(4), mode);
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

  /** A store on a database file of its own whose data source fails once the store is built. */
  @Override
  protected OutboxStore storeWithFailingStorage(StorageFailure kind) {
    var outage = StorageOutages.eventStoreDatabase(dir.resolve("outage-" + files++ + ".db"));
    var store = new SqliteOutboxStore(outage.database());
    outage.begin(kind);
    return store;
  }

  /** {@link OutboxStoreValueContract} on the same store. */
  @Nested
  class StoredValues extends OutboxStoreValueContract {
    @Override
    protected OutboxStore newStore(OutboxOrderingMode mode) {
      return SqliteOutboxStoreContractTest.this.newStore(mode);
    }
  }
}
