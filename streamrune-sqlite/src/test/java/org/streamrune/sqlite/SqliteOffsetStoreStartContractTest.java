package org.streamrune.sqlite;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.io.TempDir;
import org.streamrune.core.projection.OffsetStore;
import org.streamrune.test.EventStoreContract;
import org.streamrune.test.OffsetStoreStartContract;
import org.streamrune.test.StorageFailure;

/**
 * The contract of recorded starts against {@code subscription_checkpoint} of a database the event
 * store's factory migrated, a fresh file for each store.
 */
class SqliteOffsetStoreStartContractTest extends OffsetStoreStartContract {

  @TempDir Path dir;

  private final List<SqliteDatabase> handles = new ArrayList<>();
  private int files;

  @AfterEach
  void closeHandles() {
    handles.forEach(SqliteDatabase::close);
  }

  @Override
  protected OffsetStore newStore() {
    SqliteDatabase database =
        SqliteDatabase.open(TestDatabases.dataSource(dir.resolve("offsets-" + files++ + ".db")));
    handles.add(database);
    // The event store's factory applies the baseline that holds subscription_checkpoint.
    new SqliteEventStoreFactory(database, EventStoreContract.Setup.defaults().registry()).create();
    return new SqliteOffsetStore(database);
  }

  @Override
  protected boolean supportsStorageOutage() {
    return true;
  }

  /** A store on a database file of its own whose data source fails once the store is built. */
  @Override
  protected OffsetStore storeWithFailingStorage(StorageFailure kind) {
    var outage = StorageOutages.eventStoreDatabase(dir.resolve("outage-" + files++ + ".db"));
    var store = new SqliteOffsetStore(outage.database());
    outage.begin(kind);
    return store;
  }
}
