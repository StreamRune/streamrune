package org.streamrune.sqlite;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.io.TempDir;
import org.streamrune.core.projection.OffsetStore;
import org.streamrune.test.OffsetStoreStartContract;
import org.streamrune.test.StorageFailure;

/**
 * The contract of recorded starts against {@code readmodel_checkpoint} of a database that holds the
 * read-model series alone (no event-store series), a fresh file for each store.
 */
class SqliteReadModelCheckpointsStartContractTest extends OffsetStoreStartContract {

  @TempDir Path dir;

  private final List<SqliteDatabase> handles = new ArrayList<>();
  private int files;

  @AfterEach
  void closeHandles() {
    handles.forEach(SqliteDatabase::close);
  }

  private SqliteDatabase readModelDatabase() {
    SqliteDatabase database =
        SqliteDatabase.open(TestDatabases.dataSource(dir.resolve("read-model-" + files++ + ".db")));
    handles.add(database);
    database.migrate(SqliteSchemaSeries.READ_MODEL);
    return database;
  }

  @Override
  protected OffsetStore newStore() {
    return new SqliteReadModelCheckpoints(readModelDatabase());
  }

  @Override
  protected boolean supportsStorageOutage() {
    return true;
  }

  /** A store on a database file of its own whose data source fails once the store is built. */
  @Override
  protected OffsetStore storeWithFailingStorage(StorageFailure kind) {
    var outage = StorageOutages.readModelDatabase(dir.resolve("outage-" + files++ + ".db"));
    var store = new SqliteReadModelCheckpoints(outage.database());
    outage.begin(kind);
    return store;
  }
}
