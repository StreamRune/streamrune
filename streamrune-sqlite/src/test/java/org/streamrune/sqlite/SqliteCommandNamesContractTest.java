package org.streamrune.sqlite;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.io.TempDir;
import org.streamrune.test.CommandNamesContract;

/**
 * The command names contract against SQLite: the inbox rows and the dead-letter entries the bus
 * writes, and the store's claim-loser branch, a fresh database file for each test.
 */
class SqliteCommandNamesContractTest extends CommandNamesContract {

  @TempDir Path dir;

  private final List<SqliteDatabase> handles = new ArrayList<>();
  private int files;

  @AfterEach
  void closeHandles() {
    handles.forEach(SqliteDatabase::close);
  }

  @Override
  protected Stores openStores() {
    SqliteDatabase database =
        SqliteDatabase.open(TestDatabases.dataSource(dir.resolve("names-" + files++ + ".db")));
    handles.add(database);
    var inbox = new SqliteCommandInbox(database);
    var events = new SqliteEventStoreFactory(database, EVENT_TYPES).commandInbox(inbox).create();
    return new Stores(events, inbox, new SqliteDeadLetterQueue(database));
  }
}
