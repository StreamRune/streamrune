package org.streamrune.sqlite;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.nio.file.Path;
import java.sql.SQLException;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.streamrune.core.EventStore;
import org.streamrune.core.types.EventType;
import org.streamrune.core.upcasting.EventUpcaster;
import org.streamrune.test.EventStoreContract.Setup;
import org.streamrune.test.EventStoreUpcastingContract;

/** The upcasting contract against {@link SqliteEventStore}, on a new database file per store. */
class SqliteEventStoreUpcastingContractTest extends EventStoreUpcastingContract {

  @TempDir Path dir;
  private SqliteDatabase database;
  private int files;

  @AfterEach
  void close() {
    database.close();
  }

  @Override
  protected EventStore newStore(Setup setup) {
    open();
    return reopen(null, setup);
  }

  @Override
  protected EventStore reopen(EventStore store, Setup setup) {
    return new SqliteEventStoreFactory(database, setup.registry())
        .cryptoEngine(setup.crypto())
        .upcasters(setup.upcasters())
        .create();
  }

  private void open() {
    if (database != null) {
      database.close();
    }
    database = SqliteDatabase.open(TestDatabases.dataSource(dir.resolve("up-" + files++ + ".db")));
  }

  @Test
  void aRefusedUpcasterLeavesTheDatabaseUnmigrated() throws SQLException {
    open();
    var unknown =
        new EventUpcaster() {
          @Override
          public EventType eventType() {
            return new EventType("Unknown");
          }

          @Override
          public int currentVersion() {
            return 2;
          }

          @Override
          public Map<String, Object> upcast(Map<String, Object> eventData, int fromVersion) {
            return eventData;
          }
        };
    Setup setup = Setup.defaults().withUpcasters(List.of(unknown));

    assertThrows(IllegalStateException.class, () -> reopen(null, setup));

    var file = TestDatabases.dataSource(dir.resolve("up-" + (files - 1) + ".db"));
    try (var connection = file.getConnection();
        var statement = connection.createStatement();
        var tables =
            statement.executeQuery(
                "SELECT count(*) FROM sqlite_schema WHERE name='event_stream'")) {
      tables.next();
      assertEquals(0, tables.getInt(1));
    }
  }
}
