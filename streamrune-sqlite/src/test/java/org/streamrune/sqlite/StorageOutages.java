package org.streamrune.sqlite;

import java.nio.file.Path;
import java.sql.SQLException;
import org.streamrune.test.EventStoreContract;
import org.streamrune.test.StorageFailure;

/**
 * The storage of the storage-outage cases of the contract suites: a migrated database file of its
 * own, opened on a {@link SwitchableDataSource}, so that the store a suite builds on it shares
 * nothing with the store under test. A suite builds its store on {@link #database()} while the
 * handle is open (a store refuses a closed handle), then calls {@link #begin(StorageFailure)}.
 */
final class StorageOutages {

  private final SqliteDatabase database;
  private final SwitchableDataSource source;

  private StorageOutages(SqliteDatabase database, SwitchableDataSource source) {
    this.database = database;
    this.source = source;
  }

  /** A new file at {@code file}, migrated with the event-store series. */
  static StorageOutages eventStoreDatabase(Path file) {
    StorageOutages outage = open(file);
    new SqliteEventStoreFactory(outage.database, EventStoreContract.Setup.defaults().registry())
        .create();
    return outage;
  }

  /** A new file at {@code file}, migrated with the read-model series alone. */
  static StorageOutages readModelDatabase(Path file) {
    StorageOutages outage = open(file);
    outage.database.migrate(SqliteSchemaSeries.READ_MODEL);
    return outage;
  }

  /** A new file at {@code file}, not migrated: for a factory that migrates it. */
  static StorageOutages open(Path file) {
    var source = new SwitchableDataSource(TestDatabases.dataSource(file));
    return new StorageOutages(SqliteDatabase.open(source), source);
  }

  /** The open handle to build the store on. */
  SqliteDatabase database() {
    return database;
  }

  /**
   * Closes the handle, which holds its write connection (a store on a closed handle borrows one for
   * every call), and from then on fails every request for a connection as {@code kind} names.
   */
  void begin(StorageFailure kind) {
    database.close();
    switch (kind) {
      case CHECKED ->
          source.failWithChecked(() -> new SQLException("injected storage outage", "08006"));
      case UNCHECKED ->
          source.failWith(() -> new IllegalStateException("injected storage outage: pool closed"));
    }
  }
}
