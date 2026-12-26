package org.streamrune.sqlite;

import com.zaxxer.hikari.HikariDataSource;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.io.TempDir;
import org.streamrune.core.EventStore;
import org.streamrune.test.EventStoreContract.Setup;
import org.streamrune.test.EventStoreUpcastingContract;

/** The upcasting contract against {@link SqliteEventStore} on the smallest connection pool. */
class SqliteEventStoreUpcastingContractOnAPoolTest extends EventStoreUpcastingContract {

  @TempDir Path dir;
  private final List<AutoCloseable> resources = new ArrayList<>();
  private SqliteDatabase database;

  @AfterEach
  void close() throws Exception {
    for (AutoCloseable resource : resources.reversed()) {
      resource.close();
    }
  }

  @Override
  protected EventStore newStore(Setup setup) {
    int file = resources.size();
    HikariDataSource pool =
        TestDatabases.smallestPool(dir.resolve("up-" + file + ".db"), "upcasting-pool-" + file);
    resources.add(pool);
    database = SqliteDatabase.open(pool);
    resources.add(database);
    return reopen(null, setup);
  }

  @Override
  protected EventStore reopen(EventStore store, Setup setup) {
    return new SqliteEventStoreFactory(database, setup.registry())
        .cryptoEngine(setup.crypto())
        .upcasters(setup.upcasters())
        .create();
  }
}
