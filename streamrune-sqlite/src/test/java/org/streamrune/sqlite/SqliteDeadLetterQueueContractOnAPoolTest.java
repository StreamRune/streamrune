package org.streamrune.sqlite;

import com.zaxxer.hikari.HikariDataSource;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.io.TempDir;
import org.streamrune.core.DeadLetterQueue;
import org.streamrune.test.DeadLetterQueueContract;
import org.streamrune.test.EventStoreContract;

/**
 * The shared command dead-letter contract once more, on a HikariCP pool of two connections, the
 * smallest StreamRune supports: the keyed publish that stores nothing, the refused duplicate {@code
 * commandId} and the end of the retention loop run on reused physical connections, and the two
 * concurrent keyed publishes queue for the handle's write connection.
 */
class SqliteDeadLetterQueueContractOnAPoolTest extends DeadLetterQueueContract {

  /** A small retention batch, so the stop cases run a purge of several batches cheaply. */
  private static final int RETENTION_BATCH = 3;

  @TempDir Path dir;

  private final List<AutoCloseable> resources = new ArrayList<>();
  private int files;

  @AfterEach
  void close() throws Exception {
    for (int i = resources.size() - 1; i >= 0; i--) {
      resources.get(i).close();
    }
  }

  @Override
  protected DeadLetterQueue newQueue() {
    HikariDataSource pool =
        TestDatabases.smallestPool(
            dir.resolve("pooled-dlq-" + files++ + ".db"), "dlq-contract-pool");
    resources.add(pool);
    SqliteDatabase database = SqliteDatabase.open(pool);
    resources.add(database);
    new SqliteEventStoreFactory(database, EventStoreContract.Setup.defaults().registry()).create();
    var queue = new SqliteDeadLetterQueue(database);
    queue.retentionBatchSize(RETENTION_BATCH);
    return queue;
  }

  @Override
  protected int retentionDeleteBatchSize() {
    return RETENTION_BATCH;
  }
}
