package org.streamrune.sqlite;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.zaxxer.hikari.HikariDataSource;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.io.TempDir;
import org.streamrune.core.saga.SagaDeadLetterStore;
import org.streamrune.core.saga.SagaStore;
import org.streamrune.test.EventStoreContract;
import org.streamrune.test.SagaDeadLetterStoreContract;

/**
 * The shared saga dead-letter contract once more, on a HikariCP pool of two connections, the
 * smallest StreamRune supports, that the dead-letter store and the saga store share: the row counts
 * behind {@code Written} and {@code Kept}, the {@code discard} and shield-clear answers and the end
 * of the retention loop are read on reused physical connections.
 */
class SqliteSagaDeadLetterStoreContractOnAPoolTest extends SagaDeadLetterStoreContract {

  /** A small retention batch, so the stop cases run a purge of several batches cheaply. */
  private static final int RETENTION_BATCH = 3;

  @TempDir Path dir;

  private final List<AutoCloseable> resources = new ArrayList<>();
  private SqliteDatabase current;
  private int files;

  @AfterEach
  void close() throws Exception {
    for (int i = resources.size() - 1; i >= 0; i--) {
      resources.get(i).close();
    }
  }

  @Override
  protected SagaStore newSagaStore() {
    HikariDataSource pool =
        TestDatabases.smallestPool(
            dir.resolve("pooled-dead-" + files++ + ".db"), "dead-letter-contract-pool");
    resources.add(pool);
    current = SqliteDatabase.open(pool);
    resources.add(current);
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
}
