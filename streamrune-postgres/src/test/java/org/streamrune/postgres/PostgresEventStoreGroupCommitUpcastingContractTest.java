package org.streamrune.postgres;

import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.streamrune.core.EventStore;
import org.streamrune.core.backend.AppendMode;
import org.streamrune.test.EventStoreContract.Setup;

/** The upcasting contract against {@link PostgresEventStore} in group-commit mode. */
class PostgresEventStoreGroupCommitUpcastingContractTest
    extends PostgresEventStoreUpcastingContractTest {

  /** The stores built for the running case, closed after it with their batcher threads. */
  private final List<PostgresEventStore> built = new ArrayList<>();

  @AfterEach
  void closeStores() {
    built.forEach(PostgresEventStore::close);
  }

  @Override
  protected EventStore reopen(EventStore store, Setup setup) {
    PostgresEventStore opened =
        PostgresEventStore.builder()
            .dataSource(DATA_SOURCE)
            .typeRegistry(setup.registry())
            .cryptoEngine(setup.crypto())
            .upcasters(setup.upcasters())
            .appendMode(AppendMode.GROUP_COMMIT)
            .build();
    built.add(opened);
    return opened;
  }
}
