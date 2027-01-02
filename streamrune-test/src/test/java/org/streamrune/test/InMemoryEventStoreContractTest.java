package org.streamrune.test;

import org.junit.jupiter.api.Nested;
import org.streamrune.core.EventStore;

/**
 * The event-store contract against {@link InMemoryEventStore}, with a command inbox and no saga
 * store: it cannot fence a saga's forward command, which {@code InMemorySagaForwardFenceTest}
 * covers with one.
 */
class InMemoryEventStoreContractTest extends EventStoreContract {

  @Override
  protected EventStore newStore(Setup setup) {
    return configured(new InMemoryEventStore(setup.registry(), setup.crypto()), setup)
        .withCommandInbox(new InMemoryCommandInbox());
  }

  /** A store over the same events, snapshots and inbox rows; the inbox comes along with them. */
  @Override
  protected EventStore reopen(EventStore store, Setup setup) {
    return configured(
        InMemoryEventStore.sharingStorageOf(
            (InMemoryEventStore) store, setup.registry(), setup.crypto()),
        setup);
  }

  static InMemoryEventStore configured(InMemoryEventStore store, Setup setup) {
    return store.withUpcasters(setup.upcasters()).withMigrations(setup.migrations());
  }

  /** The in-memory storage belongs to the process that holds it: there is no second instance. */
  @Override
  protected boolean supportsMultipleInstances() {
    return false;
  }

  /** {@link EventStoreValueContract} on the same store. */
  @Nested
  class StoredValues extends EventStoreValueContract {
    @Override
    protected EventStore newStore(Setup setup) {
      return InMemoryEventStoreContractTest.this.newStore(setup);
    }

    @Override
    protected EventStore reopen(EventStore store, Setup setup) {
      return InMemoryEventStoreContractTest.this.reopen(store, setup);
    }
  }

  /** {@link PartitionedReadContract} on the same store. */
  @Nested
  class PartitionedRead extends PartitionedReadContract {
    @Override
    protected EventStore newStore(EventStoreContract.Setup setup) {
      return InMemoryEventStoreContractTest.this.newStore(setup);
    }
  }
}
