package org.streamrune.test;

import org.junit.jupiter.api.Nested;
import org.streamrune.core.EventStore;

/**
 * The event-store contract against {@link InMemoryEventStore} with no command inbox wired: the
 * keyed append is a capability it leaves out, refused with {@code UnsupportedOperationException}.
 */
class InMemoryEventStoreWithoutInboxContractTest extends EventStoreContract {

  @Override
  protected EventStore newStore(Setup setup) {
    return InMemoryEventStoreContractTest.configured(
        new InMemoryEventStore(setup.registry(), setup.crypto()), setup);
  }

  @Override
  protected EventStore reopen(EventStore store, Setup setup) {
    return InMemoryEventStoreContractTest.configured(
        InMemoryEventStore.sharingStorageOf(
            (InMemoryEventStore) store, setup.registry(), setup.crypto()),
        setup);
  }

  @Override
  protected boolean supportsIdempotentAppend() {
    return false;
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
      return InMemoryEventStoreWithoutInboxContractTest.this.newStore(setup);
    }

    @Override
    protected EventStore reopen(EventStore store, Setup setup) {
      return InMemoryEventStoreWithoutInboxContractTest.this.reopen(store, setup);
    }

    @Override
    protected boolean supportsIdempotentAppend() {
      return InMemoryEventStoreWithoutInboxContractTest.this.supportsIdempotentAppend();
    }
  }

  /** {@link PartitionedReadContract} on the same store. */
  @Nested
  class PartitionedRead extends PartitionedReadContract {
    @Override
    protected EventStore newStore(EventStoreContract.Setup setup) {
      return InMemoryEventStoreWithoutInboxContractTest.this.newStore(setup);
    }
  }
}
