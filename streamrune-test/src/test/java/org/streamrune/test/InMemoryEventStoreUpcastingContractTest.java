package org.streamrune.test;

import org.streamrune.core.EventStore;
import org.streamrune.test.EventStoreContract.Setup;

/** The upcasting contract against {@link InMemoryEventStore}. */
class InMemoryEventStoreUpcastingContractTest extends EventStoreUpcastingContract {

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
}
