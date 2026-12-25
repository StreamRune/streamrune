package org.streamrune.test;

import org.streamrune.core.projection.OffsetStore;

class InMemoryOffsetStoreStartContractTest extends OffsetStoreStartContract {
  @Override
  protected OffsetStore newStore() {
    return new InMemoryOffsetStore();
  }
}
