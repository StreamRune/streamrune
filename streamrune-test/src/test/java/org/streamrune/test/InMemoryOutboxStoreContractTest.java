package org.streamrune.test;

import java.time.Clock;
import org.junit.jupiter.api.Nested;
import org.streamrune.core.outbox.OutboxOrderingMode;
import org.streamrune.core.outbox.OutboxStore;

class InMemoryOutboxStoreContractTest extends OutboxStoreContract {
  @Override
  protected OutboxStore newStore(OutboxOrderingMode mode) {
    return new InMemoryOutboxStore(
        Clock.systemUTC(), InMemoryOutboxStore.DEFAULT_CLAIM_LEASE, mode);
  }

  @Override
  protected OutboxStore sameDataWithMode(OutboxStore store, OutboxOrderingMode mode) {
    return ((InMemoryOutboxStore) store).withOrderingMode(mode);
  }

  @Override
  protected int retentionDeleteBatchSize() {
    return InMemoryRetention.DELETE_BATCH_SIZE;
  }

  /** {@link OutboxStoreValueContract} on the same store. */
  @Nested
  class StoredValues extends OutboxStoreValueContract {
    @Override
    protected OutboxStore newStore(OutboxOrderingMode mode) {
      return InMemoryOutboxStoreContractTest.this.newStore(mode);
    }
  }
}
