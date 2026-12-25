package org.streamrune.test;

import org.streamrune.core.projection.OffsetStore;

/**
 * The contract of recorded starts against {@link InMemoryProjectionRepository}, the offset store of
 * a {@code TRANSACTIONAL_LOCAL} runner whose processor is the same repository.
 */
class InMemoryProjectionRepositoryStartContractTest extends OffsetStoreStartContract {
  @Override
  protected OffsetStore newStore() {
    return new InMemoryProjectionRepository();
  }
}
