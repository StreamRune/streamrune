package org.streamrune.test;

import org.junit.jupiter.api.Nested;
import org.streamrune.core.crypto.CryptoEngine;

/** {@link InMemoryCryptoEngine} against the shared key-store contract (heap-only: not durable). */
class InMemoryCryptoEngineContractTest extends CryptoKeyStoreContract {

  @Override
  protected CryptoEngine newEngine() {
    return new InMemoryCryptoEngine();
  }

  @Override
  protected boolean durable() {
    return false;
  }

  @Override
  protected CryptoEngine sameKeysNewInstance(CryptoEngine engine) {
    throw new UnsupportedOperationException("not durable");
  }

  /** {@link CryptoKeyStoreSubjectContract} on the same engine. */
  @Nested
  class Subjects extends CryptoKeyStoreSubjectContract {
    @Override
    protected CryptoEngine newEngine() {
      return InMemoryCryptoEngineContractTest.this.newEngine();
    }
  }

  /** {@link CryptoKeyStoreMissingKeyContract} on the same engine. */
  @Nested
  class MissingKeys extends CryptoKeyStoreMissingKeyContract {
    @Override
    protected CryptoEngine newEngine() {
      return InMemoryCryptoEngineContractTest.this.newEngine();
    }
  }
}
