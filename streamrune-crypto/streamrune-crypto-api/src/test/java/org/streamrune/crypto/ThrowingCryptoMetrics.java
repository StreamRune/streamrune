package org.streamrune.crypto;

import java.util.concurrent.atomic.AtomicInteger;
import org.streamrune.core.StreamRuneMetrics;

/**
 * Metrics whose crypto samples all throw the given throwable, checked ones included, as a defective
 * implementation or a registry that refuses a sample does.
 */
final class ThrowingCryptoMetrics implements StreamRuneMetrics {

  private final Throwable failure;
  final AtomicInteger calls = new AtomicInteger();

  ThrowingCryptoMetrics(Throwable failure) {
    this.failure = failure;
  }

  @Override
  public void recordEncryptSelfCheckFailed() {
    fail();
  }

  @Override
  public void recordDecryptRetried(String outcome) {
    fail();
  }

  @Override
  public void recordSubjectRedacted() {
    fail();
  }

  @Override
  public void recordSystemicKeyStoreFailure() {
    fail();
  }

  private void fail() {
    calls.incrementAndGet();
    ThrowingCryptoMetrics.<RuntimeException>sneakyThrow(failure);
  }

  @SuppressWarnings("unchecked")
  private static <T extends Throwable> void sneakyThrow(Throwable t) throws T {
    throw (T) t;
  }
}
