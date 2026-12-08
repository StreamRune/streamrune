package org.streamrune.crypto.aws;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.streamrune.core.crypto.CryptoMappingException;
import org.streamrune.core.crypto.CryptoOperationException;
import org.streamrune.core.crypto.KeyNotFoundException;
import org.streamrune.core.types.SubjectId;
import org.streamrune.crypto.ForgottenSubjectStore;

/**
 * The engine reports a failure of its tombstone store by the crypto rule, whatever store the
 * application supplied: a typed verdict ({@link KeyNotFoundException}, {@code
 * SubjectForgottenException}, a {@link CryptoOperationException}) passes unchanged, anything else
 * becomes a bare {@link CryptoOperationException} with the store's failure as its cause and no raw
 * subject id in its message, so the callers read it as an outage a retry may heal.
 */
class AwsKmsCryptoEngineTombstoneStoreFailureTest {

  private static final SubjectId SUBJECT = SubjectId.of("alice@example.com");
  private static final byte[] PLAINTEXT = "secret".getBytes(StandardCharsets.UTF_8);

  private final FakeKms kms = new FakeKms();

  private AwsKmsCryptoEngine engineOver(ForgottenSubjectStore store) {
    return AwsKmsCryptoEngine.builder()
        .kmsClient(kms.client())
        .kmsKeyId("test-key-id")
        .forgottenSubjectStore(store)
        .build();
  }

  @Test
  void anUncheckedFailureOfTheStoreIsABareCryptoOperationExceptionInEveryOperation() {
    var failure = new IllegalStateException("tombstone pool closed");
    AwsKmsCryptoEngine engine = engineOver(new FailingStore(() -> failure, 0));

    assertWrapped(failure, "encrypt", () -> engine.encrypt(SUBJECT, PLAINTEXT));
    assertWrapped(failure, "decrypt", () -> engine.decrypt(SUBJECT, new byte[64]));
    assertWrapped(failure, "deleteKey", () -> engine.deleteKey(SUBJECT));
    assertWrapped(failure, "reinstate", () -> engine.reinstate(SUBJECT));
    assertWrapped(failure, "isKeyAvailable", () -> engine.isKeyAvailable(SUBJECT));
  }

  @Test
  void aStoreThatFailsOnTheReCheckAfterTheEncryptionIsABareCryptoOperationException() {
    var failure = new IllegalArgumentException("a store that refuses its own read");
    AwsKmsCryptoEngine engine = engineOver(new FailingStore(() -> failure, 1));

    assertWrapped(failure, "encrypt (re-check)", () -> engine.encrypt(SUBJECT, PLAINTEXT));
    assertFalse(engine.holdsDataKeysOf(SUBJECT), "the data key of a discarded value is not cached");
  }

  @Test
  void aTypedVerdictOrACryptoOperationExceptionOfTheStorePassesUnchanged() {
    for (RuntimeException verdict :
        new RuntimeException[] {
          new KeyNotFoundException("verdict"),
          new CryptoOperationException("the store's own outage"),
          new CryptoMappingException("the store's own mapping verdict")
        }) {
      AwsKmsCryptoEngine engine = engineOver(new FailingStore(() -> verdict, 0));
      assertSame(verdict, assertThrows(RuntimeException.class, () -> engine.deleteKey(SUBJECT)));
      assertSame(
          verdict,
          assertThrows(RuntimeException.class, () -> engine.decrypt(SUBJECT, new byte[1])));
    }
  }

  private static void assertWrapped(RuntimeException failure, String operation, Executable call) {
    CryptoOperationException thrown = assertThrows(CryptoOperationException.class, call, operation);
    assertEquals(CryptoOperationException.class, thrown.getClass(), operation + ": the bare type");
    assertSame(failure, thrown.getCause(), operation + ": the store's failure is the cause");
    assertFalse(
        thrown.getMessage().contains(SUBJECT.value()),
        operation + ": no raw subject id in " + thrown.getMessage());
  }

  /** A tombstone store whose every call after the first {@code healthyReads} reads fails. */
  private static final class FailingStore implements ForgottenSubjectStore {

    private final Supplier<RuntimeException> failure;
    private final AtomicInteger healthyReads;

    FailingStore(Supplier<RuntimeException> failure, int healthyReads) {
      this.failure = failure;
      this.healthyReads = new AtomicInteger(healthyReads);
    }

    @Override
    public boolean isForgotten(SubjectId subjectId) {
      if (healthyReads.getAndDecrement() > 0) {
        return false;
      }
      throw failure.get();
    }

    @Override
    public void forget(SubjectId subjectId) {
      throw failure.get();
    }

    @Override
    public void forget(SubjectId subjectId, Instant keyCreatedAt) {
      throw failure.get();
    }

    @Override
    public Optional<Instant> keyCreatedAt(SubjectId subjectId) {
      throw failure.get();
    }

    @Override
    public Optional<Instant> forgottenAt(SubjectId subjectId) {
      throw failure.get();
    }

    @Override
    public void reinstate(SubjectId subjectId) {
      throw failure.get();
    }
  }
}
