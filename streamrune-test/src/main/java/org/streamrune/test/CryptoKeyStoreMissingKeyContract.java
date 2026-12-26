package org.streamrune.test;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.streamrune.core.crypto.CryptoEngine;
import org.streamrune.core.crypto.CryptoOperationException;
import org.streamrune.core.crypto.KeyNotFoundException;
import org.streamrune.core.crypto.SubjectForgottenException;
import org.streamrune.core.types.SubjectId;

/**
 * What a {@link CryptoEngine} that keeps per-subject keys answers when a key is missing, beside
 * {@link CryptoKeyStoreContract}: {@link KeyNotFoundException}, which readers store as {@code
 * [REDACTED]}, only where an erasure is on record. A key that is missing without such a record is
 * lost, or the engine looks at the wrong or an empty key store. That is the bare {@link
 * CryptoOperationException}, which readers retry.
 *
 * <p>To run it on an engine of your own, extend it and implement {@link #newEngine()} as for {@link
 * CryptoKeyStoreContract}. The shipped engines run it, except AWS KMS, whose one shared key has no
 * missing per-subject key.
 */
public abstract class CryptoKeyStoreMissingKeyContract {

  /** For a subclass that supplies the engine under test through the hooks. */
  protected CryptoKeyStoreMissingKeyContract() {}

  /**
   * An engine over key storage that holds no key or tombstone for the subject ids the tests use.
   *
   * @return the engine under test
   */
  protected abstract CryptoEngine newEngine();

  /**
   * Whether a subject can be registered again after an erasure and its values say which of its keys
   * they were written under (filesystem, PostgreSQL, SQLite, in memory: yes; Vault: no). Return
   * {@code false} for an engine that refuses the reinstate or cannot tell the keys apart; the cases
   * that reinstate a subject are then skipped.
   *
   * @return whether the reinstate cases run
   */
  protected boolean reinstatesAfterAnErasure() {
    return true;
  }

  /** A subject the store has never seen is not erased, and reading its value creates no key. */
  @Test
  public void aKeyThatWasNeverThereIsNotAnErasure() {
    CryptoEngine engine = newEngine();
    SubjectId neverKeyed = subject();
    byte[] value = engine.encrypt(subject(), bytes("pii"));

    assertLost(engine, neverKeyed, value);
    assertFalse(engine.isKeyAvailable(neverKeyed), "decrypt must not create a key");
  }

  /** The way out for a key that is lost for good: the forget records the erasure. */
  @Test
  public void aForgetTurnsAMissingKeyIntoAnErasure() {
    CryptoEngine engine = newEngine();
    SubjectId subject = subject();
    byte[] value = engine.encrypt(subject(), bytes("pii"));
    assertLost(engine, subject, value);

    engine.deleteKey(subject);

    assertThrows(KeyNotFoundException.class, () -> engine.decrypt(subject, value));
    assertThrows(SubjectForgottenException.class, () -> engine.encrypt(subject, bytes("new")));
  }

  /** An erased subject keeps reading as erased between its reinstate and its next key. */
  @Test
  public void anErasedValueStaysErasedAfterTheReinstate() {
    assumeTrue(reinstatesAfterAnErasure());
    CryptoEngine engine = newEngine();
    SubjectId subject = subject();
    byte[] erased = engine.encrypt(subject, bytes("pii"));
    engine.deleteKey(subject);
    engine.reinstate(subject);

    assertThrows(KeyNotFoundException.class, () -> engine.decrypt(subject, erased));

    engine.encrypt(subject, bytes("new"));
    assertThrows(KeyNotFoundException.class, () -> engine.decrypt(subject, erased));
  }

  /** The record of one erasure does not cover a value written under a later key. */
  @Test
  public void aLaterKeyThatIsMissingIsNotCoveredByAnEarlierErasure() {
    assumeTrue(reinstatesAfterAnErasure());
    CryptoEngine engine = newEngine();
    SubjectId subject = subject();
    engine.encrypt(subject, bytes("pii"));
    engine.deleteKey(subject);
    engine.reinstate(subject);
    SubjectId other = subject();
    engine.encrypt(other, bytes("pii"));
    engine.deleteKey(other);
    engine.reinstate(other);
    byte[] writtenUnderASecondKey = engine.encrypt(other, bytes("pii"));

    assertLost(engine, subject, writtenUnderASecondKey);
  }

  /**
   * A subject whose lost key was forgotten can come back, and its old values stay erased: they are
   * never a key to wait for again, and never a value that cannot be read.
   */
  @Test
  public void aForgottenLostKeyStaysErasedAfterTheReinstate() {
    CryptoEngine engine = newEngine();
    SubjectId subject = subject();
    byte[] lost = engine.encrypt(subject(), bytes("pii"));
    assertLost(engine, subject, lost);
    engine.deleteKey(subject);
    engine.deleteKey(subject); // a repeated forget changes nothing

    if (!reinstatesAfterAnErasure()) {
      assertThrows(CryptoOperationException.class, () -> engine.reinstate(subject));
      assertThrows(KeyNotFoundException.class, () -> engine.decrypt(subject, lost));
      return;
    }
    engine.reinstate(subject);
    assertThrows(KeyNotFoundException.class, () -> engine.decrypt(subject, lost));

    byte[] written = engine.encrypt(subject, bytes("new"));
    assertThrows(KeyNotFoundException.class, () -> engine.decrypt(subject, lost));
    assertArrayEquals(bytes("new"), engine.decrypt(subject, written));

    engine.deleteKey(subject);
    engine.reinstate(subject);
    assertThrows(KeyNotFoundException.class, () -> engine.decrypt(subject, written));
    assertThrows(KeyNotFoundException.class, () -> engine.decrypt(subject, lost));
  }

  private static void assertLost(CryptoEngine engine, SubjectId subject, byte[] value) {
    RuntimeException thrown =
        assertThrows(RuntimeException.class, () -> engine.decrypt(subject, value));
    assertEquals(
        CryptoOperationException.class,
        thrown.getClass(),
        "a missing key without a record of its erasure must be retried, not redacted");
    assertFalse(thrown.getMessage().contains(subject.value()), "the message names no subject id");
  }

  private static SubjectId subject() {
    return SubjectId.of("crypto-missing-key-contract-" + UUID.randomUUID());
  }

  private static byte[] bytes(String text) {
    return text.getBytes(UTF_8);
  }
}
