package org.streamrune.test;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.List;
import java.util.UUID;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.streamrune.core.crypto.CryptoEngine;
import org.streamrune.core.crypto.CryptoOperationException;
import org.streamrune.core.types.SubjectId;

/**
 * Which subject a key belongs to, for a {@link CryptoEngine} that keeps per-subject keys in its own
 * store, beside {@link CryptoKeyStoreContract}: subjects whose ids an encoder could write alike do
 * not share a key.
 *
 * <p>To run it on an engine of your own, extend it and implement {@link #newEngine()} as for {@link
 * CryptoKeyStoreContract}. The shipped engines run it as a nested class of their {@code
 * CryptoKeyStoreContract} tests.
 */
public abstract class CryptoKeyStoreSubjectContract {

  /** For a subclass that supplies the engine under test through the hook. */
  protected CryptoKeyStoreSubjectContract() {}

  /**
   * An engine over key storage that holds no key or tombstone for the subject ids the tests use.
   *
   * @return the engine under test
   */
  protected abstract CryptoEngine newEngine();

  /**
   * Subjects that differ only in a character UTF-16 writes as a surrogate pair, or that hold the
   * {@code ?} an encoder writes for a character it cannot encode, have keys of their own: erasing
   * one leaves the others readable. A subject that holds half of a pair does not reach an engine,
   * {@link SubjectId} refuses it.
   */
  @Test
  public void subjectsThatDifferInOneSupplementaryCharacterHaveKeysOfTheirOwn() {
    CryptoEngine engine = newEngine();
    String prefix = "crypto-subject-contract-" + UUID.randomUUID();
    List<SubjectId> subjects =
        Stream.of("\uD83D\uDE00", "\uD83D\uDE01", "\uD83E\uDE00", "?", "??", "\uFFFD")
            .map(last -> SubjectId.of(prefix + last))
            .toList();
    List<byte[]> ciphertexts =
        subjects.stream().map(s -> engine.encrypt(s, ("pii of " + s).getBytes(UTF_8))).toList();

    engine.deleteKey(subjects.getFirst());

    assertFalse(engine.isKeyAvailable(subjects.getFirst()));
    for (int i = 1; i < subjects.size(); i++) {
      SubjectId subject = subjects.get(i);
      byte[] ciphertext = ciphertexts.get(i);
      assertArrayEquals(("pii of " + subject).getBytes(UTF_8), engine.decrypt(subject, ciphertext));
      assertThrows(
          CryptoOperationException.class,
          () -> engine.decrypt(subject, ciphertexts.getFirst()),
          "the erased subject's text must not be readable under another key");
    }
    for (String half : List.of("\uD83D", "\uDE00")) {
      assertThrows(IllegalArgumentException.class, () -> SubjectId.of(prefix + half));
    }
  }
}
