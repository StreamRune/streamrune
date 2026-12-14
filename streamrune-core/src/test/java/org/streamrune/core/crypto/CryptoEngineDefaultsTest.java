package org.streamrune.core.crypto;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.junit.jupiter.api.Test;
import org.streamrune.core.types.SubjectId;

/** The default methods of {@link CryptoEngine}, for an engine that overrides none of them. */
class CryptoEngineDefaultsTest {

  private final CryptoEngine engine =
      new CryptoEngine() {
        @Override
        public byte[] encrypt(SubjectId subjectId, byte[] plaintext) {
          return plaintext;
        }

        @Override
        public byte[] decrypt(SubjectId subjectId, byte[] ciphertext) {
          return ciphertext;
        }

        @Override
        public void deleteKey(SubjectId subjectId) {}

        @Override
        public boolean isKeyAvailable(SubjectId subjectId) {
          return true;
        }
      };

  @Test
  void afterErasureDoesNothingByDefault() {
    assertDoesNotThrow(() -> engine.afterErasure(SubjectId.of("gone")));
  }

  @Test
  void maxCiphertextLengthAllows1024BytesBeyondThePlaintextByDefault() {
    assertEquals(1024, engine.maxCiphertextLength(0));
    assertEquals(1_000_000 + 1024, engine.maxCiphertextLength(1_000_000));
  }

  @Test
  void afterErasureRefusesANullSubject() {
    assertThrows(IllegalArgumentException.class, () -> engine.afterErasure(null));
  }
}
