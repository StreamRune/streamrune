package org.streamrune.core.crypto;

/**
 * Thrown by {@link CryptoEngine#decrypt(org.streamrune.core.types.SubjectId, byte[]) decrypt} when
 * the key of a value was erased (crypto-shredded).
 *
 * <p>Readers store {@code [REDACTED]} for it, so an engine throws it only when it holds a record of
 * the erasure. A key that is missing without one is a {@link CryptoOperationException}.
 */
public class KeyNotFoundException extends RuntimeException {

  public KeyNotFoundException(String message) {
    super(message);
  }

  public KeyNotFoundException(String message, Throwable cause) {
    super(message, cause);
  }
}
