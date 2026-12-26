package org.streamrune.core.crypto;

/**
 * Base exception for crypto engine operation failures.
 *
 * <p>This exception is thrown when an encryption, decryption, key generation, or key storage
 * operation fails, and when a key is missing without a record of its erasure. Thrown as this type
 * and not as a subtype, it reads as a failure that a later attempt can heal: readers retry and
 * store nothing.
 */
public class CryptoOperationException extends RuntimeException {

  public CryptoOperationException(String message) {
    super(message);
  }

  public CryptoOperationException(String message, Throwable cause) {
    super(message, cause);
  }
}
