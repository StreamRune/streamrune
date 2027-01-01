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

  /**
   * Creates an exception with the given message.
   *
   * @param message the detail message
   */
  public CryptoOperationException(String message) {
    super(message);
  }

  /**
   * Creates an exception with the given message and cause.
   *
   * @param message the detail message
   * @param cause the cause of the failure
   */
  public CryptoOperationException(String message, Throwable cause) {
    super(message, cause);
  }
}
