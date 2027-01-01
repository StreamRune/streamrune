package org.streamrune.core;

/** Thrown when a command is rejected because the caller lacks the required authorization. */
public class AuthorizationException extends DomainException {

  /**
   * Creates an exception with the given message.
   *
   * @param message the detail message
   */
  public AuthorizationException(String message) {
    super(message);
  }
}
