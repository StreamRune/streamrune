package org.streamrune.core;

/** Thrown when a command is rejected because the circuit breaker is OPEN or HALF_OPEN. */
public class CircuitBreakerOpenException extends RuntimeException {

  /**
   * Creates an exception with the given message.
   *
   * @param message the detail message
   */
  public CircuitBreakerOpenException(String message) {
    super(message);
  }
}
