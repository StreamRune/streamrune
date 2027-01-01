package org.streamrune.runtime;

/**
 * A command sent again under its key found no inbox row at a time when the inbox may have pruned
 * it: the command may have been applied, and nothing of this dispatch was. {@link
 * DeadLetterRetryRunner} answers it as a stale entry, and a saga as a stale key.
 */
final class ReplayOutlivedItsKeyException extends RuntimeException {

  private static final long serialVersionUID = 1L;

  ReplayOutlivedItsKeyException() {
    super(
        "The command was sent again and waited past the command-inbox retention window, and the"
            + " inbox has no row under its key: the command may have been applied before, so it is"
            + " not run");
  }

  /** Whether {@code failure} is this refusal, or a decorator's exception around it. */
  static boolean isCauseOf(Throwable failure) {
    Throwable cause = failure;
    for (int depth = 0; cause != null && depth < 16; depth++) {
      if (cause instanceof ReplayOutlivedItsKeyException) {
        return true;
      }
      cause = cause.getCause();
    }
    return false;
  }
}
