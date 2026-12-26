package org.streamrune.runtime;

/**
 * Holds a pending interrupt of the calling thread back while a block records what has happened: a
 * dead-letter entry, an audit row, a snapshot, the release of a lock.
 *
 * <p>On a virtual thread a socket call fails while the interrupt flag is set. A write to the
 * database then either does not reach it, or is committed there while the caller reads a failure. A
 * block under {@link #hold()} starts with the flag clear, and the thread is interrupted again when
 * the block ends, so the caller still sees the interrupt. The block is not cut short: it lasts as
 * long as the pool's and the driver's timeouts allow. An interrupt that arrives inside the block is
 * not held.
 *
 * <p>A thread whose interrupts come from one known owner uses {@link InterruptDeferral}, which also
 * holds an interrupt that arrives inside the block.
 */
enum HeldInterrupt implements AutoCloseable {
  /** The thread was not interrupted when the block started. */
  NONE,
  /** The thread was interrupted; {@link #close()} interrupts it again. */
  PENDING;

  /** Clears the calling thread's interrupt flag and remembers it. */
  static HeldInterrupt hold() {
    return Thread.interrupted() ? PENDING : NONE;
  }

  /** Sets the calling thread's interrupt flag again when one was held. */
  @Override
  public void close() {
    if (this == PENDING) {
      Thread.currentThread().interrupt();
    }
  }
}
