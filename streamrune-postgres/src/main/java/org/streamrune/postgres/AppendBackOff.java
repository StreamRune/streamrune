package org.streamrune.postgres;

import java.time.Duration;
import java.util.function.Consumer;
import java.util.random.RandomGenerator;
import org.streamrune.core.EventStoreException;

/**
 * The pauses of an append that waits for a lock another transaction holds. The flight never waits
 * for the lock: it is refused, and sent again after a pause. During a pause the append holds
 * nothing, neither a permit nor a connection nor a lock.
 *
 * <p>The pauses double from 1 ms to 50 ms. Each is shortened by a random part of up to its half, so
 * that appends refused together are not sent again together. None ends past the append's deadline.
 *
 * <p>A pause is a wait, so an interrupt ends it, and a thread that carries the interrupt status
 * does not wait at all: its append gives up after the one flight that was refused.
 *
 * <p>One instance belongs to one append, on its thread.
 */
final class AppendBackOff {

  private static final long FIRST_NANOS = 1_000_000L;
  private static final long LONGEST_NANOS = 50_000_000L;

  private final AppendDeadline deadline;
  private final RandomGenerator random;
  private final Consumer<Duration> sleep;

  /** The next pause before its jitter. */
  private long next = FIRST_NANOS;

  /**
   * Creates the pauses of one append.
   *
   * @param deadline the append's
   * @param random the source of the jitter
   * @param sleep lets the calling thread sleep; an interrupt ends the sleep and stays set ({@link
   *     #sleep(Duration)})
   */
  AppendBackOff(AppendDeadline deadline, RandomGenerator random, Consumer<Duration> sleep) {
    this.deadline = deadline;
    this.random = random;
    this.sleep = sleep;
  }

  /** Lets the calling thread sleep for {@code time}; an interrupt ends the sleep and stays set. */
  static void sleep(Duration time) {
    try {
      Thread.sleep(time);
    } catch (InterruptedException _) {
      Thread.currentThread().interrupt();
    }
  }

  /**
   * Waits before the flight is sent again. Returns only while the deadline has not passed and the
   * thread is not interrupted.
   *
   * @param waitingFor what the append waits for, for the message
   * @param shownStream the stream, already sanitized for a message
   * @throws EventStoreException if the deadline passed, or the thread is interrupted (its interrupt
   *     status stays set); the append stored nothing
   */
  void pause(String waitingFor, String shownStream) {
    long left = deadline.remainingNanos();
    if (left > 0) {
      sleep.accept(Duration.ofNanos(Math.min(left, jittered())));
    }
    if (Thread.currentThread().isInterrupted()) {
      throw new EventStoreException(
          "Append to stream '" + shownStream + "' was interrupted waiting for " + waitingFor,
          new InterruptedException());
    }
    if (deadline.expired()) {
      throw new EventStoreException(
          "Append to stream '"
              + shownStream
              + "' gave up after "
              + deadline.millis()
              + " ms waiting for "
              + waitingFor);
    }
  }

  /** The next pause: between its half and the whole of it. */
  private long jittered() {
    long full = next;
    next = Math.min(2 * full, LONGEST_NANOS);
    return full / 2 + (long) (random.nextDouble() * (full / 2));
  }
}
