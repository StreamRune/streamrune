package org.streamrune.postgres;

import java.time.Duration;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import org.streamrune.core.EventStoreException;
import org.streamrune.core.StreamRuneMetrics;
import org.streamrune.runtime.GuardedMetrics;

/**
 * Bounds the appends one store has in the database at a time. All of them need the row of {@code
 * global_offset_sequence}, so more of them would only queue there, each with a connection of the
 * application's pool.
 *
 * <p>The permit is taken before a connection is borrowed and given back when the append's outcome
 * is known and its connection is returned: it covers no serialization and no NOTIFY. Waiting
 * appends get a permit in the order they came.
 *
 * <p>The wait is recorded while the permit is held, before anything is sent: a fatal error of the
 * collector then fails an append that stored nothing. A slow collector therefore shortens the
 * permits' throughput, and an append made from inside the collector's callback can wait for its own
 * thread's permit until the deadline.
 */
final class AppendPermits {

  /** The default number of permits. */
  static final int DEFAULT = 4;

  private final Semaphore semaphore;
  private final StreamRuneMetrics metrics;

  /**
   * Creates the permits of one store.
   *
   * @param permits how many appends may be in the database at a time, at least 1
   * @param metrics records each wait; guarded here, so a defect in it fails no append
   */
  AppendPermits(int permits, StreamRuneMetrics metrics) {
    this.semaphore = new Semaphore(permits, true);
    this.metrics = GuardedMetrics.of(metrics, PostgresEventStore.class.getName());
  }

  /**
   * Returns {@code permits}, a configured number of permits.
   *
   * @throws IllegalArgumentException if it is less than 1
   */
  static int requireValid(int permits) {
    if (permits < 1) {
      throw new IllegalArgumentException(
          "maxConcurrentAppends must be at least 1; got: " + permits);
    }
    return permits;
  }

  /**
   * Waits for a permit. The caller owes one {@link #release()} once this returned, and none when it
   * threw.
   *
   * <p>Only a wait is interruptible: a free permit is taken also by a thread that carries the
   * interrupt status.
   *
   * @param deadline ends the wait; once expired, a free permit is not taken either
   * @param shownStream the stream, already sanitized for a message
   * @throws EventStoreException if the deadline passed, or the thread was interrupted while it
   *     waited (its interrupt status is set again)
   */
  void acquire(AppendDeadline deadline, String shownStream) {
    long start = System.nanoTime();
    boolean acquired;
    try {
      acquired = !deadline.expired() && (takeFree() || await(deadline));
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
      record(start, false);
      throw new EventStoreException(
          "Append to stream '" + shownStream + "' was interrupted waiting for an append permit",
          interrupted);
    }
    record(start, acquired);
    if (!acquired) {
      throw new EventStoreException(
          "Append to stream '"
              + shownStream
              + "' gave up after "
              + deadline.millis()
              + " ms waiting for an append permit");
    }
  }

  /** Takes a free permit that no one waits for. */
  private boolean takeFree() {
    return !semaphore.hasQueuedThreads() && semaphore.tryAcquire();
  }

  private boolean await(AppendDeadline deadline) throws InterruptedException {
    return semaphore.tryAcquire(deadline.remainingNanos(), TimeUnit.NANOSECONDS);
  }

  /**
   * Records the wait that began at {@code start}. The guard lets a {@link VirtualMachineError} out;
   * a permit just taken is given back then.
   */
  private void record(long start, boolean acquired) {
    boolean recorded = false;
    try {
      metrics.recordAppendPermitWait(Duration.ofNanos(System.nanoTime() - start));
      recorded = true;
    } finally {
      if (acquired && !recorded) {
        release();
      }
    }
  }

  /** Gives one permit back. */
  void release() {
    semaphore.release();
  }

  /** How many permits are free. */
  int available() {
    return semaphore.availablePermits();
  }

  /** How many appends wait for a permit. */
  int waiting() {
    return semaphore.getQueueLength();
  }
}
