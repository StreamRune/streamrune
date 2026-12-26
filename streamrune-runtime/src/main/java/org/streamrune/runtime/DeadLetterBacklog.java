package org.streamrune.runtime;

import java.time.Duration;
import java.util.function.LongSupplier;
import org.slf4j.Logger;
import org.streamrune.core.StreamRuneMetrics;
import org.streamrune.core.projection.ProjectionDeadLetterStore;

/**
 * The backlog of one projection dead-letter store, sampled by every runner over that store. The
 * count covers all projections, so one sample serves all of them: without the interval, each
 * projection would count the whole table once a second.
 */
final class DeadLetterBacklog {

  /** The shortest time between two samples that no dead-letter write asks for. */
  static final Duration INTERVAL = Duration.ofSeconds(10);

  /** The shortest time between two samples that dead-letter writes ask for. */
  private static final Duration AFTER_WRITE = Duration.ofSeconds(1);

  private final ProjectionDeadLetterStore store;
  private final long intervalNanos;
  private final LongSupplier nanoTime;

  /** When the next sample is due, on {@link #nanoTime}; guarded by {@code this}. */
  private long due;

  /** When a dead-letter write may ask for the next one; guarded by {@code this}. */
  private long dueAfterWrite;

  /** Whether an entry was written that no sample has counted; guarded by {@code this}. */
  private boolean uncounted;

  // Set false the first time countPending() throws UnsupportedOperationException (a store that does
  // not support counting), so the gauge degrades without retrying every cycle.
  private volatile boolean supported = true;

  /**
   * @param store the store; {@code null} when none is wired, which samples nothing
   */
  DeadLetterBacklog(ProjectionDeadLetterStore store) {
    this(store, INTERVAL, System::nanoTime);
  }

  DeadLetterBacklog(ProjectionDeadLetterStore store, Duration interval, LongSupplier nanoTime) {
    this.store = store;
    this.intervalNanos = interval.toNanos();
    this.nanoTime = nanoTime;
    this.due = nanoTime.getAsLong();
    this.dueAfterWrite = due;
  }

  /** Whether the interval has passed; the caller that is told so takes the sample. */
  synchronized boolean isDue() {
    return nanoTime.getAsLong() - due >= 0 && claim();
  }

  /**
   * Whether a caller that wrote an entry takes a sample: not within a second of the last write that
   * took one, since a run of failing batches would count a growing table once for each. The entry
   * is then left for {@link #isDue} a second later, or for {@link #hasUncounted}.
   */
  synchronized boolean isDueAfterWrite() {
    long now = nanoTime.getAsLong();
    if (now - dueAfterWrite >= 0) {
      dueAfterWrite = now + AFTER_WRITE.toNanos();
      return claim();
    }
    uncounted = true;
    due = dueAfterWrite;
    return false;
  }

  /** Whether an entry is not counted yet; the caller that is told so takes the sample. */
  synchronized boolean hasUncounted() {
    return uncounted && claim();
  }

  private boolean claim() {
    due = nanoTime.getAsLong() + intervalNanos;
    uncounted = false;
    return true;
  }

  /** Counts the store's entries into {@code metrics}; a failure is logged to {@code logger}. */
  void sample(StreamRuneMetrics metrics, Logger logger) {
    if (store == null || !supported) {
      return;
    }
    try {
      metrics.recordProjectionDeadLetterBacklog(store.countPending());
    } catch (UnsupportedOperationException _) {
      supported = false;
      logger.debug(
          "ProjectionDeadLetterStore {} does not support countPending(); projection dead-letter"
              + " backlog gauge disabled",
          store.getClass().getSimpleName());
    } catch (RuntimeException e) {
      logger.warn("Failed to sample projection dead-letter backlog this cycle: {}", e.getMessage());
    }
  }
}
