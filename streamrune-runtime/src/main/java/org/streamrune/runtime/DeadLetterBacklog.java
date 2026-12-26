package org.streamrune.runtime;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicLong;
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

  private final ProjectionDeadLetterStore store;
  private final long intervalNanos;

  /** When the next sample is due, in {@link System#nanoTime()}. */
  private final AtomicLong due = new AtomicLong(System.nanoTime());

  // Set false the first time countPending() throws UnsupportedOperationException (a store that does
  // not support counting), so the gauge degrades without retrying every cycle.
  private volatile boolean supported = true;

  /**
   * @param store the store; {@code null} when none is wired, which samples nothing
   */
  DeadLetterBacklog(ProjectionDeadLetterStore store) {
    this(store, INTERVAL);
  }

  DeadLetterBacklog(ProjectionDeadLetterStore store, Duration interval) {
    this.store = store;
    this.intervalNanos = interval.toNanos();
  }

  /** Whether the interval has passed; the caller that is told so takes the sample. */
  boolean isDue() {
    long now = System.nanoTime();
    long at = due.get();
    return at - now <= 0 && due.compareAndSet(at, now + intervalNanos);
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
