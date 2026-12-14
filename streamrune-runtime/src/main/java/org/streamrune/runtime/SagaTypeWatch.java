package org.streamrune.runtime;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Collections;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Supplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Watches the saga types the stores hold while the process runs, for the rows the startup check
 * ({@link SagaTypeOwnership#requireNoUnclaimedRows}) refuses: sagas that are not over, or saga dead
 * letters, of a saga type no driver of the process drives, that the list of other services' types
 * leaves out and whose lease no other holder holds live. At startup such a type refuses the start;
 * a type a process of another release drove when this process started is stranded once that process
 * stops, and this watch is what reports it without a restart.
 *
 * <p>Built by {@link SagaTypeOwnership#watchUnclaimedRows}. It reads what the startup check reads —
 * the stored saga types, and for a type nothing drives its counts and its lease — on the thread
 * that asks ({@link #refreshIfDue()}), at most once per {@link #INTERVAL}: the integrations
 * register it with the {@link BackgroundRelayHealthContributor} as the component {@code
 * saga-types}, so it is computed when the health is read, and a process whose health is never read
 * reads nothing. A type is reported stranded ({@link #stranded()}) once two reads in a row find it
 * stranded, so the gap of a lease hand-over between two replicas of another release, which one read
 * can meet, raises nothing; a read that finds nothing stranded clears it at once. The component is
 * {@code DEGRADED} while a type is reported stranded, with the types in its details, or while the
 * latest read failed ({@link #consecutiveFailures()}). The stranded types are logged at ERROR when
 * they change, with what to do; a failed read at WARN once per run of failures.
 */
public final class SagaTypeWatch {

  private static final Logger LOG = LoggerFactory.getLogger(SagaTypeWatch.class);

  /** How often the watch reads the stores at most. */
  public static final Duration INTERVAL = Duration.ofMinutes(1);

  private final Supplier<Map<String, String>> read;
  private final Clock clock;
  private final Duration interval;
  private final ReentrantLock reading = new ReentrantLock();

  private volatile Set<String> stranded = Set.of();
  // Guarded by reading: what the latest read found stranded.
  private Set<String> lastRead = Set.of();
  private volatile int consecutiveFailures;
  private volatile Instant due;

  /**
   * @param read the read of the stranded types, each with what waits under it
   * @param clock the clock the interval is measured on
   * @param interval the least time between two reads
   */
  SagaTypeWatch(Supplier<Map<String, String>> read, Clock clock, Duration interval) {
    this.read = Objects.requireNonNull(read, "read");
    this.clock = Objects.requireNonNull(clock, "clock");
    this.interval = Objects.requireNonNull(interval, "interval");
    // The startup check has just read the stores: the first read is one interval later.
    this.due = clock.instant().plus(interval);
  }

  /**
   * The saga types reported stranded, in name order: two reads in a row found their sagas that are
   * not over, or their saga dead letters, waiting while nothing drives them. Empty until then.
   */
  public Set<String> stranded() {
    return stranded;
  }

  /** The reads that failed in a row; {@code 0} after a read that succeeded. */
  public int consecutiveFailures() {
    return consecutiveFailures;
  }

  /**
   * Reads the stores when the interval since the latest read has passed. A read in progress on
   * another thread is not waited for: the caller sees the latest result.
   */
  public void refreshIfDue() {
    if (clock.instant().isBefore(due) || !reading.tryLock()) {
      return;
    }
    try {
      if (clock.instant().isBefore(due)) {
        return;
      }
      refresh();
    } finally {
      due = clock.instant().plus(interval);
      reading.unlock();
    }
  }

  private void refresh() {
    Map<String, String> found;
    try {
      found = read.get();
    } catch (RuntimeException failed) {
      if (consecutiveFailures++ == 0) {
        LOG.warn(
            "The saga types the saga stores hold cannot be read; the health component saga-types"
                + " reports DEGRADED until a read succeeds",
            failed);
      }
      return;
    }
    consecutiveFailures = 0;
    Set<String> now = new TreeSet<>(found.keySet());
    Set<String> previous = lastRead;
    lastRead = now;
    if (now.equals(stranded) || (!now.isEmpty() && !now.equals(previous))) {
      // unchanged, or not yet found by two reads in a row
      return;
    }
    if (now.isEmpty()) {
      LOG.info("No saga type the saga stores hold is stranded any more");
    } else {
      LOG.error(
          "The saga stores hold sagas that are not over, or saga dead letters, of saga types"
              + " nothing drives: {}. No SagaRunner of this application drives them, no other"
              + " process holds their lease live, and {} does not list them, so no runner"
              + " delivers their replies, compensates them or replays their dead letters, and the"
              + " next start of this application is refused. Start the release that drives them"
              + " and drain them, or list them in {} once this application runs the saga's"
              + " subscription under its own name (a rename renames the subscription with the"
              + " saga); see {}.",
          found,
          SagaTypeOwnership.OTHER_SERVICE_TYPES_PROPERTY,
          SagaTypeOwnership.OTHER_SERVICE_TYPES_PROPERTY,
          SagaTypeOwnership.RUNBOOK);
    }
    stranded = Collections.unmodifiableSet(now);
  }
}
