package org.streamrune.runtime;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.TimeoutException;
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
 * the stored saga types, and for a type nothing drives its counts and its lease — when it is asked
 * ({@link #refreshIfDue()}), at most once per {@link #INTERVAL}: the integrations register it with
 * the {@link BackgroundRelayHealthContributor} as the component {@code saga-types}, so it is
 * computed when the health is read, and a process whose health is never read reads nothing. A type
 * is reported stranded ({@link #stranded()}) once two reads in a row find it stranded, so the gap
 * of a lease hand-over between two replicas of another release, which one read can meet, raises
 * nothing; a read that finds nothing stranded clears it at once. The component is {@code DEGRADED}
 * while a type is reported stranded, with the types in its details, or while the latest read failed
 * or has not answered within the 2 seconds a health call waits for it ({@link
 * #consecutiveFailures()}). The stranded types are logged at ERROR when they change, with what to
 * do; a failed read at WARN once per run of failures.
 */
public final class SagaTypeWatch {

  private static final Logger LOG = LoggerFactory.getLogger(SagaTypeWatch.class);

  /** How often the watch reads the stores at most. */
  public static final Duration INTERVAL = Duration.ofMinutes(1);

  private final Supplier<Map<String, String>> read;
  private final Clock clock;
  private final Duration interval;
  private final HealthReads reads;

  private volatile Set<String> stranded = Set.of();
  // Guarded by this: what the latest read that succeeded found stranded.
  private Set<String> lastRead = Set.of();
  private volatile int consecutiveFailures;
  // Guarded by this, as the numbers below: when the next read is due.
  private Instant due;
  // The reads are numbered from 1: the latest one that began, answered and counted as failed.
  private long begun;
  private long answered;
  private long failed;

  /**
   * @param read the read of the stranded types, each with what waits under it
   * @param clock the clock the interval is measured on
   * @param interval the least time between two reads
   */
  SagaTypeWatch(Supplier<Map<String, String>> read, Clock clock, Duration interval) {
    this(read, clock, interval, new HealthReads());
  }

  SagaTypeWatch(
      Supplier<Map<String, String>> read, Clock clock, Duration interval, HealthReads reads) {
    this.reads = Objects.requireNonNull(reads, "reads");
    this.read = Objects.requireNonNull(read, "read");
    this.clock = Objects.requireNonNull(clock, "clock");
    this.interval = Objects.requireNonNull(interval, "interval");
    // The startup check has just read the stores: the first read is one interval later.
    this.due = clock.instant().plus(interval);
  }

  /**
   * The saga types reported stranded, in name order: two reads in a row found their sagas that are
   * not over, or their saga dead letters, waiting while nothing drives them. Empty until then.
   *
   * @return the saga types reported stranded, in name order
   */
  public Set<String> stranded() {
    return stranded;
  }

  /**
   * The reads that failed in a row, or did not answer in time; {@code 0} after a read that
   * succeeded, also when its answer came late.
   *
   * @return the number of reads that failed in a row
   */
  public int consecutiveFailures() {
    return consecutiveFailures;
  }

  /**
   * Reads the stores when the interval since the latest read has passed, and waits 2 seconds for
   * the answer at most. The read runs on a thread of its own and goes on after that; its answer
   * counts when it comes before the next read begins. A read another caller began is not waited
   * for: the caller sees the latest result.
   */
  public void refreshIfDue() {
    long number;
    synchronized (this) {
      Instant now = clock.instant();
      if (now.isBefore(due)) {
        return;
      }
      due = now.plus(interval);
      number = ++begun;
    }
    reads.run(Map.of(this, List.of(() -> take(number, HealthReads.ask(read::get)))));
    if (!Thread.currentThread().isInterrupted()) {
      requireAnswer(number);
    }
  }

  private synchronized void requireAnswer(long number) {
    if (number == begun && answered != number) {
      failed(number, new TimeoutException("no answer within " + HealthReads.LIMIT));
    }
  }

  private void failed(long number, Throwable failure) {
    if (failed == number) {
      return; // one read, counted when its time was up
    }
    failed = number;
    if (consecutiveFailures++ == 0) {
      LOG.warn(
          "The saga types the saga stores hold cannot be read; the health component saga-types"
              + " reports DEGRADED until a read succeeds",
          failure);
    }
  }

  /** Takes the answer of a read; one that a later read has overtaken is dropped. */
  private synchronized void take(long number, HealthReads.Answer<Map<String, String>> answer) {
    if (number != begun) {
      return;
    }
    answered = number;
    if (answer.failed()) {
      failed(number, answer.failure());
      return;
    }
    Map<String, String> found = answer.value();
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
