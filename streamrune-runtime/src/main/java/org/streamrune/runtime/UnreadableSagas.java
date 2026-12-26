package org.streamrune.runtime;

import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.Set;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.streamrune.core.saga.SagaId;
import org.streamrune.core.saga.SagaStateSerializationException;
import org.streamrune.core.types.LogSanitizer;
import org.streamrune.core.types.SagaType;

/**
 * The sagas a poll loop selects and cannot read: the stored state does not convert to the state
 * class of the running release, such as an enum constant this release does not know. The {@link
 * SagaTimeoutRunner} and the {@link SagaCompensationRetrySweeper} each keep one.
 *
 * <p>Such a row stays selected, and first, for as long as it is unreadable: nothing here writes it.
 * It is not faulted, because during a rolling deployment another replica may read it, and so may
 * this one after a rollback or a fix. What this class does is keep it from standing in front of the
 * other sagas of its type: the loop asks its store for that many rows more and reads past the rows
 * named here.
 *
 * <p><b>What a cycle costs.</b> At most one batch of the remembered sagas is loaded again, those
 * whose last load is the longest ago first, so each is tried again within a bounded number of
 * cycles and one that has become readable is acted on. At most {@value #NEW_BATCHES_PER_CYCLE}
 * batches of sagas found unreadable for the first time are loaded; the next cycle starts behind
 * them. At most {@value #MAX_REMEMBERED} are remembered; the query of the loop grows no further,
 * and an unreadable saga beyond them takes a place in it like any other.
 *
 * <p>Only a failure no retry can change makes a saga unreadable ({@link
 * SagaStateConversion#isDeterministic}): a key store that does not answer is an outage, and the
 * loop meets the saga again on its next cycle.
 *
 * <p>Thread-safe: the claims of a page run in parallel.
 */
final class UnreadableSagas {

  /** The most sagas remembered. */
  static final int MAX_REMEMBERED = 1_000;

  /** How many batches of sagas found unreadable for the first time one cycle loads. */
  static final int NEW_BATCHES_PER_CYCLE = 10;

  private static final Logger LOG = LoggerFactory.getLogger(UnreadableSagas.class);

  private final SagaType sagaType;
  private final String consequence;
  private final int batchSize;
  private final FailureLogLimiter reports = new FailureLogLimiter();

  /** The sagas whose latest load failed, the one loaded the longest ago first. */
  private final LinkedHashSet<SagaId> remembered = new LinkedHashSet<>();

  /** The remembered sagas this cycle does not load, or has loaded. */
  private final Set<SagaId> skipped = new HashSet<>();

  /** The remembered sagas the store returned in this cycle. */
  private final Set<SagaId> met = new HashSet<>();

  /** The sagas found unreadable for the first time in this cycle. */
  private int found;

  /** The sagas this cycle loaded in vain and did not remember, for want of room. */
  private int beyondTheBound;

  private SagaStateSerializationException latestFailure;

  /**
   * @param consequence what does not happen to an unreadable saga, for the WARN
   * @param batchSize the batch size of the loop
   */
  UnreadableSagas(SagaType sagaType, String consequence, int batchSize) {
    this.sagaType = sagaType;
    this.consequence = consequence;
    this.batchSize = batchSize;
  }

  /** Starts a cycle: all but the first batch of the remembered sagas are read past in it. */
  synchronized void beginCycle() {
    met.clear();
    skipped.clear();
    found = 0;
    beyondTheBound = 0;
    remembered.stream().skip(batchSize).forEach(skipped::add);
  }

  /** Whether the cycle reads past a saga the store returned. */
  synchronized boolean readPast(SagaId sagaId) {
    if (remembered.contains(sagaId)) {
      met.add(sagaId);
    }
    return skipped.contains(sagaId);
  }

  /**
   * Remembers a saga whose load failed.
   *
   * @return {@code false} when the failure can pass; {@code true} also when {@value
   *     #MAX_REMEMBERED} are remembered already and this one is only counted
   */
  synchronized boolean remember(SagaId sagaId, SagaStateSerializationException failure) {
    if (!SagaStateConversion.isDeterministic(failure)) {
      return false;
    }
    latestFailure = failure;
    if (remembered.remove(sagaId)) {
      remembered.add(sagaId); // loaded just now: the last one to be loaded again
    } else if (remembered.size() < MAX_REMEMBERED) {
      remembered.add(sagaId);
      found++;
    } else {
      beyondTheBound++;
      return true;
    }
    met.add(sagaId);
    skipped.add(sagaId); // once per cycle
    LOG.debug(
        "Saga {} of type {} cannot be read",
        LogSanitizer.sanitizeForLog(sagaId.value()),
        sagaType.value(),
        failure);
    return true;
  }

  /** Whether the latest load of a saga failed. */
  synchronized boolean contains(SagaId sagaId) {
    return remembered.contains(sagaId);
  }

  /** Forgets a saga whose load succeeded. */
  synchronized void forget(SagaId sagaId) {
    remembered.remove(sagaId);
  }

  /** The sagas remembered: how many rows more the loop asks its store for. */
  synchronized int count() {
    return remembered.size();
  }

  /** The sagas found unreadable for the first time in this cycle. */
  synchronized int foundThisCycle() {
    return found;
  }

  /** Whether the cycle may load further sagas behind the unreadable ones it found. */
  synchronized boolean maySearchOn() {
    return (long) found + beyondTheBound < (long) NEW_BATCHES_PER_CYCLE * batchSize;
  }

  /**
   * Ends a cycle that ran its course: forgets the sagas the store did not return, which another
   * writer ended or deleted, and reports those left, the first time and then at most once per
   * {@value FailureLogLimiter#INTERVAL_MINUTES} minutes.
   */
  void endCycle() {
    int count;
    boolean more;
    SagaStateSerializationException failure;
    synchronized (this) {
      remembered.retainAll(met);
      count = remembered.size();
      if (count == 0) {
        return;
      }
      more = beyondTheBound > 0;
      failure = latestFailure;
    }
    reports.count();
    if (reports.claim() == 0) {
      return;
    }
    String latest =
        failure.sagaId() == null
            ? "unknown"
            : LogSanitizer.sanitizeForLog(failure.sagaId().value());
    LOG.warn(
        "{}{} saga(s) of type {} cannot be read by this release: {}. The rows are left as they are"
            + " and the other sagas of the type go on. Deploy a release that reads the stored"
            + " state; each of them is then acted on by a later cycle. This line is written at most"
            + " once per {} minutes. The latest failure, of saga {}:",
        more ? "More than " : "",
        count,
        sagaType.value(),
        consequence,
        FailureLogLimiter.INTERVAL_MINUTES,
        latest,
        failure);
  }

  /** Forgets every saga: the loop does not lead here, and another process reads them. */
  synchronized void clear() {
    remembered.clear();
    skipped.clear();
    met.clear();
  }
}
