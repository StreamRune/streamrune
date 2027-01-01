package org.streamrune.runtime;

import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.function.Supplier;
import org.slf4j.Logger;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.projection.Projection;
import org.streamrune.core.projection.ProjectionCheckpointSaveException;
import org.streamrune.core.projection.ProjectionCommitFencedException;
import org.streamrune.core.projection.ProjectionDeadLetterEntry;
import org.streamrune.core.projection.ProjectionDeadLetterStore;
import org.streamrune.core.projection.ProjectionDeliveryMode;
import org.streamrune.core.projection.ProjectionErrorClass;
import org.streamrune.core.projection.ProjectionErrorClassifier;
import org.streamrune.core.subscription.SubscriptionLeadership;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.LogSanitizer;
import org.streamrune.core.types.ProjectionName;
import org.streamrune.core.types.SubscriptionName;
import org.streamrune.runtime.jdbc.CheckpointRowHeldException;

/**
 * Applies chunks of events to one projection for one run of its runner: commits a chunk under the
 * lease, and applies the {@link FailureRule} to a chunk that fails.
 *
 * <p>{@link #applyChunk} is the whole step. It never sleeps and never reads events: it returns a
 * {@link ChunkOutcome}, and the caller waits or reads again. A failure that must end the run halts
 * it here, and from then on the consumer commits nothing.
 *
 * <p><b>Threads.</b> The chunks of one term come from one thread at a time. A term starts with
 * {@link #beginTerm}, on the thread that drives the run: before a catch-up, and before a live phase
 * whose chunks its subscription's thread applies. The start of that thread, and the runner's wait
 * for its end, order the two. When the wait is given up, the chunk in flight goes on beside the
 * next term, or after the end of the run. Such a late chunk may still commit, under the epoch of
 * the lease it began with, which the store fences. Beyond that it settles nothing: it counts for
 * the term it began in, it is not given up under a newer lease, it halts nothing, and it leaves the
 * health entry alone. The counts are guarded by short locks, none of which is held during a call of
 * a store, the projection or another part of the application.
 *
 * <p>Lines go to the runner's logger.
 */
final class ProjectionConsumer {

  private static final int MAX_FAILURE_BACKOFF_UNITS = 60;
  private static final String BACKOFF = ", backoff %dms";

  /**
   * The run a consumer works for. A live batch can outlast its run, while the same runner already
   * runs the next one: every answer is about this run, and a halt reaches no other.
   */
  interface Run {
    /** Whether this run goes on: it has not been told to stop, and has not ended. */
    boolean isRunning();

    /**
     * Puts the runner into the state ERROR and tells this run to stop. Does nothing once the run
     * has been told to stop or has ended: of a halt and a stop the first one decides how the run
     * ends.
     *
     * @param reason the text the runner reports as its last error
     * @param commitNothingMore run before the runner reads ERROR, and only when the run is halted.
     *     It may run under a lock, as the record of {@link #unlessEnded}
     * @return whether the run was halted
     */
    boolean halt(String reason, Runnable commitNothingMore);

    /** As {@link #halt(String, Runnable)}, for a halt that no chunk leads to. */
    default boolean halt(String reason) {
      return halt(reason, () -> {});
    }

    /**
     * Runs {@code record} unless this run has ended, and keeps it from ending meanwhile. For a
     * write to what the next run of the projection shares with this one. It may run under a lock,
     * so {@code record} calls no store and nothing of the application.
     */
    void unlessEnded(Runnable record);

    /** Runs {@code write} with the interrupt of a stop held back until it ends. */
    <T> T heldFromClose(Supplier<T> write);
  }

  private final ProjectionName name;
  private final SubscriptionName leaseName;
  private final Projection projection;
  private final ProjectionDeliveryMode mode;
  private final ConsumerCheckpoint checkpoint;
  private final SubscriptionLeadership leadership;
  private final Run run;
  private final FailureRule onFailure;
  private final int maxFailuresInARow;
  private final Duration failureBackoffUnit;
  private final Duration retryInitialBackoff;
  private final Duration retryMaxBackoff;
  private final ProjectionErrorClassifier classifier;
  private final ProjectionDeadLetterStore deadLetters;
  private final ProjectionRunnerMetrics metrics;
  private final SubscriptionHealthContributor health;
  private final Consumer<Throwable> errorHandler;
  private final TimeSource time;
  private final Logger logger;

  // Tells a commit rejection the re-read resolves from one that repeats at an unchanged checkpoint.
  // It lives as long as the run: a rejection of an earlier run was against that run's checkpoint.
  private final CommitRejectionTracker rejections = new CommitRejectionTracker();

  // The waits in a row for a checkpoint row another transaction holds, as the health entry counts
  // them. Kept apart from the recorded errors: those are holes in the read model and outlive the
  // lease, a wait leaves none and ends with it.
  private final AtomicInteger rowWaits = new AtomicInteger();

  // The term in progress. A chunk belongs to the one it began in, see Attempt.
  private volatile Term term = new Term(Waits.OF_THE_OUTCOME);

  // Set by the first chunk that halts the run, and returned for every chunk after it.
  private volatile ChunkOutcome.Terminal halted;

  /** Who decides how long a chunk that is to be tried again waits. */
  enum Waits {
    /** The outcome names the wait, and the caller sits it out. */
    OF_THE_OUTCOME,
    /** The caller waits by a schedule of its own, so no line names the wait of the outcome. */
    OF_THE_CALLER,
    /** As {@link #OF_THE_CALLER}, and the caller also logs the wait for a held row itself. */
    LOGGED_BY_THE_CALLER
  }

  /** The counts in a row of one term. */
  static final class Term {
    private final Waits waits;
    private BatchFailures failures = BatchFailures.NONE;
    // Failed checkpoint saves and waits for the checkpoint row.
    private int saveFailures;

    Term(Waits waits) {
      this.waits = waits;
    }

    /** The wait in the words of {@code pattern}, or nothing when the caller has its own. */
    String named(String pattern, Duration wait) {
      return waits == Waits.OF_THE_OUTCOME ? pattern.formatted(wait.toMillis()) : "";
    }

    BatchFailures failed(Exception failure) {
      // Asks the application's exception for its causes, so not under the lock.
      boolean outage = BatchFailures.isOutage(failure);
      synchronized (this) {
        failures = failures.andOne(outage);
        return failures;
      }
    }

    synchronized int notSaved() {
      return ++saveFailures;
    }

    synchronized void movedOn() {
      failures = BatchFailures.NONE;
      saveFailures = 0;
    }
  }

  /** One try of a chunk: the term it began in and the lease it began under. */
  private static final class Attempt {
    private final Term term;
    // Null until the lease was looked up, and when the lookup failed.
    private SubscriptionLeadership.Lease lease;

    Attempt(Term term) {
      this.term = term;
    }

    boolean beganUnder(SubscriptionLeadership.Lease held) {
      return lease == null || lease.epoch() == held.epoch();
    }
  }

  /**
   * @param name the projection
   * @param leaseName the name its lease is held under
   * @param projection handles the events
   * @param mode whether the projection writes in the checkpoint's transaction
   * @param checkpoint the projection's checkpoint
   * @param leadership tells whether this instance leads, and under which epoch
   * @param run the run the consumer works for
   * @param onFailure what a failed chunk leads to
   * @param maxFailuresInARow the failures in a row after which a chunk is given up or the
   *     projection halts
   * @param failureBackoffUnit the unit of the wait after a failed chunk
   * @param retryInitialBackoff the first wait after a failed checkpoint save, or for a held row
   * @param retryMaxBackoff the longest such wait
   * @param classifier tells a transient failure from poison
   * @param deadLetters the store for chunks given up under {@link FailureRule#DLQ}; {@code null}
   *     when there is none
   * @param metrics the runner's metrics
   * @param health the contributor the projection is registered with
   * @param errorHandler the application's handler, called for every failed chunk; may be {@code
   *     null}
   * @param time the clock of the durations and of the dead-letter entries
   * @param logger the runner's logger
   */
  ProjectionConsumer(
      ProjectionName name,
      SubscriptionName leaseName,
      Projection projection,
      ProjectionDeliveryMode mode,
      ConsumerCheckpoint checkpoint,
      SubscriptionLeadership leadership,
      Run run,
      FailureRule onFailure,
      int maxFailuresInARow,
      Duration failureBackoffUnit,
      Duration retryInitialBackoff,
      Duration retryMaxBackoff,
      ProjectionErrorClassifier classifier,
      ProjectionDeadLetterStore deadLetters,
      ProjectionRunnerMetrics metrics,
      SubscriptionHealthContributor health,
      Consumer<Throwable> errorHandler,
      TimeSource time,
      Logger logger) {
    this.name = name;
    this.leaseName = leaseName;
    this.projection = projection;
    this.mode = mode;
    this.checkpoint = checkpoint;
    this.leadership = leadership;
    this.run = run;
    this.onFailure = onFailure;
    this.maxFailuresInARow = maxFailuresInARow;
    this.failureBackoffUnit = failureBackoffUnit;
    this.retryInitialBackoff = retryInitialBackoff;
    this.retryMaxBackoff = retryMaxBackoff;
    this.classifier = classifier;
    this.deadLetters = deadLetters;
    this.metrics = metrics;
    this.health = health;
    this.errorHandler = errorHandler;
    this.time = time;
    this.logger = logger;
  }

  /** The run this consumer works for. */
  Run run() {
    return run;
  }

  /** The checkpoint this consumer commits to. */
  ConsumerCheckpoint checkpoint() {
    return checkpoint;
  }

  /**
   * Starts the counts of failures in a row again, and leaves a chunk still in flight behind: it
   * belongs to the term it began in. Called on the run's thread before every catch-up and every
   * live phase, and by a scheduled run when another chunk is at the checkpoint.
   */
  void beginTerm() {
    beginTerm(Waits.OF_THE_OUTCOME);
  }

  /** As {@link #beginTerm()}, for a caller that waits as {@code waits} says. */
  Term beginTerm(Waits waits) {
    var begun = new Term(waits);
    term = begun;
    return begun;
  }

  /**
   * Commits {@code chunk}, and applies the failure rule when that fails. After a {@link
   * ChunkOutcome.Terminal} it returns that same outcome and commits nothing.
   *
   * <p>An {@link Error} of the projection, and an exception of the leadership check before a
   * give-up, leave this method.
   *
   * @param chunk the events after the checkpoint, not empty
   * @return what the chunk came to
   */
  ChunkOutcome applyChunk(List<EventEnvelope> chunk) {
    return applyChunk(chunk, term);
  }

  /**
   * As {@link #applyChunk(List)}, for a chunk that was read in {@code of}. Once that term is over
   * the chunk is abandoned, also when this instance leads again: its failures are not for the lease
   * held now to settle.
   */
  ChunkOutcome applyChunk(List<EventEnvelope> chunk, Term of) {
    ChunkOutcome.Terminal haltedBefore = halted;
    if (haltedBefore != null) {
      return haltedBefore;
    }
    var attempt = new Attempt(of);
    try {
      // The chunk and its checkpoint commit run with close()'s interrupt held back: an interrupt
      // landing in them would fail the commit at the socket and hand an intact chunk to the
      // failure rule (SKIP or DLQ would then move past it). close() waits for it.
      boolean leads = run.heldFromClose(() -> commitUnderTheLease(chunk, attempt));
      if (!leads) {
        // Not a processing error: no dead letter, no backoff.
        logLeaseGone(
            attempt,
            () ->
                logger.info(
                    "Projection '{}' lost leadership before commit; abandoning batch and standing"
                        + " by",
                    name.value()));
        return new ChunkOutcome.LeaseLost();
      }
      attempt.term.movedOn();
      report(attempt, this::recordHealthSuccess);
      return new ChunkOutcome.Committed();
    } catch (ProjectionCommitFencedException fenced) {
      return commitRejected(fenced, attempt);
    } catch (CheckpointRowHeldException held) {
      // Another transaction holds the checkpoint row: a chunk whose instance froze or lost its
      // connection (this one's own among them), or a dead-letter replay. The chunk never started
      // and its events are not at fault, so this never reaches the failure rule: SKIP and DLQ
      // would give a healthy chunk up and HALT would stop the projection, all because of a
      // transaction that ends by itself or by an operator's hand.
      report(attempt, this::recordRowWait);
      Duration wait = retryBackoff(attempt.term.notSaved());
      if (attempt.term.waits != Waits.LOGGED_BY_THE_CALLER) {
        logger.warn(
            "Projection '{}' waits for its checkpoint row; reading again from the"
                + " checkpoint{}: {}",
            LogSanitizer.sanitizeForLog(name.value()),
            attempt.term.named(" after %dms", wait),
            held.getMessage());
      }
      return new ChunkOutcome.RowHeld(wait, held);
    } catch (ProjectionCheckpointSaveException saveFailed) {
      // The chunk IS applied and the checkpoint did NOT move: the offset store is unavailable, the
      // range is not poison. This never reaches the failure rule: SKIP would advance past an
      // applied chunk, DLQ would dead-letter a range that was applied, HALT would stop a healthy
      // projection.
      report(attempt, this::recordHealthError);
      Duration wait = retryBackoff(attempt.term.notSaved());
      logger.warn(
          "Projection '{}' applied the batch up to {} but the checkpoint save failed; re-reading"
              + " from the checkpoint{}: {}",
          LogSanitizer.sanitizeForLog(name.value()),
          saveFailed.offset().value(),
          attempt.term.named(" after %dms", wait),
          String.valueOf(saveFailed.getCause()));
      return new ChunkOutcome.Retry(wait, saveFailed);
    } catch (Exception e) {
      BatchFailures failures = attempt.term.failed(e);
      tellTheApplication(e);
      // Recorded BEFORE the rule: a dead-lettered or skipped chunk would otherwise leave the health
      // entry at 0 errors (UP) while the checkpoint advances past it.
      report(attempt, this::recordHealthError);
      return settle(chunk, e, failures, attempt);
    }
  }

  /**
   * Processes {@code chunk} and moves the checkpoint to its end under the lease held.
   *
   * <p>The lease is looked at first: the commit advances the checkpoint, and a stale leader that
   * regresses or races it is the split-brain the lease guards against. {@link
   * SubscriptionLeadership#NOOP} always leads, at epoch 0, which is not fenced.
   *
   * @return {@code false} when this instance does not lead; nothing was processed
   */
  private boolean commitUnderTheLease(List<EventEnvelope> chunk, Attempt attempt) {
    Optional<SubscriptionLeadership.Lease> lease = leadership.current(leaseName);
    // The term after the lease: a term ends before the next lease is asked for, so a chunk of an
    // earlier one cannot find the new lease and its own term still in progress.
    if (lease.isEmpty() || attempt.term != term) {
      return false;
    }
    attempt.lease = lease.get();
    commit(chunk, lease.get().epoch());
    return true;
  }

  /** Hands the failure to the application's handler, whose own failure changes nothing. */
  private void tellTheApplication(Exception failure) {
    if (errorHandler == null) {
      return;
    }
    try {
      errorHandler.accept(failure);
    } catch (Exception handlerFailure) {
      logger.warn(
          "Projection '{}' error handler failed; the error strategy is applied all the same",
          LogSanitizer.sanitizeForLog(name.value()),
          handlerFailure);
    }
  }

  /** Records what a chunk came to in the health entry, unless a newer term has begun. */
  private void report(Attempt attempt, Runnable record) {
    if (attempt.term == term) {
      record.run();
    }
  }

  /**
   * Processes {@code chunk} and moves the checkpoint to its end under {@code epoch}, and records
   * the metrics of the attempt. A commit the processor's guards reject is not counted as failed.
   */
  private void commit(List<EventEnvelope> chunk, long epoch) {
    long start = time.nanoTime();
    try {
      // Only a registration that writes through the handed repository has a read model in the
      // processor's store to prepare; an at-least-once one keeps its read models wherever it
      // writes them.
      boolean writesReadModel = mode.writesInCheckpointTransaction();
      // The held lease's epoch goes into the atomic commit: a transactional processor rejects a
      // commit whose epoch is below the epoch already stamped for this projection, fencing out a
      // superseded (partitioned old) leader.
      checkpoint.commit(
          chunk,
          chunk.getLast().globalOffset(),
          epoch,
          // Only a TRANSACTIONAL_LOCAL / EXTERNAL_EFFECT registration may write inside the
          // processor's transaction; an AT_LEAST_ONCE_IDEMPOTENT one is handed null and writes
          // wherever it writes, outside it — under every processor.
          repository -> projection.process(chunk, writesReadModel ? repository : null),
          writesReadModel);
      rejections.reset();
      metrics.recordProcessed(name, chunk.size());
    } catch (ProjectionCommitFencedException fenced) {
      throw fenced; // another leader, or a checkpoint that moved: no failure of the projection
    } catch (Exception e) { // a projection in another language throws checked ones too
      metrics.recordFailed(name);
      throw e;
    } finally {
      metrics.recordDuration(name, time.nanoTime() - start);
    }
  }

  /**
   * Moves the checkpoint to {@code to} without processing anything, through the fenced empty commit
   * of {@link ConsumerCheckpoint#advance}. Such a move is a <em>forward</em> one, which the
   * monotonic guard cannot reject: only the epoch fence keeps a stale leader from skipping events a
   * newer one has not applied.
   *
   * @param to the checkpoint after the advance
   * @param epoch the epoch of the lease held
   */
  private void advance(GlobalOffset to, long epoch) {
    checkpoint.advance(to, epoch);
    rejections.reset();
  }

  /**
   * Counts an overlap or monotonic rejection, and tells one that the re-read resolves from one that
   * repeats for as long as the process runs. Such a rejection means that the processor's checkpoint
   * is ahead of the one this runner read: tolerated once (a commit whose acknowledgement was lost
   * is rejected on its retry, and the re-read starts after the moved checkpoint). On a second
   * consecutive one with the checkpoint unchanged the processor holds a checkpoint this runner
   * never reads, and the projection must halt instead of looping. A rejection by the epoch fence
   * names a newer leader and never gets here.
   *
   * @return the failure to halt with, or {@code null} when the rejection is tolerated
   */
  private ProjectionCheckpointDivergedException repeated(ProjectionCommitFencedException fenced) {
    long position;
    try {
      position = checkpoint.position().value();
    } catch (RuntimeException _) {
      // Whether the checkpoint moved is unknown; the next rejection decides.
      return null;
    }
    return rejections.repeatsAt(position)
        ? new ProjectionCheckpointDivergedException(name.value(), position, fenced)
        : null;
  }

  private void logDiverged(ProjectionCheckpointDivergedException diverged) {
    logger.error(
        "Projection '{}' halting on a configuration error: {}",
        LogSanitizer.sanitizeForLog(name.value()),
        diverged.getMessage());
  }

  /**
   * Writes the range of a failed chunk to the dead-letter store. The caller must not advance the
   * checkpoint when the write fails: the range would be lost from the read model with only a log
   * line to show for it.
   *
   * @param chunk the failed chunk
   * @param error its last failure
   * @param attempts its failures in a row
   * @return {@code false} when the store refused the entry
   */
  private boolean writeDeadLetter(List<EventEnvelope> chunk, Exception error, int attempts) {
    var entry =
        new ProjectionDeadLetterEntry(
            name,
            chunk.getFirst().globalOffset(),
            chunk.getLast().globalOffset(),
            chunk.size(),
            error.getClass().getName(),
            // Persisted free text, sanitized at the projection_dead_letters sink.
            LogSanitizer.sanitizeFreeText(error.getMessage()),
            attempts,
            time.instant());
    try {
      deadLetters.save(entry);
      logger.error(
          "DLQ: Projection '{}' failed batch [{}-{}] written to dead letter store. Continuing past"
              + " the range.",
          name.value(),
          entry.fromOffset().value(),
          entry.toOffset().value());
      return true;
    } catch (Exception dlqError) {
      logger.error(
          "DLQ: Projection '{}' failed AND dead letter store write failed — treating as a transient"
              + " infra failure; NOT advancing past the range so it is not silently lost.",
          name.value(),
          dlqError);
      return false;
    }
  }

  /**
   * Says that a chunk failed after the run was told to stop. The failure may be the stop's
   * interrupt cutting the chunk short, so nothing is skipped or recorded.
   */
  private void logAbandonedByStop() {
    logger.info(
        "Projection '{}' is stopping; the failed batch is neither skipped nor dead-lettered and is"
            + " read again on the next start",
        LogSanitizer.sanitizeForLog(name.value()));
  }

  /**
   * Records a chunk that went through in the health entry, which ends its count of errors. The
   * entry carries the projection's name, so once the run has ended it may be the next run's: then
   * nothing is recorded.
   */
  private void recordHealthSuccess() {
    endRowWaits();
    run.unlessEnded(() -> health.recordSuccess(leaseName));
  }

  /**
   * Records a failed chunk in the health entry. Called before the failure rule, so that a chunk
   * given up reads DEGRADED instead of being masked by the checkpoint moving on. As for a success,
   * nothing is recorded once the run has ended.
   */
  private void recordHealthError() {
    endRowWaits(); // the chunk had its row and failed on something else
    run.unlessEnded(() -> health.recordError(leaseName));
  }

  /** Counts a wait for a checkpoint row another transaction holds. */
  void recordRowWait() {
    rowWaits.incrementAndGet();
  }

  /** Ends the count of the waits for the checkpoint row. */
  void endRowWaits() {
    rowWaits.set(0);
  }

  /** The waits in a row for the checkpoint row, for the health entry. */
  int rowWaits() {
    return rowWaits.get();
  }

  /** The wait after the {@code failed}-th failed read, save or row wait in a row. */
  Duration retryBackoff(int failed) {
    return ResilientPollLoop.backoffDelay(retryInitialBackoff, retryMaxBackoff, failed);
  }

  /** The wait after a chunk's {@code failed}-th failure in a row. */
  private Duration failureBackoff(int failed) {
    return Duration.ofMillis(
        failureBackoffUnit.toMillis()
            * Math.min(1L << Math.min(failed, 16), MAX_FAILURE_BACKOFF_UNITS));
  }

  /** A failure's message, or its class name when it has none. */
  static String describe(Throwable failure) {
    return failure.getMessage() != null ? failure.getMessage() : failure.getClass().getName();
  }

  private static boolean isEpochFence(ProjectionCommitFencedException fenced) {
    return fenced.guard() == ProjectionCommitFencedException.Guard.EPOCH_FENCE;
  }

  /** The lease a chunk began under, if this instance still holds it and no newer term began. */
  private Optional<SubscriptionLeadership.Lease> leaseKept(Attempt attempt) {
    return attempt.term == term
        ? leadership.current(leaseName).filter(attempt::beganUnder)
        : Optional.empty();
  }

  /**
   * Whether this instance leads again since the chunk began, under a newer lease or in a newer
   * term. A lease that is merely lost is no such case.
   */
  private boolean isLate(Attempt attempt) {
    if (attempt.term != term) {
      return true;
    }
    try {
      return leadership.current(leaseName).filter(now -> !attempt.beganUnder(now)).isPresent();
    } catch (RuntimeException _) {
      return false; // unknown; the chunk is judged as one of the lease it began under
    }
  }

  /**
   * Logs {@code lost}, unless this instance leads again: a late chunk does not make it stand by.
   */
  private void logLeaseGone(Attempt attempt, Runnable lost) {
    if (isLate(attempt)) {
      logger.info(
          "Projection '{}' abandons a batch that outlasted its lease; its events are read again"
              + " from the checkpoint",
          name.value());
    } else {
      lost.run();
    }
  }

  /** Whether a chunk may halt the run: only under the lease it began under. */
  private boolean mayHalt(Attempt attempt) {
    try {
      return leaseKept(attempt).isPresent();
    } catch (RuntimeException _) {
      return true; // unknown; a failure to look the lease up must not hide the halt
    }
  }

  /**
   * Halts the run, and the consumer with it. {@code line} is logged once the run is halted, so a
   * run that ended or was told to stop first leaves no line about a halt.
   */
  private ChunkOutcome halt(RuntimeException failure, String reason, Runnable line) {
    var terminal = new ChunkOutcome.Terminal(failure, reason);
    if (!run.halt(reason, () -> halted = terminal)) {
      logAbandonedByStop();
      return new ChunkOutcome.Stopping();
    }
    line.run();
    return terminal;
  }

  /**
   * A guard of the processor rejected the chunk's commit: the epoch fence, the overlap guard or the
   * monotonic guard. That is a leadership or compare-and-set signal and never enters the failure
   * rule: SKIP or DLQ would turn the rejection into a forward move of the checkpoint by the very
   * leader the fence rejected, and silently skip events that were not applied.
   */
  private ChunkOutcome commitRejected(ProjectionCommitFencedException fenced, Attempt attempt) {
    return rejected(
        fenced,
        attempt,
        () ->
            logger.info(
                "Projection '{}' atomic commit rejected ({} guard) — abandoning batch without"
                    + " advancing, reading again from the checkpoint: {}",
                LogSanitizer.sanitizeForLog(name.value()),
                fenced.guard(),
                fenced.getMessage()));
  }

  /**
   * What a rejection of a commit or of an advance leads to. One that repeats at an unchanged
   * checkpoint halts the run, see {@link #repeated}. {@code line} is logged for any other.
   */
  private ChunkOutcome rejected(
      ProjectionCommitFencedException fenced, Attempt attempt, Runnable line) {
    if (isEpochFence(fenced)) {
      rejections.reset();
      line.run();
      return new ChunkOutcome.LeaseLost();
    }
    if (isLate(attempt)) {
      // The term in progress reads the checkpoint itself; this says nothing about its reads.
      line.run();
      return new ChunkOutcome.LeaseLost();
    }
    ProjectionCheckpointDivergedException diverged = repeated(fenced);
    if (diverged == null) {
      line.run();
      return new ChunkOutcome.Rejected(fenced);
    }
    if (!mayHalt(attempt)) {
      line.run();
      return new ChunkOutcome.LeaseLost();
    }
    return halt(diverged, diverged.getMessage(), () -> logDiverged(diverged));
  }

  /** Applies the failure rule to a chunk whose failure is counted and recorded. */
  private ChunkOutcome settle(
      List<EventEnvelope> chunk, Exception e, BatchFailures failures, Attempt attempt) {
    if (!run.isRunning()) {
      logAbandonedByStop(); // the failure may be the stop itself
      return new ChunkOutcome.Stopping();
    }
    if (onFailure == FailureRule.HALT) {
      return retryOrHalt(e, failures, attempt);
    }
    ProjectionErrorClass errorClass = classify(e);
    if (failures.isRetried(errorClass, maxFailuresInARow)) {
      return retryTransient(e, failures, attempt);
    }
    // The advance is a forward move the monotonic guard cannot reject, so a stale leader must not
    // make it. The next leader reads the chunk again, and gives it up again. A lease acquired since
    // the chunk began does not count: whoever drives the run under it has read the chunk again.
    Optional<SubscriptionLeadership.Lease> lease = leaseKept(attempt);
    if (lease.isEmpty()) {
      logLeaseGone(
          attempt,
          () ->
              logger.info(
                  "Projection '{}' lost leadership before a {} checkpoint advance; abandoning batch"
                      + " and standing by",
                  name.value(),
                  onFailure));
      return new ChunkOutcome.LeaseLost();
    }
    if (!run.isRunning()) {
      logAbandonedByStop(); // told to stop since the first look
      return new ChunkOutcome.Stopping();
    }
    var givenUp = new GivingUp(chunk, e, failures, attempt, lease.get().epoch());
    return onFailure == FailureRule.SKIP ? skip(givenUp) : deadLetter(givenUp, errorClass);
  }

  /** A chunk that is given up, and the epoch its checkpoint advance is fenced with. */
  private record GivingUp(
      List<EventEnvelope> chunk,
      Exception failure,
      BatchFailures failures,
      Attempt attempt,
      long epoch) {}

  private ChunkOutcome retryOrHalt(Exception e, BatchFailures failures, Attempt attempt) {
    int inARow = failures.inARow();
    Duration wait = failureBackoff(inARow);
    logger.warn(
        "Error processing batch for projection '{}' (attempt {}/{}{}). Events will be re-processed.",
        name.value(),
        inARow,
        maxFailuresInARow,
        attempt.term.named(BACKOFF, wait),
        e);
    if (inARow < maxFailuresInARow) {
      return new ChunkOutcome.Retry(wait, unchecked(e));
    }
    if (!mayHalt(attempt)) {
      logLeaseGone(
          attempt,
          () ->
              logger.info(
                  "Projection '{}' lost leadership while the batch failed; not halting, abandoning"
                      + " batch and standing by",
                  name.value()));
      return new ChunkOutcome.LeaseLost();
    }
    var failure =
        new RuntimeException(
            "Projection '" + name.value() + "' halted after " + inARow + " consecutive failures",
            e);
    return halt(
        failure,
        describe(e),
        () ->
            logger.error(
                "Projection '{}' halted after {} consecutive failures", name.value(), inARow));
  }

  private ChunkOutcome skip(GivingUp skipped) {
    logger.warn(
        "SKIP: Projection '{}' skipping batch [{}-{}] of {} event(s) after {} failure(s) in a row"
            + " due to error: {}",
        name.value(),
        skipped.chunk().getFirst().globalOffset().value(),
        skipped.chunk().getLast().globalOffset().value(),
        skipped.chunk().size(),
        skipped.failures().inARow(),
        skipped.failure().getMessage(),
        skipped.failure());
    ChunkOutcome outcome = moveOn(skipped);
    if (outcome instanceof ChunkOutcome.GivenUp) {
      metrics.recordSkipped(name);
    }
    return outcome;
  }

  /**
   * Records the chunk in the dead-letter store before the checkpoint moves past it, so that one bad
   * chunk never stops the projection. {@link ProjectionDeadLetterReplayer} replays the entry.
   */
  private ChunkOutcome deadLetter(GivingUp dead, ProjectionErrorClass errorClass) {
    Exception e = dead.failure();
    int inARow = dead.failures().inARow();
    if (errorClass == ProjectionErrorClass.TRANSIENT) {
      logger.warn(
          "DLQ: Projection '{}' TRANSIENT error exhausted the retry bound ({}); dead-lettering"
              + " and continuing",
          name.value(),
          maxFailuresInARow);
    } else {
      logger.warn(
          "DLQ: Projection '{}' POISON error — dead-lettering after first failure and"
              + " continuing: {}",
          name.value(),
          e.getMessage(),
          e);
    }
    boolean written = run.heldFromClose(() -> writeDeadLetter(dead.chunk(), e, inARow));
    if (!written) {
      // The store being down is a transient failure of the infrastructure, not a reason to skip.
      Duration wait = failureBackoff(inARow);
      logger.warn(
          "DLQ: Projection '{}' dead-letter WRITE failed (attempt {}/{}{}) —"
              + " transient infra failure; not advancing, retrying from checkpoint",
          name.value(),
          inARow,
          maxFailuresInARow,
          dead.attempt().term.named(BACKOFF, wait));
      return new ChunkOutcome.Retry(wait, unchecked(e));
    }
    ChunkOutcome outcome = moveOn(dead);
    if (outcome instanceof ChunkOutcome.GivenUp) {
      metrics.recordDeadLettered(name);
      // Sampled only from the live wait loop, the gauge would be blind through exactly the phase in
      // which a mass dead-lettering happens.
      metrics.sampleDeadLetterBacklogAfterWrite();
    }
    return outcome;
  }

  /**
   * What the classifier calls {@code failure}; see {@link ProjectionErrorClassification#classify}.
   */
  private ProjectionErrorClass classify(Exception failure) {
    return ProjectionErrorClassification.classify(classifier, name, failure, logger);
  }

  /** The retry of a failure {@link BatchFailures#isRetried} lets through: nothing was written. */
  private ChunkOutcome retryTransient(Exception e, BatchFailures failures, Attempt attempt) {
    Duration wait = failureBackoff(failures.inARow());
    logger.warn(
        "{}: Projection '{}' TRANSIENT error ({}{}) — not advancing, retrying"
            + " from checkpoint: {}",
        onFailure,
        name.value(),
        failures.describe(maxFailuresInARow),
        attempt.term.named(BACKOFF, wait),
        e.getMessage(),
        e);
    return new ChunkOutcome.Retry(wait, unchecked(e));
  }

  /** The failure as an outcome carries it. Code in another language throws checked ones too. */
  private static RuntimeException unchecked(Exception failure) {
    return failure instanceof RuntimeException already
        ? already
        : new RuntimeException(describe(failure), failure);
  }

  /**
   * Moves the checkpoint past a chunk that is skipped or dead-lettered.
   *
   * <p>A rejection of the advance is a leadership or compare-and-set signal, as for a chunk's
   * commit, and a held row is waited for as there. Any other failure is a transient one of the
   * infrastructure and no reason to end the projection. After each of them the chunk is read again
   * and given up again. The dead-letter store upserts on {@code (projection_name, from_offset)}, so
   * a second entry for the same range replaces the first.
   */
  private ChunkOutcome moveOn(GivingUp givenUp) {
    long start = givenUp.chunk().getFirst().globalOffset().value();
    GlobalOffset end = givenUp.chunk().getLast().globalOffset();
    Term counts = givenUp.attempt().term;
    try {
      run.heldFromClose(
          () -> {
            advance(end, givenUp.epoch());
            return null;
          });
    } catch (ProjectionCommitFencedException fenced) {
      return rejected(
          fenced,
          givenUp.attempt(),
          () ->
              logger.info(
                  "Projection '{}' SKIP/DLQ checkpoint advance to {} rejected ({} guard) —"
                      + " abandoning without advancing: {}",
                  LogSanitizer.sanitizeForLog(name.value()),
                  end.value(),
                  fenced.guard(),
                  fenced.getMessage()));
    } catch (CheckpointRowHeldException held) {
      report(givenUp.attempt(), this::recordRowWait);
      Duration wait = retryBackoff(counts.notSaved());
      logger.warn(
          "Projection '{}' waits for its checkpoint row to move past the SKIP/DLQ'd batch [{}-{}];"
              + " the batch was not skipped, reading again from the checkpoint{}: {}",
          LogSanitizer.sanitizeForLog(name.value()),
          start,
          end.value(),
          counts.named(" after %dms", wait),
          held.getMessage());
      return new ChunkOutcome.RowHeld(wait, held);
    } catch (RuntimeException notMoved) {
      Duration wait = failureBackoff(givenUp.failures().inARow());
      logger.warn(
          "Projection '{}' failed to advance the checkpoint past the SKIP/DLQ'd batch"
              + " [{}-{}]{} — transient infra failure; the batch was not skipped,"
              + " retrying from checkpoint",
          name.value(),
          start,
          end.value(),
          counts.named(" (backoff %dms)", wait),
          notMoved);
      return new ChunkOutcome.Retry(wait, notMoved);
    }
    counts.movedOn();
    return new ChunkOutcome.GivenUp();
  }
}
