package org.streamrune.runtime;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.function.Supplier;
import org.slf4j.Logger;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.EventStore;
import org.streamrune.core.projection.Projection;
import org.streamrune.core.projection.ProjectionCheckpointSaveException;
import org.streamrune.core.projection.ProjectionCommitFencedException;
import org.streamrune.core.projection.ProjectionDeadLetterEntry;
import org.streamrune.core.projection.ProjectionDeadLetterStore;
import org.streamrune.core.projection.ProjectionDeliveryMode;
import org.streamrune.core.projection.ProjectionEpochRegressionException;
import org.streamrune.core.projection.ProjectionErrorClass;
import org.streamrune.core.projection.ProjectionErrorClassifier;
import org.streamrune.core.subscription.LeaseRole;
import org.streamrune.core.subscription.SubscriptionLeadership;
import org.streamrune.core.subscription.SubscriptionLifecycle;
import org.streamrune.core.subscription.SubscriptionLifecycleState;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.LogSanitizer;
import org.streamrune.core.types.ProjectionName;
import org.streamrune.core.types.SubscriptionName;
import org.streamrune.runtime.jdbc.CheckpointRowHeldException;

/**
 * One projection for one run of its runner. {@link #run} is the loop: it waits for the lease,
 * stamps its epoch on the checkpoint row, reads to the end of the stream and goes live or sleeps to
 * the next fire of a cron, again and again until the run is told to stop.
 *
 * <p>{@link #applyChunk} is the step that commits a chunk under the lease, and applies the {@link
 * FailureRule} to a chunk that fails. It never sleeps and never reads events: it returns a {@link
 * ChunkOutcome}, and the caller waits or reads again. A failure that must end the run halts it
 * there, and from then on the consumer commits nothing.
 *
 * <p><b>Threads.</b> The chunks of one term come from one thread at a time. A term starts with
 * {@link #beginTerm}, on the thread that drives the run: where the loop finds the lease gone, and
 * before a live phase whose chunks its subscription's thread applies. The start of that thread, and
 * the live phase's wait for its end, order the two. When the wait is given up, the chunk in flight
 * goes on beside the next term, or after the end of the run. From the moment the loop finds the
 * lease gone such a chunk is a late one: also while the loop waits for a checkpoint row which that
 * very chunk holds. Such a late chunk may still commit, under the epoch of the lease it began with,
 * which the store fences. Beyond that it settles nothing: it counts for the term it began in, it is
 * not given up under a newer lease, it halts nothing, and it leaves the health entry alone. The
 * counts are guarded by short locks, none of which is held during a call of a store, the projection
 * or another part of the application.
 *
 * <p>A chunk can become a late one while its failure is being settled: the classifier, the
 * exception's own message, an appender and the leadership are code of others, and each call can
 * take longer than the lease. So a chunk that is given up is asked about its term and its run again
 * after the last of them, right before the dead letter is written and right before the checkpoint
 * moves ({@link #refusal}). A write that has begun by then goes on, as the commit of a chunk does.
 * So a dead letter can stand for a chunk that is read again: the checkpoint has not moved, and the
 * entry is replaced when the chunk fails again. A halt is decided and done in one step that no new
 * term can come between.
 *
 * <p>Lines go to the runner's logger.
 */
final class ProjectionConsumer {

  private static final int MAX_FAILURE_BACKOFF_UNITS = 60;
  private static final long LEASE_CHECK_MILLIS = 1_000;
  private static final String BACKOFF = ", backoff %dms";

  /**
   * The run a consumer works for. A live batch can outlast its run, while the same runner already
   * runs the next one: every answer is about this run, and a halt reaches no other.
   */
  interface Run {
    /** Whether this run goes on: it has not been told to stop, and has not ended. */
    boolean isRunning();

    /**
     * Whether this run is over. A run that was told to stop is not, for as long as its thread
     * works: nothing that follows it has begun.
     */
    boolean hasEnded();

    /**
     * Tells this run to stop because its projection halts. Does nothing once the run has been told
     * to stop or has ended: of a halt and a stop the first one decides how the run ends.
     *
     * @param haltConsumer run only when the run is halted. It may run under a lock, as the record
     *     of {@link #unlessEnded}
     * @return whether the run was halted
     */
    boolean halt(Runnable haltConsumer);

    /**
     * Runs {@code record} unless this run has ended, and keeps it from ending meanwhile. For a
     * write to what the next run of the projection shares with this one. It may run under a lock,
     * so {@code record} calls no store and nothing of the application.
     */
    void unlessEnded(Runnable record);

    /** Runs {@code write} with the interrupt of a stop held back until it ends. */
    <T> T heldFromClose(Supplier<T> write);
  }

  /** Where a run stands. */
  enum Phase {
    /** It has not begun. */
    PENDING,
    /**
     * It waits for the lease, for the start of the projection to be recorded, or for the first fire
     * of its cron.
     */
    STANDBY,
    /** It leads, and reads towards the end of the stream. */
    DRAINING,
    /**
     * It leads and has read to the end: it applies what is appended, or sleeps to the next fire of
     * its cron.
     */
    IDLE,
    /** It ended without a failure. */
    STOPPED,
    /** It failed for good. The lease is given back after this is reported. */
    ERROR;

    private boolean isFinal() {
      return this == STOPPED || this == ERROR;
    }
  }

  /**
   * The rounds of a run under {@link Pacing.OnCron}: a round is what one fire reads and applies.
   *
   * @param lastEnded when the last round ended; {@code null} before the first end
   * @param next the fire the run sleeps to, or the one in progress
   * @param batchesOfLast the batches the last round applied or gave up
   */
  record Rounds(Instant lastEnded, Instant next, long batchesOfLast) {}

  private final ProjectionName name;
  private final SubscriptionName leaseName;
  private final Projection projection;
  private final ProjectionDeliveryMode mode;
  private final ConsumerCheckpoint checkpoint;
  private final SubscriptionLeadership leadership;
  private final Run run;
  private final ConsumerSettings settings;
  private final ProjectionErrorClassifier classifier;
  private final ProjectionDeadLetterStore deadLetters;
  private final ProjectionRunnerMetrics metrics;
  private final SubscriptionHealthContributor health;
  private final Consumer<Throwable> errorHandler;
  private final TimeSource time;
  private final AtomicBoolean clockFailureLogged = new AtomicBoolean();
  private final Logger logger;

  // Tells a commit rejection the re-read resolves from one that repeats at an unchanged checkpoint.
  // It lives as long as the run: a rejection of an earlier run was against that run's checkpoint.
  private final CommitRejectionTracker rejections = new CommitRejectionTracker();

  // The waits in a row for a checkpoint row another transaction holds, as the health entry counts
  // them. Kept apart from the recorded errors: those are holes in the read model and outlive the
  // lease, a wait leaves none and ends with it.
  private final AtomicInteger rowWaits = new AtomicInteger();

  // The reads that failed in a row, of the start, the checkpoint and a page, transient and poison
  // alike. 0 while live, and after a drain; a halt on a page that cannot be read keeps the count,
  // for the entry that is DOWN then.
  private final AtomicInteger failedReads = new AtomicInteger();

  // The live subscription, when it counts its failed reads but exposes no lifecycle state: this
  // consumer's own view stays registered while it is live and reports them. Null for none.
  private volatile ReadFailureAware liveReads;

  // Written under the monitor of this object, terminalError first: who reads ERROR reads its
  // reason.
  private volatile Phase phase = Phase.PENDING;
  // The thread inside the loop of the run; null before and after it. That thread may be one of a
  // pool, and deliver a late batch once the loop has ended.
  private volatile Thread loopThread;
  private volatile String terminalError;

  // The latest failure that is tried again, until a chunk is done, the end of the stream is read or
  // the lease is gone. A page that is read after a failed one is not enough: nothing is applied
  // yet.
  private volatile String lastFailure;
  private volatile Rounds rounds = new Rounds(null, null, 0);

  // The term in progress. A chunk belongs to the one it began in, see Attempt. Written under the
  // lock. A chunk that halts the run or records its result holds the lock as well, so that no term
  // begins between its look at the term and what it does. The run's monitor and this object's are
  // taken inside it, never around it.
  private final Object termLock = new Object();
  private volatile Term term = new Term(Waits.OF_THE_OUTCOME);

  // Set by the first chunk that halts the run, and returned for every chunk after it.
  private volatile ChunkOutcome.Terminal halted;

  /** Who decides how long a chunk that is to be tried again waits. */
  enum Waits {
    /** The outcome names the wait, and the caller sits it out. */
    OF_THE_OUTCOME,
    /** The caller waits by a schedule of its own, so no line names the wait of the outcome. */
    OF_THE_CALLER
  }

  /** The counts in a row of one term. */
  static final class Term {
    private final Waits waits;
    private BatchFailures failures = BatchFailures.NONE;
    // The first offset of the chunk the failures are those of; null for none.
    private GlobalOffset failing;
    // Failed checkpoint saves and waits for the checkpoint row.
    private int saveFailures;

    Term(Waits waits) {
      this.waits = waits;
    }

    /** The wait in the words of {@code pattern}, or nothing when the caller has its own. */
    String named(String pattern, Duration wait) {
      return waits == Waits.OF_THE_OUTCOME ? pattern.formatted(wait.toMillis()) : "";
    }

    /**
     * Counts a failure of the chunk that begins at {@code first}. The count is that chunk's: it
     * goes on when the chunk is read again, whatever came between, and another chunk starts at
     * none.
     */
    BatchFailures failed(GlobalOffset first, Exception failure) {
      // Asks the application's exception for its causes, so not under the lock.
      boolean outage = BatchFailures.isOutage(failure);
      synchronized (this) {
        failures = (first.equals(failing) ? failures : BatchFailures.NONE).andOne(outage);
        failing = first;
        return failures;
      }
    }

    synchronized int notSaved() {
      return ++saveFailures;
    }

    synchronized void movedOn() {
      failures = BatchFailures.NONE;
      failing = null;
      saveFailures = 0;
    }
  }

  /** One try of a chunk: the term it began in and the lease it began under. */
  private static final class Attempt {
    private final Term term;
    // Null until the lease was looked up, and when the lookup failed.
    private SubscriptionLeadership.Lease lease;
    // Why the chunk never began, and what it is that failed; null when nothing did.
    private RuntimeException notBegun;
    private String whatFailed;
    // The run was over before the chunk began.
    private boolean afterTheEnd;

    Attempt(Term term) {
      this.term = term;
    }

    void notBegun(String what, Exception why) {
      whatFailed = what;
      notBegun = unchecked(why);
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
   * @param settings the sizes, the failure rule and the waits
   * @param classifier tells a transient failure from poison
   * @param deadLetters the store for chunks given up under {@link FailureRule#DLQ}; {@code null}
   *     when there is none
   * @param metrics the runner's metrics
   * @param health the contributor the projection is registered with; {@code null} when there is
   *     none, and {@link Run#unlessEnded} of such a run records nothing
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
      ConsumerSettings settings,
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
    this.settings = settings;
    this.classifier = classifier;
    this.deadLetters = deadLetters;
    this.metrics = metrics;
    this.health = health;
    this.errorHandler = errorHandler;
    this.time = time;
    this.logger = logger;
  }

  /** Whether the run this consumer works for goes on, see {@link Run#isRunning}. */
  boolean isRunning() {
    return run.isRunning();
  }

  /** Runs {@code write} with the interrupt of a stop held back, see {@link Run#heldFromClose}. */
  <T> T heldFromClose(Supplier<T> write) {
    return run.heldFromClose(write);
  }

  /** The checkpoint this consumer commits to. */
  ConsumerCheckpoint checkpoint() {
    return checkpoint;
  }

  /** Where the run stands. It reads {@link Phase#ERROR} before the lease is given back. */
  Phase phase() {
    return phase;
  }

  /** Why the run is in {@link Phase#ERROR}, or {@code null}. */
  String terminalError() {
    return terminalError;
  }

  /** Why the latest try failed, or {@code null} once the run has got past it. */
  String lastFailure() {
    return lastFailure;
  }

  /** The rounds of the run so far. */
  Rounds rounds() {
    return rounds;
  }

  /** What {@link #rounds} and {@link #lastFailure} answer until this run has its own. */
  void reportAtFirst(Rounds earlier, String failure) {
    rounds = earlier;
    lastFailure = failure;
  }

  /** Whether a chunk or an unreadable page has halted the run; the halt is logged then. */
  boolean hasHalted() {
    return halted != null;
  }

  /** The first end of a run is its end: a phase entered after it changes nothing. */
  private synchronized void enter(Phase next) {
    if (!phase.isFinal()) {
      phase = next;
    }
  }

  /** Puts the run into {@link Phase#ERROR} for {@code reason}, unless it has ended. */
  synchronized void fail(String reason) {
    if (!phase.isFinal()) {
      terminalError = reason;
      phase = Phase.ERROR;
    }
  }

  /**
   * Halts the run and this consumer with it, unless the run was told to stop or has ended.
   *
   * @return the outcome of every chunk from now on, or {@code null} when the run was not halted
   */
  ChunkOutcome.Terminal halt(RuntimeException failure, String reason) {
    var terminal = new ChunkOutcome.Terminal(failure, reason);
    boolean haltedNow =
        run.halt(
            () -> {
              halted = terminal; // before ERROR can be read: who reads it finds a halted consumer
              fail(reason);
            });
    return haltedNow ? terminal : null;
  }

  /**
   * Drives the run on the calling thread until it is told to stop or the thread is interrupted, and
   * gives the lease back at the end. A failure that ends the run is thrown, with two exceptions:
   * after an epoch that cannot be stamped, and after a halt in the hosted live phase, the run
   * returns in {@link Phase#ERROR}.
   *
   * <p>Only the holder of the lease reads, processes and moves the checkpoint. Any other instance
   * stands by, and takes over when the holder is gone. With {@link SubscriptionLeadership#NOOP}
   * there is no wait and no stamp.
   *
   * @param events the store the projection's events are read from
   * @param start decides where a projection begins that has no checkpoint
   * @param pacing what follows once the end of the stream is reached
   */
  void run(EventStore events, SubscriptionStart start, Pacing pacing) {
    try {
      new Loop(events, start, pacing).turn();
    } catch (Throwable e) {
      // Throwable, not only Exception: an Error out of the projection (an AssertionError, a
      // NoClassDefFoundError from a missing optional dependency, a StackOverflowError on
      // pathological data) that left the phase alone would end the run as a clean stop, and the
      // health entry would drop out while the read model is frozen. A reason recorded where the
      // failure happened stays.
      fail(describe(e));
      throw e;
    } finally {
      // The lease is given back so that a standby takes over at once instead of at the expiry. A
      // resign is meant not to throw for a transient failure, but whatever it throws must not keep
      // the run from ending.
      try {
        resign();
      } finally {
        enter(Phase.STOPPED);
      }
    }
  }

  private void resign() {
    try {
      // A store write: on a thread interrupted by a stop it would fail at the socket and leave the
      // lease to expire.
      run.heldFromClose(
          () -> {
            leadership.resign(leaseName);
            return null;
          });
    } catch (RuntimeException resignFailure) {
      logger.warn(
          "Projection '{}' could not resign leadership on termination; the lease will expire"
              + " naturally at its TTL",
          name.value(),
          resignFailure);
    }
  }

  /** The loop of one {@link #run}. Only the run's thread uses it. */
  private final class Loop {

    private final EventStore events;
    private final SubscriptionStart start;
    private final Pacing pacing;

    // The epoch this run has stamped under the lease it holds; 0 for none. Every lease the loop
    // finds gone clears it, so an epoch that comes back after a gap is stamped again.
    private long stampedEpoch;

    // The tries of this drain that failed in a row, reads and chunks, and whether a chunk is among
    // them: a page that is read again is then no sign that the failure is over.
    private int failedTries;
    private boolean chunkFailed;

    // The fields below are those of Pacing.OnCron.

    // Whether the loop has found the lease held since it last found it gone. Only then may a fire
    // go by the leadership's local view.
    private boolean leads;
    // Whether the leadership granted or renewed the lease in this turn: more than its local view.
    private boolean leaseConfirmed;
    private boolean standbyAnnounced;
    // The next turn belongs to the fire in progress.
    private boolean fireGoesOn;
    private int stampFailures;
    private long batchesOfTheFire;

    Loop(EventStore events, SubscriptionStart start, Pacing pacing) {
      this.events = events;
      this.start = start;
      this.pacing = pacing;
    }

    void turn() {
      loopThread = Thread.currentThread();
      try {
        turnUntilTheEnd();
      } catch (RunInterruptedError _) {
        // The flag is set, as after an interrupt of a wait.
      } finally {
        loopThread = null;
      }
      if (run.isRunning() && phase != Phase.ERROR && Thread.currentThread().isInterrupted()) {
        logger.warn(
            "Projection '{}' ends: its thread was interrupted, and nobody told the runner to stop",
            LogSanitizer.sanitizeForLog(name.value()));
      }
    }

    private void turnUntilTheEnd() {
      if (pacing instanceof Pacing.OnCron) {
        enter(Phase.STANDBY); // it sleeps to its first fire
      }
      // A stated start is decided before the lease is asked for, on a standby too: the head is then
      // the one of the moment the application came up.
      while (settleStatedStart() && goesOn() && awaitRound()) {
        Optional<SubscriptionLeadership.Lease> lease = lease();
        if (lease.isEmpty() || !stamped(lease.get().epoch())) {
          continue; // stopped, stood by, waited for the stamp, or failed on it
        }
        enter(Phase.DRAINING);
        // Sampled here too, so that a new leader reports a backlog it found before its first page.
        metrics.sampleDeadLetterBacklog();
        if (drainRound()) {
          enter(Phase.IDLE);
          if (pacing instanceof Pacing.OnCron) {
            continue; // it keeps the lease until the next fire
          }
          applyWhatIsAppended();
        }
        if (goesOn()) {
          standByWithoutTheLease();
        }
      }
    }

    /**
     * Whether the loop takes another turn: not once the run has failed or was told to stop. An
     * interrupt without a stop ends it as well: with the flag set every wait ends at once, and the
     * loop would spin.
     */
    private boolean goesOn() {
      return phase != Phase.ERROR && run.isRunning() && !Thread.currentThread().isInterrupted();
    }

    /**
     * Waits for what begins the next round: under a cron its next fire, otherwise nothing.
     *
     * @return {@code false} when the run is stopping, or when the cron never fires again
     */
    private boolean awaitRound() {
      return switch (pacing) {
        case Pacing.OnAppend _ -> true;
        case Pacing.OnCron onCron -> {
          if (fireGoesOn) {
            fireGoesOn = false;
            yield true;
          }
          yield awaitFire(onCron.cron());
        }
      };
    }

    /**
     * Sleeps to the next fire after this moment. A fire that came while a round was still busy, or
     * while nothing ran, is not made up: the round after it reads the same events.
     */
    private boolean awaitFire(CronExpression cron) {
      Instant next = cron.nextFire(time.instant());
      if (next.equals(Instant.MAX)) {
        logger.warn(
            "Projection '{}' cron '{}' has no future fire — stopping loop.", name.value(), cron);
        return false;
      }
      rounds = new Rounds(rounds.lastEnded(), next, rounds.batchesOfLast());
      if (!sleepQuietly(Math.max(0, Duration.between(time.instant(), next).toMillis()))
          || !goesOn()) {
        return false;
      }
      // Each fire stamps its epoch, also one that is stamped already: a checkpoint row that was
      // discarded since is fenced again.
      stampedEpoch = 0;
      stampFailures = 0;
      batchesOfTheFire = 0;
      // Before the lease is asked for, so that a standby reports the backlog as well.
      metrics.sampleDeadLetterBacklog();
      return true;
    }

    private Optional<SubscriptionLeadership.Lease> lease() {
      return switch (pacing) {
        case Pacing.OnAppend onAppend -> awaitLease(onAppend.standbyPollMillis());
        case Pacing.OnCron _ -> leaseForTheFire();
      };
    }

    /**
     * The lease for the fire in progress. A leader goes by the leadership's local view; without a
     * lease the leadership is asked once, and the next fire is the next try. After a commit that
     * the epoch fence rejected the local view may still show the lease a newer leader has taken, so
     * a lease the loop found gone is always asked for.
     */
    private Optional<SubscriptionLeadership.Lease> leaseForTheFire() {
      leaseConfirmed = false;
      if (leads) {
        Optional<SubscriptionLeadership.Lease> held = leaseInView();
        if (held.isPresent()) {
          return held;
        }
        leaseGone();
      }
      Optional<SubscriptionLeadership.Lease> lease = leadership.tryAcquire(leaseName);
      if (lease.isPresent()) {
        leads = true;
        leaseConfirmed = true;
        standbyAnnounced = false;
        return lease;
      }
      if (!standbyAnnounced) {
        logger.info(
            "Projection '{}' is STANDBY — another instance holds leadership; asking again at each"
                + " fire of the cron",
            name.value());
        standbyAnnounced = true;
      }
      enter(Phase.STANDBY);
      return lease;
    }

    /**
     * The lease of the local view. A look that throws finds none, so that the lease is asked for.
     */
    private Optional<SubscriptionLeadership.Lease> leaseInView() {
      try {
        return currentLease();
      } catch (RuntimeException lookFailed) {
        logger.warn(
            "Projection '{}' could not look at its lease; asking for it", name.value(), lookFailed);
        return Optional.empty();
      }
    }

    /** Waits before the lease is asked for again. Under a cron the next fire is that wait. */
    private void restWithoutTheLease() {
      if (pacing instanceof Pacing.OnAppend onAppend) {
        sleepQuietly(onAppend.standbyPollMillis());
      }
    }

    private void applyWhatIsAppended() {
      if (pacing instanceof Pacing.OnAppend onAppend) {
        onAppend
            .live()
            .subscribeToLiveEvents(
                name, ProjectionConsumer.this, onAppend.signal(), onAppend.config());
      }
    }

    /**
     * Drains, and records the end of the round however it came, but for an {@link Error} of the
     * application.
     */
    private boolean drainRound() {
      boolean drained;
      try {
        drained = drain();
      } catch (RuntimeException | RunInterruptedError ended) {
        roundEnded();
        throw ended;
      }
      roundEnded();
      return drained;
    }

    private void roundEnded() {
      if (pacing instanceof Pacing.OnCron) {
        rounds = new Rounds(time.instant(), rounds.next(), batchesOfTheFire);
        metrics.sampleUncountedDeadLetters();
      }
    }

    /**
     * Decides the start the run states and records it; asks a store that does not answer again
     * after the backoff of a failed read. Each failure counts in the health entry as a failed read
     * does.
     *
     * @return {@code false} when the run was told to stop first
     */
    private boolean settleStatedStart() {
      while (start.pendingBeforeLease()) {
        if (!run.isRunning()) {
          return false;
        }
        try {
          run.heldFromClose(start::decideBeforeLease);
          failedReads.set(0);
          lastFailure = null;
        } catch (SubscriptionStartRefusedException refused) {
          throw logged(refused);
        } catch (RuntimeException failed) {
          if (!run.isRunning()) {
            return false;
          }
          enter(Phase.STANDBY);
          int failures = failedReads.incrementAndGet();
          lastFailure = describe(failed);
          Duration wait = retryBackoff(failures);
          logger.error(
              "Projection '{}' could not decide where it starts ({} consecutive failure(s)). Nothing"
                  + " is processed before that; trying again in {} ms",
              LogSanitizer.sanitizeForLog(name.value()),
              failures,
              wait.toMillis(),
              failed);
          if (!sleepQuietly(wait.toMillis())) {
            return false;
          }
        }
      }
      return true;
    }

    private SubscriptionStartRefusedException logged(SubscriptionStartRefusedException refused) {
      logger.error("{} The projection has stopped", refused.getMessage(), refused);
      return refused;
    }

    /**
     * Asks for the lease until this instance holds it, once per standby interval. It asks the
     * leadership to acquire or renew, not for its local view: after a commit that the epoch fence
     * rejected, that view may still show the lease a newer leader has taken.
     *
     * @return the lease, or empty when the run is stopping
     */
    private Optional<SubscriptionLeadership.Lease> awaitLease(long standbyMillis) {
      boolean announced = false;
      while (goesOn()) {
        Optional<SubscriptionLeadership.Lease> lease = leadership.tryAcquire(leaseName);
        if (lease.isPresent()) {
          return lease;
        }
        if (!announced) {
          leaseGone();
          logger.info(
              "Projection '{}' is STANDBY — another instance holds leadership; retrying every {} ms",
              name.value(),
              standbyMillis);
          announced = true;
        }
        enter(Phase.STANDBY);
        // The backlog is a global count that is only read, so every replica samples it. A standby
        // would otherwise hold the gauge at what it last read as a leader, or never emit it.
        metrics.sampleDeadLetterBacklog();
        sleepQuietly(standbyMillis);
      }
      return Optional.empty();
    }

    /**
     * What the lease that is gone leaves behind ends here: its stamp, the counts of its failures
     * and the waits for the checkpoint row. A live batch that outlasted its subscription settles
     * nothing from here on.
     */
    private void leaseGone() {
      stampedEpoch = 0;
      leads = false;
      lastFailure = null;
      beginTerm();
      endRowWaits();
    }

    private void standByWithoutTheLease() {
      leaseGone();
      enter(Phase.STANDBY);
      logger.info(
          "Projection '{}' lost leadership; standing by before retrying acquisition", name.value());
      restWithoutTheLease();
    }

    /**
     * Stamps {@code epoch} on the checkpoint row, before anything is read or processed. The fence
     * compares a commit with the epoch the row stores, and a committed batch alone would store the
     * new one: until then every write of the superseded leader would pass, also the empty commits
     * past a batch it gives up, which the other guards cannot see, while its own view of the lease
     * may still say that it leads. So nothing is processed without the stamp. It is idempotent and
     * only ever raises the stored epoch: after a crash the next turn stamps again.
     *
     * <p>Epoch 0 ({@link SubscriptionLeadership#NOOP}) is not stamped: there is no second replica
     * to fence.
     *
     * <p>A stored epoch above {@code epoch} has two causes, which the epochs alone do not tell
     * apart. A newer leader may have taken over and stamped while this instance stalled: an
     * ordinary failover, and this instance stands by. Or the lease table was cleared or restored
     * without the checkpoint: then no commit can ever pass the fence, and the run ends in ERROR
     * instead of looping on rejections. The lease decides: only an instance that still holds it has
     * met the second.
     *
     * @return {@code false} when the epoch is not stamped: the loop has stood by for it, or failed
     */
    private boolean stamped(long epoch) {
      if (epoch == 0L || epoch == stampedEpoch) {
        return true;
      }
      try {
        if (stampOnceTheRowIsFree(epoch)) {
          stampedEpoch = epoch;
          return true;
        }
        if (goesOn()) {
          standByWithoutTheLease();
        }
      } catch (ProjectionEpochRegressionException regression) {
        if (pacing instanceof Pacing.OnCron && !leaseConfirmed) {
          // The local view alone says that this instance leads, and it can be behind: after a
          // stall of the process the cron may fire before the lease is found taken. The same fire
          // asks the leadership, which decides between the two causes.
          leaseGone();
          fireGoesOn = true;
          return false;
        }
        if (stillLeads(new AtomicBoolean())) {
          logger.error(
              "Projection '{}' cannot arm its epoch fence: leadership handed out epoch {} but the"
                  + " checkpoint row already stores epoch {}. Every commit would be rejected by the"
                  + " fence, so the projection would freeze silently — terminating it as ERROR and"
                  + " reporting health DOWN instead. {}",
              name.value(),
              regression.acquiredEpoch(),
              regression.storedEpoch(),
              regression.getMessage());
          fail(regression.getMessage());
          return false;
        }
        logger.info(
            "Projection '{}' was superseded before its takeover stamp landed: it was handed epoch"
                + " {} but the checkpoint row already stores epoch {}, written by the newer leader"
                + " that took over while this replica was stalled. This is an ordinary failover —"
                + " standing by and retrying acquisition, exactly as if the acquire itself had"
                + " lost. (A regression observed while this replica STILL held its lease is the"
                + " lease/checkpoint divergence, and terminates the runner instead.)",
            name.value(),
            regression.acquiredEpoch(),
            regression.storedEpoch());
        if (goesOn()) {
          standByWithoutTheLease();
        }
      } catch (RuntimeException e) {
        logger.warn(
            "Projection '{}' could not stamp takeover epoch {} on the checkpoint row — not"
                + " processing without the stamp (the epoch fence would stay inert for the"
                + " superseded leader); trying again",
            name.value(),
            epoch,
            e);
        lastFailure = describe(e);
        if (goesOn()) {
          waitForTheNextStamp();
        }
      }
      return false;
    }

    /**
     * Waits after a stamp that failed. A fire goes on with it, for as long as this instance leads:
     * the next one can be a day away.
     */
    private void waitForTheNextStamp() {
      switch (pacing) {
        case Pacing.OnAppend onAppend -> {
          enter(Phase.STANDBY);
          announceTheNextStamp(onAppend.standbyPollMillis());
          sleepQuietly(onAppend.standbyPollMillis());
        }
        case Pacing.OnCron _ -> {
          enter(Phase.DRAINING);
          Duration wait = retryBackoff(++stampFailures);
          announceTheNextStamp(wait.toMillis());
          fireGoesOn = waitWhileLeading(wait);
          if (!fireGoesOn && goesOn()) {
            standByWithoutTheLease();
          }
        }
      }
    }

    private void announceTheNextStamp(long millis) {
      logger.info("Projection '{}' stamps the checkpoint row again in {} ms", name.value(), millis);
    }

    /**
     * Stamps the epoch, and tries again with the backoff of a failed read while another transaction
     * holds the checkpoint row. It keeps the lease meanwhile: another replica would wait for the
     * same row.
     *
     * @return {@code false} when the run is stopping or has lost the lease
     */
    private boolean stampOnceTheRowIsFree(long epoch) {
      int waits = 0;
      while (true) {
        try {
          run.heldFromClose(
              () -> {
                checkpoint.stamp(epoch);
                return null;
              });
          endRowWaits();
          lastFailure = null;
          return true;
        } catch (CheckpointRowHeldException held) {
          enter(Phase.DRAINING); // it leads, and cannot begin yet
          recordRowWait();
          lastFailure = describe(held);
          waits++;
          Duration wait = retryBackoff(waits);
          logger.warn(
              "Projection '{}' waits for its checkpoint row before it processes anything; trying"
                  + " again in {} ms: {}",
              LogSanitizer.sanitizeForLog(name.value()),
              wait.toMillis(),
              held.getMessage());
          if (!waitWhileLeading(wait)) {
            return false;
          }
        }
      }
    }

    /**
     * Reads from the checkpoint to the end of the stream, page by page, and applies each page chunk
     * by chunk.
     *
     * @return whether an empty page was read and this instance still leads; {@code false} when the
     *     run is stopping or the lease is gone
     */
    private boolean drain() {
      failedTries = 0;
      chunkFailed = false;
      var poison = new ReadPoisonStreak(settings.readPoisonBound());
      try {
        while (goesOn()) {
          Optional<List<EventEnvelope>> page = readPage(poison);
          if (page.isEmpty()) {
            return false;
          }
          if (page.get().isEmpty()) {
            lastFailure = null;
            return run.isRunning() && goesOnLeading(new AtomicBoolean());
          }
          if (!applyPage(page.get())) {
            return false;
          }
        }
        return false;
      } finally {
        // The failed reads belong to the drain that made them, whatever ends it. A halt on a page
        // that cannot be read keeps them on the entry that is DOWN then, as a live one does.
        if (phase != Phase.ERROR) {
          failedReads.set(0);
        }
      }
    }

    /**
     * Reads the page after the checkpoint, and tries again until it can.
     *
     * @return the page, or empty when the run is stopping or has lost the lease
     */
    private Optional<List<EventEnvelope>> readPage(ReadPoisonStreak poison) {
      while (true) {
        metrics.sampleDeadLetterBacklog();
        GlobalOffset after = GlobalOffset.initial();
        boolean deciding = false;
        boolean readingPage = false;
        try {
          // The lease can be lost between two pages: no page is read without it. A look that throws
          // is a failed read: it says nothing about the lease, and the next try looks again.
          if (currentLease().isEmpty()) {
            return Optional.empty();
          }
          GlobalOffset position = checkpoint.position();
          deciding = true;
          after = run.heldFromClose(() -> start.decideUnderLeaseAt(position));
          readingPage = true;
          // The list of an event store of the application's own can fail too, and then the read
          // has.
          List<EventEnvelope> page =
              copyOf(events.readGlobalStream(after, settings.sizes().fetchSize()));
          failedReads.set(0);
          poison.reset();
          if (!chunkFailed || page.isEmpty()) {
            recovered();
          }
          return Optional.of(page);
        } catch (SubscriptionStartRefusedException refused) {
          throw logged(refused);
        } catch (Exception e) { // a store or a list in another language throws checked ones too
          endIfInterrupted(e);
          if (!run.isRunning() || Thread.currentThread().isInterrupted()) {
            // Cut short by an interrupt, of a stop or without one, from which a read is not held
            // back: no failure worth an ERROR, and no input to the bound of the unreadable pages.
            return Optional.empty();
          }
          int failures = failedReads.incrementAndGet();
          failedTries++;
          lastFailure = describe(e);
          // Only a read of the events says that an event cannot be read: of the page, or of the
          // oldest event, which a start asks for. A look at the lease or at the checkpoint can fail
          // with the same kind of exception and is an outage.
          ProjectionReadPoisonException unreadable =
              readingPage || (deciding && start.couldNotReadEvents())
                  ? poison.record(name.value(), after, e)
                  : null;
          if (unreadable != null) {
            String reason = unreadable.getMessage();
            if (!stillLeads(new AtomicBoolean())) {
              logger.warn(
                  "Projection '{}' lost leadership while a page could not be read; not halting, the"
                      + " next leader reads it again",
                  name.value(),
                  e);
              return Optional.empty();
            }
            if (haltOnUnreadable(unreadable, reason, e)) {
              throw unreadable;
            }
            return Optional.empty(); // told to stop first
          }
          Duration wait = retryBackoff(failures);
          logger.error(
              "Projection '{}' failed to read the event store ({} consecutive failure(s));"
                  + " retrying in {} ms",
              name.value(),
              failures,
              wait.toMillis(),
              e);
          if (!waitWhileLeading(wait)) {
            return Optional.empty();
          }
        }
      }
    }

    /**
     * Ends the run on a page that can never be read: an event type nobody registered, a corrupt
     * payload. Such a read fails the same way for good, and the failure rule never sees it because
     * nothing is processed, so it is tried again only up to a bound, which leaves room for a type
     * that is registered late. Only a leader halts on it; whoever leads next starts its own count.
     * Any other failed read is an outage and is tried again without one.
     *
     * @param unreadable the failure at the bound
     * @param reason its message
     * @return {@code false} when the run was told to stop first; nothing is logged then
     */
    private boolean haltOnUnreadable(
        ProjectionReadPoisonException unreadable, String reason, Exception read) {
      if (halt(unreadable, reason) == null) {
        return false;
      }
      logger.error(
          "Projection '{}' halting on a read/deserialization poison after {} attempt(s) — the"
              + " offending event can never be read on retry; not spinning forever",
          name.value(),
          settings.readPoisonBound(),
          read);
      return true;
    }

    /**
     * Applies {@code page} chunk by chunk, so that the failure rule meets exactly the chunk that
     * failed. After a failed one the rest is left, and the page is read again from the checkpoint.
     *
     * @return {@code false} when the run is stopping or has lost the lease
     */
    private boolean applyPage(List<EventEnvelope> page) {
      int size = settings.sizes().batchSize();
      for (int i = 0; i < page.size(); i += size) {
        if (!goesOn()) {
          return false;
        }
        switch (applyChunk(page.subList(i, Math.min(i + size, page.size())))) {
          case ChunkOutcome.Committed _, ChunkOutcome.GivenUp _ -> {
            batchesOfTheFire++;
            recovered();
            lastFailure = null;
          }
          case ChunkOutcome.Retry retry -> {
            lastFailure = describe(retry.cause());
            return waitForTheNextTry(retry.backoff());
          }
          case ChunkOutcome.RowHeld held -> {
            lastFailure = describe(held.cause());
            return waitForTheNextTry(held.backoff());
          }
          case ChunkOutcome.Rejected _ -> {
            return waitForTheNextTry(retryBackoff(1));
          }
          case ChunkOutcome.LeaseLost _, ChunkOutcome.Stopping _ -> {
            return false;
          }
          case ChunkOutcome.Terminal terminal -> throw terminal.failure();
        }
      }
      return true;
    }

    private boolean waitForTheNextTry(Duration wait) {
      failedTries++;
      chunkFailed = true;
      return waitWhileLeading(wait);
    }

    /** Says once that the failures in a row are over. */
    private void recovered() {
      if (failedTries > 0) {
        logger.info(
            "Projection '{}' recovered after {} consecutive failure(s)",
            LogSanitizer.sanitizeForLog(name.value()),
            failedTries);
      }
      failedTries = 0;
      chunkFailed = false;
    }

    /**
     * Waits before the next try of a leader, and looks at the lease every second meanwhile: the
     * waits grow to a minute, and an instance that lost its lease must not report that it leads for
     * as long.
     *
     * @return {@code false} when the run is stopping or has lost the lease
     */
    private boolean waitWhileLeading(Duration wait) {
      long end = System.nanoTime() + wait.toNanos();
      var probeFailureLogged = new AtomicBoolean();
      do {
        // Rounded up: a rest below a millisecond is one sleep and one look at the lease.
        long left = Math.ceilDiv(end - System.nanoTime(), 1_000_000L);
        if (!sleepQuietly(Math.clamp(left, 0, LEASE_CHECK_MILLIS)) || !run.isRunning()) {
          return false;
        }
        if (!goesOnLeading(probeFailureLogged)) {
          return false;
        }
      } while (end - System.nanoTime() > 0);
      return true;
    }

    /**
     * Whether the run may go on as the leader. An interrupt can cut the look at the lease short.
     */
    private boolean goesOnLeading(AtomicBoolean failureLogged) {
      return stillLeads(failureLogged) && goesOn();
    }

    /**
     * Whether this instance still holds the lease. Asked to tell the causes of an epoch regression
     * apart, before a halt on an unreadable page, and during a wait: nothing is processed on either
     * answer. A look that throws therefore answers yes, which keeps a regression and an unreadable
     * page loud when the lease cannot be looked at.
     *
     * @param failureLogged set once a failed look was logged, which logs the next ones no more
     */
    private boolean stillLeads(AtomicBoolean failureLogged) {
      try {
        return currentLease().isPresent();
      } catch (RuntimeException probeFailed) {
        if (failureLogged.compareAndSet(false, true)) {
          logger.warn(
              "Projection '{}' could not re-check leadership; assuming this replica still leads. An"
                  + " epoch regression then counts as the lease/checkpoint divergence, a page that"
                  + " cannot be read halts, and a wait before another try goes on",
              name.value(),
              probeFailed);
        }
        return true;
      }
    }
  }

  /** Returns {@code false} if interrupted (the interrupt flag is restored). */
  private static boolean sleepQuietly(long millis) {
    try {
      Thread.sleep(millis);
      return true;
    } catch (InterruptedException _) {
      Thread.currentThread().interrupt();
      return false;
    }
  }

  /**
   * Starts the counts of failures in a row again, and leaves a chunk still in flight behind: it
   * belongs to the term it began in. Called on the run's thread where it finds the lease gone and
   * before every live phase.
   */
  void beginTerm() {
    beginTerm(Waits.OF_THE_OUTCOME);
  }

  /** As {@link #beginTerm()}, for a caller that waits as {@code waits} says. */
  Term beginTerm(Waits waits) {
    var begun = new Term(waits);
    synchronized (termLock) {
      term = begun;
    }
    return begun;
  }

  /**
   * Commits {@code chunk}, and applies the failure rule when that fails. After a {@link
   * ChunkOutcome.Terminal} it returns that same outcome and commits nothing.
   *
   * <p>An {@link Error} of the projection leaves this method. Under {@link FailureRule#THROW} the
   * failure of the chunk and the rejection of its commit leave it as well.
   *
   * @param chunk the events after the checkpoint, not empty
   * @return what the chunk came to
   */
  ChunkOutcome applyChunk(List<EventEnvelope> chunk) {
    return applyChunk(chunk, term);
  }

  /**
   * As {@link #applyChunk(List, Term)}, for a listener that code of the application calls. That may
   * be on the thread of the run, inside its loop: an interrupt then ends the chunk here, with the
   * thread's flag set, and never reaches the caller as the {@code Error} that leaves the loop.
   */
  ChunkOutcome applyDelivered(List<EventEnvelope> delivered, Term of) {
    try {
      return applyChunk(delivered, of);
    } catch (RunInterruptedError _) {
      return new ChunkOutcome.Stopping();
    }
  }

  /**
   * As {@link #applyChunk(List)}, for a chunk that was read in {@code of}. Once that term is over
   * the chunk is abandoned, also when this instance leads again: its failures are not for the lease
   * held now to settle.
   */
  ChunkOutcome applyChunk(List<EventEnvelope> delivered, Term of) {
    ChunkOutcome.Terminal haltedBefore = halted;
    if (haltedBefore != null) {
      return haltedBefore;
    }
    var attempt = new Attempt(of);
    // The list of a subscription or an event store of the application's own can run code of the
    // application, and fail or wait in it. It is read once, before the chunk begins: a failure is
    // no failure of the projection, and nothing that follows waits for it under the lease.
    List<EventEnvelope> chunk;
    try {
      chunk = copyOf(delivered);
    } catch (Exception listFailed) { // a list in another language throws checked ones too
      if (throwsFailures()) {
        throw listFailed;
      }
      endIfInterrupted(listFailed);
      attempt.notBegun("read the events of", listFailed);
      return retryNotBegun(attempt);
    }
    try {
      // The chunk and its checkpoint commit run with close()'s interrupt held back: an interrupt
      // landing in them would fail the commit at the socket and hand an intact chunk to the
      // failure rule (SKIP or DLQ would then move past it). close() waits for it.
      boolean leads = run.heldFromClose(() -> commitUnderTheLease(chunk, attempt));
      if (attempt.notBegun != null) {
        return retryNotBegun(attempt);
      }
      if (attempt.afterTheEnd) {
        logger.info(
            "Projection '{}' is stopping; a batch that arrived after its run is not applied and is"
                + " read again on the next start",
            LogSanitizer.sanitizeForLog(name.value()));
        return new ChunkOutcome.Stopping();
      }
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
      if (throwsFailures()) {
        throw fenced;
      }
      return commitRejected(fenced, attempt);
    } catch (CheckpointRowHeldException held) {
      // Another transaction holds the checkpoint row: a chunk whose instance froze or lost its
      // connection (this one's own among them), or a dead-letter replay. The chunk never started
      // and its events are not at fault, so this never reaches the failure rule: SKIP and DLQ
      // would give a healthy chunk up and HALT would stop the projection, all because of a
      // transaction that ends by itself or by an operator's hand.
      report(attempt, this::recordRowWait);
      Duration wait = retryBackoff(attempt.term.notSaved());
      logger.warn(
          "Projection '{}' waits for its checkpoint row; reading again from the checkpoint{}: {}",
          LogSanitizer.sanitizeForLog(name.value()),
          attempt.term.named(" after %dms", wait),
          held.getMessage());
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
      if (throwsFailures()) {
        throw e; // as it is, a checked one too
      }
      BatchFailures failures = attempt.term.failed(chunk.getFirst().globalOffset(), e);
      tellTheApplication(e);
      // Recorded BEFORE the rule: a dead-lettered or skipped chunk would otherwise leave the health
      // entry at 0 errors (UP) while the checkpoint advances past it.
      report(attempt, this::recordHealthError);
      return settle(chunk, e, failures, attempt);
    }
  }

  /**
   * The lease could not be looked at, or the list of the chunk could not be read, so the chunk
   * never started: its events are not at fault, and this never reaches the failure rule. It is a
   * failed checkpoint save in all but the words.
   */
  private ChunkOutcome retryNotBegun(Attempt attempt) {
    if (!run.isRunning()) {
      logAbandonedByStop();
      return new ChunkOutcome.Stopping();
    }
    report(attempt, this::recordHealthError);
    Duration wait = retryBackoff(attempt.term.notSaved());
    logger.warn(
        "Projection '{}' could not {} a batch; reading again from the checkpoint{}",
        LogSanitizer.sanitizeForLog(name.value()),
        attempt.whatFailed,
        attempt.term.named(" after %dms", wait),
        attempt.notBegun);
    return new ChunkOutcome.Retry(wait, attempt.notBegun);
  }

  /**
   * Processes {@code chunk} and moves the checkpoint to its end under the lease held.
   *
   * <p>The lease is looked at first: the commit advances the checkpoint, and a stale leader that
   * regresses or races it is the split-brain the lease guards against. {@link
   * SubscriptionLeadership#NOOP} always leads, at epoch 0, which is not fenced.
   *
   * @return {@code false} when this instance does not lead, when the run is over, or when the chunk
   *     could not begin; the attempt says which, and nothing was processed
   */
  private boolean commitUnderTheLease(List<EventEnvelope> chunk, Attempt attempt) {
    // Before the look: the clock can be one of the application's own, and wait.
    OptionalLong start = clockReading();
    Optional<SubscriptionLeadership.Lease> lease;
    try {
      lease = currentLease();
    } catch (RuntimeException lookFailed) {
      attempt.notBegun("look at its lease before", lookFailed);
      return false;
    }
    // The run after the lease: the next run of the projection begins only once this one has ended,
    // so a chunk that outlasted its run cannot commit under the lease of the next one. Terms do not
    // tell the two apart, because each run has a consumer of its own.
    if (run.hasEnded()) {
      attempt.afterTheEnd = true;
      return false;
    }
    // The term after the lease: a term ends before the next lease is asked for, so a chunk of an
    // earlier one cannot find the new lease and its own term still in progress.
    if (lease.isEmpty() || attempt.term != term) {
      return false;
    }
    attempt.lease = lease.get();
    commit(chunk, lease.get().epoch(), start);
    return true;
  }

  /** Whether the failure of a chunk belongs to the caller of {@link #applyChunk}. */
  private boolean throwsFailures() {
    return settings.onFailure() == FailureRule.THROW;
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
    synchronized (termLock) {
      if (attempt.term == term) {
        record.run();
      }
    }
  }

  /**
   * Processes {@code chunk} and moves the checkpoint to its end under {@code epoch}, and records
   * the metrics of the attempt. A commit the processor's guards reject is not counted as failed,
   * nor is a checked exception under {@link FailureRule#THROW}.
   *
   * @param start the clock before the chunk; empty when it could not be read
   */
  private void commit(List<EventEnvelope> chunk, long epoch, OptionalLong start) {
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
      if (e instanceof RuntimeException || !throwsFailures()) {
        metrics.recordFailed(name);
      }
      throw e;
    } finally {
      if (start.isPresent()) {
        clockReading().ifPresent(now -> metrics.recordDuration(name, now - start.getAsLong()));
      }
    }
  }

  /**
   * The clock, for the duration metric; empty when a clock of the application's own throws. A chunk
   * is not at fault for that: thrown on, it would reach the failure rule, which could give up a
   * chunk that was never processed, or one that was committed.
   */
  private OptionalLong clockReading() {
    try {
      return OptionalLong.of(time.nanoTime());
    } catch (Exception clockFailed) { // a clock in another language throws checked ones too
      if (clockFailureLogged.compareAndSet(false, true)) {
        logger.warn(
            "Projection '{}' could not read its clock; the duration of such a batch is not"
                + " recorded. Logged once",
            LogSanitizer.sanitizeForLog(name.value()),
            clockFailed);
      }
      return OptionalLong.empty();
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
   * @return the failure to halt with, or {@code null} when the rejection is tolerated or the term
   *     of the chunk is over, whose rejections do not count for the next one
   */
  private ProjectionCheckpointDivergedException repeated(
      ProjectionCommitFencedException fenced, Attempt attempt) {
    long position;
    try {
      position = checkpoint.position().value();
    } catch (RuntimeException _) {
      // Whether the checkpoint moved is unknown; the next rejection decides.
      return null;
    }
    boolean repeats;
    synchronized (termLock) {
      repeats = attempt.term == term && rejections.repeatsAt(position);
    }
    return repeats
        ? new ProjectionCheckpointDivergedException(name.value(), position, fenced)
        : null;
  }

  private void logDiverged(ProjectionCheckpointDivergedException diverged) {
    logger.error(
        "Projection '{}' halting on a configuration error: {}",
        LogSanitizer.sanitizeForLog(name.value()),
        diverged.getMessage());
  }

  /** The dead letter for the range of a failed chunk. It asks the failure for its message. */
  private ProjectionDeadLetterEntry deadLetterOf(GivingUp dead) {
    Exception error = dead.failure();
    return new ProjectionDeadLetterEntry(
        name,
        dead.from(),
        dead.to(),
        dead.size(),
        error.getClass().getName(),
        // Persisted free text, sanitized at the projection_dead_letters sink.
        LogSanitizer.sanitizeFreeText(error.getMessage()),
        dead.failures().inARow(),
        time.instant());
  }

  /**
   * Writes the range of a failed chunk to the dead-letter store. The caller must not advance the
   * checkpoint when the write fails: the range would be lost from the read model with only a log
   * line to show for it.
   *
   * @return {@code false} when the store refused the entry
   */
  private boolean writeDeadLetter(ProjectionDeadLetterEntry entry) {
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
  private void recordRowWait() {
    rowWaits.incrementAndGet();
  }

  /** Ends the count of the waits for the checkpoint row. */
  private void endRowWaits() {
    rowWaits.set(0);
  }

  /** The waits in a row for the checkpoint row, for the health entry. */
  int rowWaits() {
    return rowWaits.get();
  }

  /** The wait after the {@code failed}-th failed read, save or row wait in a row. */
  private Duration retryBackoff(int failed) {
    return ResilientPollLoop.backoffDelay(
        settings.retryInitialBackoff(), settings.retryMaxBackoff(), failed);
  }

  /** The wait after a chunk's {@code failed}-th failure in a row. */
  private Duration failureBackoff(int failed) {
    return Duration.ofMillis(
        settings.failureBackoffUnit().toMillis()
            * Math.min(1L << Math.min(failed, 16), MAX_FAILURE_BACKOFF_UNITS));
  }

  /** The failed reads this consumer's own health view adds while live; {@code null} for none. */
  void countReadsOf(ReadFailureAware live) {
    liveReads = live;
  }

  /** A view of this run for the health contributor, see {@link RunnerHealthView}. */
  SubscriptionLifecycle healthView() {
    return healthView(SubscriptionLifecycleState.STOPPED);
  }

  /**
   * As {@link #healthView()}, for a runner whose entry reads another state once the run has failed.
   *
   * @param inError the state the view reads in {@link Phase#ERROR}
   */
  SubscriptionLifecycle healthView(SubscriptionLifecycleState inError) {
    return new RunnerHealthView(inError);
  }

  /**
   * Shows the run to the health contributor, so that a replica that stands by or catches up has an
   * entry instead of none. {@link Phase#STOPPED} reads {@link SubscriptionLifecycleState#STOPPED},
   * which the contributor reports as DOWN, {@link Phase#ERROR} reads what the runner asked for, and
   * in every other phase the subscription is alive here. A run in ERROR is over, and its runner
   * marks the entry terminally DOWN, whatever the state is.
   *
   * <p>What makes the entry of a standby useful: the contributor measures the lag against the
   * checkpoint the run commits to, which every replica shares, so the entry answers whether the
   * subscription makes progress anywhere. A healthy leader keeps the lag low and every standby
   * reports UP. A subscription frozen on every replica reads DEGRADED everywhere, never DOWN, with
   * the growing lag in its detail. Alert on {@code streamrune.subscriptions.lag} to catch it.
   *
   * <p>The view reports the role the runner plays under its lease ({@link RunnerLeaseRole}). Its
   * errors are holes in the shared read model, so they survive a standby ({@link
   * StandbyKeepsErrors}). The failed reads in a row count as errors while they last ({@link
   * ReadFailureAware}): a replica that cannot read the next page reads DEGRADED, not UP. While the
   * view stays registered through the live phase, for a live subscription that is no {@link
   * SubscriptionLifecycle}, it adds that subscription's failed reads. The waits in a row for a held
   * checkpoint row count the same way and end with the lease.
   *
   * <p>The runner owns the lifecycle, so the operations that would change it throw.
   */
  private final class RunnerHealthView
      implements SubscriptionLifecycle, LeaseRoleAware, ReadFailureAware, StandbyKeepsErrors {

    private final SubscriptionLifecycleState inError;

    RunnerHealthView(SubscriptionLifecycleState inError) {
      this.inError = inError;
    }

    @Override
    public LeaseRole leaseRole() {
      return RunnerLeaseRole.of(leadership, name);
    }

    @Override
    public int consecutiveReadFailures() {
      ReadFailureAware live = liveReads;
      return failedReads.get()
          + rowWaits.get()
          + (live == null ? 0 : live.consecutiveReadFailures());
    }

    @Override
    public SubscriptionLifecycleState state() {
      return switch (phase) {
        case STOPPED -> SubscriptionLifecycleState.STOPPED;
        case ERROR -> inError;
        default -> SubscriptionLifecycleState.RUNNING;
      };
    }

    @Override
    public boolean isRunning() {
      return state() == SubscriptionLifecycleState.RUNNING;
    }

    @Override
    public void start() {
      throw new UnsupportedOperationException("lifecycle owned by the projection's runner");
    }

    @Override
    public void pause() {
      throw new UnsupportedOperationException("projections cannot be paused here");
    }

    @Override
    public void resume() {
      throw new UnsupportedOperationException("projections cannot be resumed here");
    }

    @Override
    public void close() {
      // The runner owns the lifecycle and unregisters the entry at the end of the run.
    }
  }

  /**
   * A failure's message, or its class name when it has none or its {@code getMessage()} throws. An
   * application's exception class may do that, and must not replace the failure it stands for.
   */
  static String describe(Throwable failure) {
    String message;
    try {
      message = failure.getMessage();
    } catch (Exception _) {
      message = null;
    }
    return message != null ? message : failure.getClass().getName();
  }

  /**
   * {@code failure} for a line of the log, which asks it for its message. One whose {@code
   * getMessage()} throws would end the thread that logs it: its class name and stack stand for it.
   */
  static Throwable loggable(Throwable failure) {
    try {
      failure.getMessage();
      return failure;
    } catch (Exception _) {
      var standIn = new RuntimeException(failure.getClass().getName());
      standIn.setStackTrace(failure.getStackTrace());
      return standIn;
    }
  }

  private static boolean isEpochFence(ProjectionCommitFencedException fenced) {
    return fenced.guard() == ProjectionCommitFencedException.Guard.EPOCH_FENCE;
  }

  /**
   * The lease this instance holds now. A leadership in another language throws checked exceptions
   * too; they arrive unchecked, so that every look treats each failure alike.
   */
  private Optional<SubscriptionLeadership.Lease> currentLease() {
    try {
      return leadership.current(leaseName);
    } catch (Exception lookFailed) {
      endIfInterrupted(lookFailed);
      throw unchecked(lookFailed);
    }
  }

  /** Whether this instance still holds the lease a chunk began under and no newer term began. */
  private boolean leaseKept(Attempt attempt) {
    if (attempt.term != term) {
      return false;
    }
    boolean kept = currentLease().filter(attempt::beganUnder).isPresent();
    // The term again, after the lease: the answer may be older than the term that began meanwhile.
    return kept && attempt.term == term;
  }

  /**
   * Whether this instance leads again since the chunk began, under a newer lease or in a newer
   * term. A lease that is merely lost is no such case.
   */
  private boolean isLate(Attempt attempt) {
    if (attempt.term != term) {
      return true;
    }
    boolean ledAgain;
    try {
      ledAgain = currentLease().filter(now -> !attempt.beganUnder(now)).isPresent();
    } catch (RuntimeException _) {
      ledAgain = false; // unknown; the chunk is judged as one of the lease it began under
    }
    return ledAgain || attempt.term != term;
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
      return leaseKept(attempt);
    } catch (RuntimeException _) {
      return true; // unknown; a failure to look the lease up must not hide the halt
    }
  }

  /**
   * Halts the run, and the consumer with it, under the lease the chunk began under. {@code line} is
   * logged once the run is halted, so a run that ended or was told to stop first leaves no line
   * about a halt. {@code lost} is run instead of the halt when the lease or the term is gone.
   *
   * @param reason the message of the failure, which the caller has asked for: nothing of the
   *     application is called between the look at the lease and the halt
   */
  private ChunkOutcome halt(
      Attempt attempt, RuntimeException failure, String reason, Runnable line, Runnable lost) {
    boolean may = mayHalt(attempt);
    ChunkOutcome.Terminal terminal = null;
    synchronized (termLock) {
      may = may && attempt.term == term;
      if (may) {
        terminal = halt(failure, reason);
      }
    }
    if (!may) {
      lost.run();
      return new ChunkOutcome.LeaseLost();
    }
    if (terminal == null) {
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
    ProjectionCheckpointDivergedException diverged = repeated(fenced, attempt);
    if (diverged == null) {
      line.run();
      return new ChunkOutcome.Rejected(fenced);
    }
    return halt(attempt, diverged, diverged.getMessage(), () -> logDiverged(diverged), line);
  }

  /** Applies the failure rule to a chunk whose failure is counted and recorded. */
  private ChunkOutcome settle(
      List<EventEnvelope> chunk, Exception e, BatchFailures failures, Attempt attempt) {
    if (!run.isRunning()) {
      logAbandonedByStop(); // the failure may be the stop itself
      return new ChunkOutcome.Stopping();
    }
    return switch (settings.onFailure()) {
      case HALT -> retryOrHalt(e, failures, attempt);
      case SKIP, DLQ -> retryOrGiveUp(chunk, e, failures, attempt);
      case THROW -> throw new IllegalStateException("A failure under THROW is the caller's", e);
    };
  }

  private ChunkOutcome retryOrGiveUp(
      List<EventEnvelope> chunk, Exception e, BatchFailures failures, Attempt attempt) {
    ProjectionErrorClass errorClass = classify(e);
    if (failures.isRetried(errorClass, settings.maxFailuresInARow())) {
      return retryTransient(e, failures, attempt);
    }
    // Asked here too, so that a runner that has lost its lease does not log that it skips.
    ChunkOutcome refusal = refusal(e, failures, attempt);
    if (refusal != null) {
      return refusal;
    }
    var givenUp = GivingUp.of(chunk, e, failures, attempt);
    return settings.onFailure() == FailureRule.SKIP
        ? skip(givenUp)
        : deadLetter(givenUp, errorClass);
  }

  /**
   * Why a chunk must not be given up, or {@code null} when it may be: this instance holds the lease
   * the chunk began under, no newer term has begun and the run goes on.
   *
   * <p>The advance is a forward move the monotonic guard cannot reject, and nothing fences the
   * dead-letter store, so a stale leader must make neither. The next leader reads the chunk again,
   * and gives it up again. A lease acquired since the chunk began does not count: whoever drives
   * the run under it has read the chunk again.
   *
   * <p>The answer is as old as the last call that follows it, so each write asks for its own, after
   * everything the application has a part in.
   */
  private ChunkOutcome refusal(Exception e, BatchFailures failures, Attempt attempt) {
    return refusal(e, failures, attempt, false);
  }

  /**
   * As {@link #refusal(Exception, BatchFailures, Attempt)}, also for the advance that follows a
   * dead letter. Once the entry is written, a stop alone does not keep the checkpoint back: the run
   * is there until its thread ends, and the entry and the checkpoint belong together.
   *
   * @param deadLettered whether the chunk's dead letter is written
   */
  private ChunkOutcome refusal(
      Exception e, BatchFailures failures, Attempt attempt, boolean deadLettered) {
    boolean kept;
    try {
      kept = leaseKept(attempt);
    } catch (RuntimeException lookFailed) {
      return retryUnderAnUnknownLease(e, lookFailed, failures, attempt, deadLettered);
    }
    if (!kept) {
      logLeaseGone(
          attempt,
          () ->
              logger.info(
                  "Projection '{}' lost leadership before a {} checkpoint advance; abandoning batch"
                      + " and standing by",
                  name.value(),
                  settings.onFailure()));
      return new ChunkOutcome.LeaseLost();
    }
    // After the term: a run that goes on now went on when the term was looked at.
    if (deadLettered ? run.hasEnded() : !run.isRunning()) {
      if (deadLettered) {
        logger.info(
            "Projection '{}' has stopped; the failed batch is dead-lettered but the checkpoint has"
                + " not moved past it: it is read again on the next start, and its entry is"
                + " refreshed if it fails again",
            LogSanitizer.sanitizeForLog(name.value()));
      } else {
        logAbandonedByStop();
      }
      return new ChunkOutcome.Stopping();
    }
    return null;
  }

  /** Whether this instance may give the chunk up is unknown, so the chunk is tried again. */
  private ChunkOutcome retryUnderAnUnknownLease(
      Exception e,
      RuntimeException lookFailed,
      BatchFailures failures,
      Attempt attempt,
      boolean deadLettered) {
    Duration wait = failureBackoff(failures.inARow());
    logger.warn(
        "{}: Projection '{}' could not look at its lease before it gives a batch up{}; the batch is"
            + " {}, retrying from checkpoint. The batch failed with: {}",
        settings.onFailure(),
        name.value(),
        attempt.term.named(" (backoff %dms)", wait),
        deadLettered
            ? "dead-lettered but the checkpoint has not moved past it"
            : "neither skipped nor dead-lettered",
        e.getMessage(),
        lookFailed);
    return new ChunkOutcome.Retry(wait, unchecked(e));
  }

  /**
   * A list that neither runs code of the application nor lets the projection or its processor
   * change it: the range of a chunk that is given up is read from it after both had it.
   */
  private static List<EventEnvelope> copyOf(List<EventEnvelope> events) {
    return Collections.unmodifiableList(new ArrayList<>(events));
  }

  /** A chunk that is given up. */
  private record GivingUp(
      GlobalOffset from,
      GlobalOffset to,
      int size,
      Exception failure,
      BatchFailures failures,
      Attempt attempt) {

    static GivingUp of(
        List<EventEnvelope> chunk, Exception failure, BatchFailures failures, Attempt attempt) {
      return new GivingUp(
          chunk.getFirst().globalOffset(),
          chunk.getLast().globalOffset(),
          chunk.size(),
          failure,
          failures,
          attempt);
    }

    /** The epoch the advance of the checkpoint is fenced with: the one the chunk began under. */
    long epoch() {
      return attempt.lease.epoch();
    }
  }

  private ChunkOutcome retryOrHalt(Exception e, BatchFailures failures, Attempt attempt) {
    int inARow = failures.inARow();
    Duration wait = failureBackoff(inARow);
    logger.warn(
        "Error processing batch for projection '{}' (attempt {}/{}{}). Events will be re-processed.",
        name.value(),
        inARow,
        settings.maxFailuresInARow(),
        attempt.term.named(BACKOFF, wait),
        e);
    if (inARow < settings.maxFailuresInARow()) {
      return new ChunkOutcome.Retry(wait, unchecked(e));
    }
    Runnable lost =
        () ->
            logLeaseGone(
                attempt,
                () ->
                    logger.info(
                        "Projection '{}' lost leadership while the batch failed; not halting,"
                            + " abandoning batch and standing by",
                        name.value()));
    if (!mayHalt(attempt)) {
      lost.run();
      return new ChunkOutcome.LeaseLost();
    }
    var failure =
        new RuntimeException(
            "Projection '" + name.value() + "' halted after " + inARow + " consecutive failures",
            e);
    return halt(
        attempt,
        failure,
        describe(e),
        () ->
            logger.error(
                "Projection '{}' halted after {} consecutive failures", name.value(), inARow),
        lost);
  }

  private ChunkOutcome skip(GivingUp skipped) {
    logger.warn(
        "SKIP: Projection '{}' skipping batch [{}-{}] of {} event(s) after {} failure(s) in a row"
            + " due to error: {}",
        name.value(),
        skipped.from().value(),
        skipped.to().value(),
        skipped.size(),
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
          settings.maxFailuresInARow());
    } else {
      logger.warn(
          "DLQ: Projection '{}' POISON error — dead-lettering after first failure and"
              + " continuing: {}",
          name.value(),
          e.getMessage(),
          e);
    }
    ProjectionDeadLetterEntry entry = deadLetterOf(dead);
    ChunkOutcome refusal = refusal(e, dead.failures(), dead.attempt());
    if (refusal != null) {
      return refusal;
    }
    boolean written = run.heldFromClose(() -> writeDeadLetter(entry));
    if (!written) {
      // The store being down is a transient failure of the infrastructure, not a reason to skip.
      Duration wait = failureBackoff(inARow);
      logger.warn(
          "DLQ: Projection '{}' dead-letter WRITE failed (attempt {}/{}{}) —"
              + " transient infra failure; not advancing, retrying from checkpoint",
          name.value(),
          inARow,
          settings.maxFailuresInARow(),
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
        settings.onFailure(),
        name.value(),
        failures.describe(settings.maxFailuresInARow()),
        attempt.term.named(BACKOFF, wait),
        e.getMessage(),
        e);
    return new ChunkOutcome.Retry(wait, unchecked(e));
  }

  /**
   * Ends the run when {@code failure} is the exception of an interrupt, which code in another
   * language lets out undeclared. Whoever asked would take it for an outage and go on: to ask for
   * the lease, to read, to halt.
   *
   * <p>Only inside the loop of the run. The thread of a live subscription tries the batch again:
   * ended, it would leave the run waiting for batches that never come.
   */
  private void endIfInterrupted(Exception failure) {
    if (failure instanceof InterruptedException && Thread.currentThread() == loopThread) {
      Thread.currentThread().interrupt(); // cleared when the exception was thrown
      throw new RunInterruptedError();
    }
  }

  /**
   * Leaves the loop of an interrupted run from wherever it is. An {@code Error}, so that nothing on
   * the way takes it for a failure of the lease, of a read or of a chunk. {@link Loop#turn} catches
   * it, and {@link #applyDelivered} where code of the application is in between.
   */
  @SuppressWarnings({"serial", "java:S1194"})
  private static final class RunInterruptedError extends Error {
    RunInterruptedError() {
      super("the run was interrupted", null, false, false);
    }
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
   * and given up again. The dead-letter store keeps one entry per first offset, which covers the
   * longest range saved for it.
   */
  private ChunkOutcome moveOn(GivingUp givenUp) {
    ChunkOutcome refusal =
        refusal(
            givenUp.failure(),
            givenUp.failures(),
            givenUp.attempt(),
            settings.onFailure() == FailureRule.DLQ);
    if (refusal != null) {
      return refusal;
    }
    long start = givenUp.from().value();
    GlobalOffset end = givenUp.to();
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
