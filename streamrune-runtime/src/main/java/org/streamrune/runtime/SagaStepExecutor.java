package org.streamrune.runtime;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Supplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.streamrune.core.CommandBus;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.OptimisticLockException;
import org.streamrune.core.StreamRuneMetrics;
import org.streamrune.core.saga.LoadedSaga;
import org.streamrune.core.saga.SagaCommand;
import org.streamrune.core.saga.SagaId;
import org.streamrune.core.saga.SagaOrchestrator;
import org.streamrune.core.saga.SagaOrigin;
import org.streamrune.core.saga.SagaState;
import org.streamrune.core.saga.SagaStateSerializationException;
import org.streamrune.core.saga.SagaStatus;
import org.streamrune.core.saga.SagaStore;
import org.streamrune.core.saga.SagaStore.AppliedEvent;
import org.streamrune.core.saga.SagaTypeCollisionException;
import org.streamrune.core.saga.SagaUnstampedCompensationEpisodeException;
import org.streamrune.core.tracing.StreamRuneTracing;
import org.streamrune.core.types.EventId;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.LogSanitizer;
import org.streamrune.core.types.SagaType;

/**
 * Executes a single saga step for one {@link SagaTrigger}. Adapter-agnostic: routing and load stay
 * in the adapters ({@code SagaRunner}/{@code SagaTimeoutRunner}); this class only advances an
 * already-loaded saga.
 *
 * <p>All five triggers are implemented: {@code ForwardStep} (evolve/handle/dispatch forward, with
 * classified failure handling on a failed command and COMPENSATING-resume routing), {@code
 * ResumeCompensation} (re-drive an already-claimed episode at its current version), {@code
 * ResumeFaultedEpisode} (the operator's resume of a give-up FAULTED episode, the same re-drive
 * behind the same key-age guard as a replayed resume), {@code ClaimTimeout} (fresh CAS-claim to
 * COMPENSATING, then compensate), and {@code CompensateForwardFault} (the operator's compensation
 * of a forward-faulted saga with nothing left to drain: the same fresh claim, from the FAULTED
 * row). This executor is the sole writer of saga status transitions and the sole caller of {@code
 * SagaCommandDispatch}.
 *
 * <p><b>Forward-command failures are classified, not blindly compensated.</b> A failed forward
 * command is routed by {@link SagaCommandDispatch#forwardVerdict}: PROVEN retry-later evidence (an
 * OPEN circuit breaker, an interceptor veto, a lock not acquired, a JDBC blip, a key-store outage,
 * an aggregate holding an event stored at a schema version this replica does not read yet) leaves
 * the saga untouched and propagates for redelivery ({@link #forwardRetryLater}); a naming or
 * registration refusal quarantines the event ({@link #forwardQuarantined}); a business rejection —
 * and any failure that cannot be PROVEN retriable — takes the claim-first compensation branch
 * ({@link #claimFirstAndCompensate}). The asymmetric default is deliberate: compensating is halted
 * and bounded, whereas an unbounded batch retry of a deterministic failure wedges every listener on
 * the subscription.
 *
 * <p>The two admission gates in that list — {@code CircuitBreakerOpenException} and {@code
 * SagaCommandVetoedException} — are the same event in two spellings (an interceptor's {@code
 * before()} refusing, by throwing and by returning {@code false}), and they are treated alike.
 * Neither decides anything about the business, so neither may trigger an undo.
 *
 * <p><b>A refusal of the dispatch's own bindings is never a reason to compensate.</b> The command
 * bus refuses a command whose bound reserved correlation id is not the bound saga origin's ({@code
 * ReservedCorrelationIdException}), and one whose bindings name another saga than the one its
 * dispatch handed it ({@link SagaBindingsMismatchException}); a saga dispatch binds them together,
 * so either refusal of a saga's command says that a framework invariant failed on that dispatch
 * ({@link SagaCommandDispatch#isBindingRefusal}), not that the business said no. On the forward
 * path the step ends as a retry-later failure ({@link #forwardBindingRefused}), on the compensation
 * path the episode stays {@code COMPENSATING} as an attempted re-drive ({@link
 * SagaCommandDispatch#compensateAndClassify}); both log it at {@code ERROR}.
 *
 * <p><b>The forward fence.</b> With {@link #forwardFence()} on, every forward command is dispatched
 * fenced ({@link SagaCommandDispatch#dispatch}): the event store refuses it, storing nothing, once
 * the saga row carries a compensation episode, is terminal or is gone. A refusal is routed before
 * any other classification of a failed forward command ({@link #routeFencedStep}): the step reads
 * the row again and goes on from it — it resumes the open episode under its stamp, or stops at a
 * saga that has ended — and claims nothing of its own. A compensation command is never fenced.
 *
 * <p><b>Create-first genesis.</b> A fresh start event evolves from {@code initialState}; the
 * executor then writes the genesis-pending row ({@link SagaStore#createGenesisPending}: version 1,
 * {@code genesis_applied = FALSE}) BEFORE the first forward command is dispatched, dispatches, and
 * commits the genesis with {@link SagaStore#applyEvent}({@code startPath = true}), which stamps
 * {@code genesis_applied = TRUE}, {@code last_applied_offset} and version 2. Every crash point
 * converges on rerun: a redelivered start over a genesis-pending row re-evolves from {@code
 * initialState} and re-dispatches (committed indices dedup on their offset-stable forward keys);
 * over an applied genesis it is {@code SKIPPED_DEDUP}. A start whose evolve is already terminal is
 * written complete with {@link SagaStore#create} (nothing to dispatch). A correlated event on an
 * absent row is {@code SKIPPED_NO_ROW} — the executor never creates rows for correlated events; a
 * correlated replay feed over a genesis-pending row that is not a claimed compensation episode is
 * {@code SKIPPED_GENESIS_PENDING} (nothing dispatched, nothing written — the live path holds such
 * an event, and a drain defers it); a correlated redelivery at or below {@code last_applied_offset}
 * (live), or equal to it or to {@code last_replayed_offset} (replay), is {@code SKIPPED_DEDUP}.
 * Both genesis-path creates carry {@code ForwardStep.sagaOwnsDeadLetterRecord} as the row's initial
 * shield: a saga that already owns dead-letter entries (the row-less residual, and the correlated
 * events held behind it) must not get an unshielded row when its genesis finally lands. A live
 * event never revives a FAULTED saga; a replay re-drive routes on {@link
 * LoadedSaga#effectiveStatus()} — the recorded pre-fault status — so a faulted COMPENSATING episode
 * resumes and a faulted genesis-pending row re-evolves. The single fault write is {@link
 * SagaStore#markFaulted} (no state write; it records {@code pre_fault_status}).
 *
 * <p><b>Every compensation episode is stamped.</b> A forward step whose {@code evolve()} yields a
 * state with {@code status() == COMPENSATING} enters the compensation episode through the event
 * write that follows its forward loop — {@link SagaStore#applyEvent}, on a start event and on a
 * correlated event alike — and the store stamps that write with claim semantics ({@code
 * episode_version} = the version the row lands at, {@code episode_claimed_at} = now, the applied
 * event as the cause: the episode stamp rule, {@link SagaStore#claimCompensating}). The status and
 * the stamp ride in one statement, so there is no crash point between "row is COMPENSATING" and
 * "episode stamped": a crash before the write leaves a forward row (the redelivered event
 * re-evolves, and the forward commands already dispatched dedup on their offset-stable forward
 * keys), a crash after it leaves a stamped episode that the redelivery resumes under that episode's
 * own keys. The executor never inserts a row at {@code COMPENSATING}: the genesis-pending row of a
 * start event that has commands to dispatch is never {@code COMPENSATING} before a claim or the
 * event write after its forward loop makes it so ({@link #genesisStep}), because a {@code
 * COMPENSATING} row is a claimed episode to every other path from the statement that writes it.
 * Every resume — a {@code ForwardStep} over a COMPENSATING row, {@code ResumeCompensation}, {@code
 * ResumeFaultedEpisode} — therefore reads the stamp with no fallback and refuses a row without one
 * ({@link #requireStampedEpisode}).
 *
 * <p><b>The executor never computes a stamp value.</b> The stamp of an episode is three values the
 * store writes in one statement: the episode version, which scopes the compensation idempotency
 * keys; the claim instant, which the key-age guards measure from; and the cause, which is the
 * causation id of the episode's compensation commands. Every dispatch of a compensation command
 * takes all three from a saga row read after the write that stamped the episode, through {@link
 * #requireStampedEpisode} and nowhere else: a resume takes them from the row its adapter loaded,
 * and a call that opens an episode with a claim of its own reads the row back after the claim
 * ({@link #readClaimedEpisode}) before it dispatches anything. The executor computes one version
 * only, {@code rowVersion + 1}: the version its own claim landed the row at. It is the
 * optimistic-lock token of the terminal or fault write and the mark by which the read recognises
 * the claimed row; it is never a stamp value. That number is the episode version only when the
 * claim was the stamping write; a claim over a row that already carries a stamp (a row a tool
 * wrote, or a store whose stamps are not "the version the claim landed at") keeps the stamp it
 * found, which is why the stamp is read and not derived. The call that opens an episode and every
 * path that resumes it — a redelivery, a later event, a second replica's delivery, the timeout
 * runner, the compensation-retry sweeper, an operator — therefore present the same keys to the
 * command inbox, sequentially or concurrently, and each compensation command is stored once.
 *
 * <p><b>Why the read after the claim needs no transaction.</b> A stamp is immutable: no statement
 * of a {@link SagaStore} re-stamps or clears one (the episode stamp rule). Whatever happens to the
 * row between the claim and the read, the read returns the stamp the claim wrote or kept. Only the
 * row's status and version can have moved, and neither is taken from that read: the terminal write
 * stays a compare-and-swap at the claim's own version, so a concurrent writer makes it lose, as it
 * does when it writes a moment after the read. What the read can find:
 *
 * <ul>
 *   <li>the row as claimed: the commands are dispatched under the row's stamp;
 *   <li>the row terminal — another path completed the episode: the stamp is on the row, the
 *       commands are dispatched under it and the command inbox answers for each one the other path
 *       committed; the terminal write loses its compare-and-swap and is skipped;
 *   <li>the row {@code FAULTED} out of the episode — another path quarantined it: the stamp is on
 *       the row, the commands are dispatched under it, and the terminal write loses its
 *       compare-and-swap, so the row stays {@code FAULTED} for the operator, whose resume finds the
 *       committed commands in the inbox;
 *   <li>no row — the application deleted it: there is no stamp, so nothing is dispatched. A claim
 *       with no event in hand ends as {@code CLAIM_LOST}. A delivery or a replay feed reports a
 *       stale view (a {@link SagaRowConflictException}, which {@link SagaRunner} runs the step
 *       again on); what follows is what a deleted saga gets on any path: a start event finds no row
 *       and starts the saga again (its forward keys dedup), a correlated event finds no row and is
 *       dropped (or held when the saga id still owns a dead-letter record), and a replay feed
 *       answers {@code SKIPPED_NO_ROW}, which the replayer defers ({@code SAGA_ROW_PENDING}) with
 *       its entry kept;
 *   <li>another row — the application deleted the row and a start event inserted one for the same
 *       saga id again, all between the claim and the read: the argument above holds for one row,
 *       and this is not that row. A row's version only grows and an inserted row starts at 1, below
 *       every claim (a claim lands at 2 or higher), so the read refuses a row whose version is
 *       below the claim's and takes the "no row" exit: nothing is dispatched for the deleted row
 *       and the other row is neither read for a stamp nor written. The check cannot tell the
 *       claimed row from a new one that was itself written up to the claim's version inside that
 *       window; only a claim that returns its stamp could;
 *   <li>the read fails, or the process dies before it: nothing is dispatched and the failure
 *       propagates. The row is a claimed episode with no command dispatched, which every resume
 *       path picks up from its stamp. This includes a state the store wrote and cannot read back: a
 *       deterministic conversion failure stops the opening call before any compensation command (a
 *       delivery's event is recorded as a dead letter, a claim with no event reports the failure to
 *       its caller), and the episode is completed by a resume, or by the replay of that entry, once
 *       the state reads again.
 * </ul>
 *
 * <p>The read relies on one property of the store: a {@code load} that follows a returned {@code
 * claimCompensating} sees the claimed row ({@link SagaStore#claimCompensating}).
 *
 * <p><b>Every compensation command names the event that opened its episode.</b> The write that
 * stamps an episode records the id of the event in hand: the event whose forward command was
 * refused ({@link SagaStore#claimCompensating}), or the event whose evolve yielded {@code
 * COMPENSATING} ({@link SagaStore#applyEvent}, after that event's forward loop); a timeout claim
 * and an operator's compensation of a faulted forward step have no event and record none. Every
 * dispatch of a compensation command sets the cause the row records as the command's causation id.
 * The event that happens to drive a resume is never used. The stored compensation events therefore
 * carry the same saga origin and causation id whichever path commits their command — the opening
 * delivery, a redelivery, a later event, the timeout runner, the compensation-retry sweeper, an
 * operator.
 *
 * @param <S> the saga state type
 */
final class SagaStepExecutor<S extends SagaState> {

  private static final Logger LOG = LoggerFactory.getLogger(SagaStepExecutor.class);

  private final SagaOrchestrator<S> orchestrator;

  /** The saga's name, read once by the runner that built this executor. */
  private final SagaType sagaType;

  private final SagaStore sagaStore;
  private final CommandBus commandBus;
  private final StreamRuneMetrics metrics;

  /**
   * The command-inbox retention window, or {@code null} when unconfigured (guard disabled). Bounds
   * the ForwardStep COMPENSATING resume: an episode older than this cannot prove its
   * succeeded-compensation dedup keys still exist. See {@link
   * SagaStaleCompensationEpisodeException}.
   *
   * <p>Mutable+{@code volatile} so the auto-configurations can supply {@code
   * streamrune.inbox.retention-max-age} as a DEFAULT at startup on an application-constructed
   * {@code SagaRunner} bean, which the framework never builds itself (see {@link
   * SagaEventPathRetention}). Applying it late is harmless in the only direction that matters: an
   * unset window leaves the guard inert, which is exactly the unguarded behaviour, so a delivery
   * that raced startup can never take a WRONG decision — only the old one.
   */
  private volatile Duration inboxRetentionMaxAge;

  private final Clock clock;

  /** The tracing each compensation command's span starts through. */
  private final StreamRuneTracing tracing;

  /**
   * Whether this executor's forward commands are fenced at their commit: {@link
   * SagaCommandDispatch#dispatch} binds the saga as the forward command's {@code SagaForward}, and
   * the event store refuses the command once the saga has left its forward phase. Mutable and
   * {@code volatile} because {@link SagaRunner} keeps it in step with its own value, which an
   * integration's startup hook may set after the runner is built ({@link SagaForwardFenceDefault});
   * a dispatch reads it when it hands the command to the bus. {@code false} on an executor that
   * never routes a {@code ForwardStep} (the timeout runner's).
   */
  private volatile boolean forwardFence;

  /**
   * Constructor for the paths that never route a {@code ForwardStep} — {@code SagaTimeoutRunner}
   * drives only {@code ResumeCompensation}/{@code ClaimTimeout}, both of which enforce their own
   * key-age bound in the adapter. Leaves the ForwardStep guard disabled.
   */
  SagaStepExecutor(
      SagaOrchestrator<S> orchestrator,
      SagaStore sagaStore,
      CommandBus commandBus,
      StreamRuneMetrics metrics) {
    this(orchestrator, sagaStore, commandBus, metrics, StreamRuneTracing.NOOP);
  }

  /**
   * The constructor of the timeout runner, with the tracing its compensation spans start through.
   */
  SagaStepExecutor(
      SagaOrchestrator<S> orchestrator,
      SagaStore sagaStore,
      CommandBus commandBus,
      StreamRuneMetrics metrics,
      StreamRuneTracing tracing) {
    this(
        orchestrator,
        SagaNames.declaredBy(orchestrator),
        sagaStore,
        commandBus,
        metrics,
        null,
        Clock.systemUTC(),
        tracing);
  }

  SagaStepExecutor(
      SagaOrchestrator<S> orchestrator,
      SagaStore sagaStore,
      CommandBus commandBus,
      StreamRuneMetrics metrics,
      Duration inboxRetentionMaxAge,
      Clock clock) {
    this(
        orchestrator,
        SagaNames.declaredBy(orchestrator),
        sagaStore,
        commandBus,
        metrics,
        inboxRetentionMaxAge,
        clock,
        StreamRuneTracing.NOOP);
  }

  /**
   * The constructor of the runners, with the saga type each read once from the saga ({@link
   * SagaNames}).
   */
  SagaStepExecutor(
      SagaOrchestrator<S> orchestrator,
      SagaType sagaType,
      SagaStore sagaStore,
      CommandBus commandBus,
      StreamRuneMetrics metrics,
      Duration inboxRetentionMaxAge,
      Clock clock,
      StreamRuneTracing tracing) {
    this.tracing = GuardedTracing.of(tracing, metrics);
    this.orchestrator = orchestrator;
    this.sagaType = Objects.requireNonNull(sagaType, "sagaType");
    this.sagaStore = sagaStore;
    this.commandBus = commandBus;
    this.metrics = GuardedMetrics.of(metrics, "SagaRunner[" + sagaTypeTag() + "]");
    this.inboxRetentionMaxAge = normalizeRetentionWindow(inboxRetentionMaxAge);
    this.clock = clock;
  }

  /**
   * Convention shared with {@code SagaCompensationRetrySweeper}, {@code SagaTimeoutRunner} and
   * {@code SagaDeadLetterReplayer}: zero or negative means the {@code InboxRetentionSweeper} is
   * DISABLED, so dedup keys are never pruned and the key-age guard must be inert — exactly as when
   * the window is simply unknown ({@code null}).
   *
   * <p>Without this the event path was the ONE guard that read {@code Duration.ZERO} literally:
   * every episode is older than zero, so wiring the documented "disable pruning" value would have
   * made it refuse (and FAULT) every single compensating resume. The three siblings all normalize;
   * this one did not, and the gap only became reachable once the auto-configs started feeding it
   * the property.
   */
  private static Duration normalizeRetentionWindow(Duration window) {
    return window == null || window.isZero() || window.isNegative() ? null : window;
  }

  /** The effective ForwardStep key-age window ({@code null} = guard disabled). */
  Duration inboxRetentionMaxAge() {
    return inboxRetentionMaxAge;
  }

  /** Supplies the ForwardStep key-age window after construction — see the field javadoc. */
  void inboxRetentionMaxAge(Duration window) {
    this.inboxRetentionMaxAge = normalizeRetentionWindow(window);
  }

  /** Whether the next forward command is fenced at its commit (see the field javadoc). */
  boolean forwardFence() {
    return forwardFence;
  }

  /** Sets whether the next forward command is fenced at its commit (see the field javadoc). */
  void forwardFence(boolean enabled) {
    this.forwardFence = enabled;
  }

  StepOutcome execute(SagaId sagaId, Optional<LoadedSaga<S>> loaded, SagaTrigger trigger) {
    return switch (trigger) {
      case SagaTrigger.ForwardStep fs -> forwardStep(sagaId, loaded, fs);
      case SagaTrigger.ResumeCompensation rc -> {
        // Sweeper / timeout-resume / no-event resume of a COMPENSATING episode. Absent or
        // non-COMPENSATING row -> nothing to resume. Otherwise re-drive the episode at its CURRENT
        // version (no re-claim). No triggering event to quarantine, so catchPoison=true: a throwing
        // compensate() is CAS-FAULTed (via faultEpisode) -> FAULTED, never thrown.
        if (loaded.isEmpty() || loaded.get().status() != SagaStatus.COMPENSATING) {
          yield StepOutcome.NOT_COMPENSATING;
        }
        // A terminal write that cannot convert the state is deterministic too: no later re-drive
        // changes it, so the episode is FAULTED at the version loaded, its stamp kept.
        try {
          yield compensateEpisode(
              sagaId,
              loaded.get().state(),
              requireStampedEpisode(sagaId, loaded.get(), /* hasTriggeringEvent= */ false),
              loaded.get().version(),
              rc.resumeCause(),
              null,
              /* catchPoison= */ true,
              /* operatorForced= */ false);
        } catch (SagaPoisonException unwritable) {
          yield faultUnwritableState(
              sagaId, loaded.get().version(), "resumeFaulted(sagaId)", unwritable.getCause());
        }
      }
      case SagaTrigger.ResumeFaultedEpisode rf -> {
        // The operator's resumeFaulted: a give-up FAULTED episode (pre_fault_status COMPENSATING)
        // with no triggering event. Any other row shape has no episode to resume here. The same
        // key-age guard as the ForwardStep resume (force passes it loudly), then the same resume as
        // ResumeCompensation: the CURRENT row version (no re-claim), the DURABLE episode keys, and
        // catchPoison=true — no event to quarantine, so a throwing compensate() is re-faulted in
        // place (markFaulted keeps pre_fault_status). Only the terminal CAS clears the fault.
        if (loaded.isEmpty()
            || loaded.get().status() != SagaStatus.FAULTED
            || loaded.get().effectiveStatus() != SagaStatus.COMPENSATING) {
          yield StepOutcome.NOT_COMPENSATING;
        }
        LoadedSaga<S> row = loaded.get();
        EpisodeStamp episode = requireStampedEpisode(sagaId, row, /* hasTriggeringEvent= */ false);
        requireFreshEpisodeKeys(
            sagaId, episode, rf.operatorForced(), /* hasTriggeringEvent= */ false);
        yield compensateEpisode(
            sagaId,
            row.state(),
            episode,
            row.version(),
            new SagaCompensationResumeException(),
            null,
            /* catchPoison= */ true,
            rf.operatorForced());
      }
      case SagaTrigger.ClaimTimeout ct -> {
        // Fresh timeout claim (SagaTimeoutRunner.processTimedOutSaga's fresh-claim half). An absent
        // row means nothing to time out (defensive; the adapter already guards halted rows).
        if (loaded.isEmpty()) {
          yield StepOutcome.NOT_COMPENSATING;
        }
        yield claimFreshEpisodeAndCompensate(
            sagaId, loaded.get(), ct.timeoutCause(), ct.claimHold());
      }
      case SagaTrigger.CompensateForwardFault cf -> {
        // The operator's compensateFaulted: a FAULTED row whose forward fault has nothing left to
        // drain. Only that shape is claimed. A live row belongs to the event path and the timeout
        // runner; a row that faulted inside a compensation episode keeps that episode's stamp and
        // is resumed under it (ResumeFaultedEpisode) — a fresh claim here would key a new episode
        // and re-execute every compensation the faulted one already committed.
        if (loaded.isEmpty()
            || loaded.get().status() != SagaStatus.FAULTED
            || loaded.get().effectiveStatus() == SagaStatus.COMPENSATING) {
          yield StepOutcome.NOT_COMPENSATING;
        }
        yield claimFreshEpisodeAndCompensate(
            sagaId, loaded.get(), new SagaForwardFaultCompensationException(), cf.claimHold());
      }
    };
  }

  /**
   * The fresh-claim half shared by {@link SagaTrigger.ClaimTimeout} and {@link
   * SagaTrigger.CompensateForwardFault}: CAS-claim to {@code COMPENSATING} at the loaded version
   * BEFORE any compensation is computed or dispatched (claim-first). A lost claim (a concurrent
   * writer advanced the row) records the conflict and yields {@code CLAIM_LOST} without dispatching
   * anything. The winning claim lands the row at {@code loaded.version() + 1}, which is the
   * optimistic-lock token of the terminal or fault write that follows. The episode's stamp is read
   * back from the row ({@link #readClaimedEpisode}), never taken from that number: a row deleted
   * since the claim has no stamp, and the pass ends as {@code CLAIM_LOST} with nothing dispatched.
   * No triggering event to quarantine, so {@code catchPoison = true}: a throwing {@code
   * compensate()} is CAS-FAULTed (the row keeps its stamp and records {@code pre_fault_status =
   * COMPENSATING}), never thrown. Neither trigger has an event in hand, so the episode is claimed
   * with no cause and, where this claim is the stamping write, its compensation commands carry no
   * causation id.
   *
   * <p><b>The step lock.</b> Neither trigger has a step of its own, so within one process the claim
   * must not land underneath a step in flight on the saga ({@link SagaStepLock}). The adapter takes
   * the claim's hold before it reads the row it hands in, and passes the hold with the trigger;
   * this method releases it in the {@code finally} of the claim write. The hold therefore covers
   * the adapter's read and this claim and nothing after them: the read-back of the stamp, {@code
   * compensate()} and every compensation command run with the lock free, so a slow compensation
   * keeps no delivery of the saga waiting, and a delivery that arrives meets a stamped {@code
   * COMPENSATING} row and resumes the episode under the same keys.
   *
   * @param claimHold the adapter's hold of the saga's step lock, or {@code null} when it holds none
   */
  private StepOutcome claimFreshEpisodeAndCompensate(
      SagaId sagaId, LoadedSaga<S> loaded, Throwable cause, SagaStepLock.Hold claimHold) {
    SagaType type = sagaType;
    long baseVersion = loaded.version();
    S state = loaded.state();
    try {
      sagaStore.claimCompensating(sagaId, type, state, baseVersion, /* episodeCause= */ null);
    } catch (SagaStateSerializationException conversionFailed) {
      // Deterministic conversion failures are poison, outages infrastructure; nothing dispatched.
      if (loaded.status() != SagaStatus.FAULTED
          && SagaStateConversion.isDeterministic(conversionFailed)) {
        // The timeout claim: a later poll would fail the same way. The operator's claim is of a row
        // that is FAULTED already, and the operator is told.
        return faultUnwritableState(
            sagaId,
            baseVersion,
            "compensateFaulted(sagaId), or replayAll(sagaId) when dead-letter entries are pending",
            conversionFailed);
      }
      throw SagaStateConversion.classify(sagaId, conversionFailed);
    } catch (OptimisticLockException _) {
      recordCasConflict();
      LOG.debug(
          "Saga {} advanced concurrently; skip before claiming compensation",
          LogSanitizer.sanitizeForLog(sagaId.value()));
      return StepOutcome.CLAIM_LOST;
    } finally {
      // The claim is written or refused: nothing below waits for a step, and no step waits for it.
      if (claimHold != null) {
        claimHold.close();
      }
    }
    long claimVersion = baseVersion + 1;
    Optional<EpisodeStamp> episode =
        readClaimedEpisode(sagaId, type, claimVersion, /* hasTriggeringEvent= */ false);
    if (episode.isEmpty()) {
      recordCasConflict();
      LOG.debug(
          "Saga {} was removed after its compensation claim; nothing dispatched",
          LogSanitizer.sanitizeForLog(sagaId.value()));
      return StepOutcome.CLAIM_LOST;
    }
    return compensateEpisode(
        sagaId,
        state,
        episode.get(),
        claimVersion,
        cause,
        null,
        /* catchPoison= */ true,
        /* operatorForced= */ false);
  }

  /**
   * The stamp of the episode a claim of this executor has just committed, read from the row the
   * store holds; empty when the claimed row is gone — no row, or a row whose version is below
   * {@code claimVersion}, which is another row inserted for the saga id after the claimed one was
   * deleted (a row's version only grows, and an insert starts at 1). This read is why no claim path
   * computes a stamp value: the claim keeps a stamp the row already carries, so the version the
   * claim landed at is the episode version only when the claim was the stamping write. The stamp is
   * immutable once written, so a plain read after the claim returns it whatever else happened to
   * the row in between; the row's status and version are not taken from this read (the caller keeps
   * the version of its own claim as the optimistic-lock token).
   *
   * <p>A read that fails propagates before anything is dispatched: a deterministic state-conversion
   * failure as poison, anything else as the infrastructure failure it is. The row is then a claimed
   * episode with no command dispatched, and every resume path reads its stamp.
   */
  private Optional<EpisodeStamp> readClaimedEpisode(
      SagaId sagaId, SagaType type, long claimVersion, boolean hasTriggeringEvent) {
    return reload(sagaId, type)
        .filter(row -> row.version() >= claimVersion)
        .map(row -> requireStampedEpisode(sagaId, row, hasTriggeringEvent));
  }

  private StepOutcome forwardStep(
      SagaId sagaId, Optional<LoadedSaga<S>> loaded, SagaTrigger.ForwardStep fs) {
    SagaType type = sagaType;
    if (loaded.isPresent()) {
      LoadedSaga<S> row = loaded.get();
      if (row.status().isTerminal()) {
        return StepOutcome.SKIPPED_HALTED;
      }
      if (row.status() == SagaStatus.FAULTED && !fs.replayRedrive()) {
        return StepOutcome.SKIPPED_HALTED; // a live event never revives a faulted saga
      }
      if (row.effectiveStatus() == SagaStatus.COMPENSATING) {
        // The episode stamp is required first (requireStampedEpisode — the key scope and
        // the age anchor both come from it, with no fallback). Then the key-age
        // precondition BEFORE any dispatch (see requireFreshEpisodeKeys). Then resume the claimed
        // episode at its CURRENT row version (no re-claim, no version bump), keyed by the DURABLE
        // episode identity. A ForwardStep HAS a triggering event, so poison propagates
        // and the adapter quarantines it. A FAULTED row whose recorded pre-fault status is
        // COMPENSATING resumes here on a replay re-drive: the episode is never
        // re-opened forward, whatever the genesis flag says. The causation id of the compensation
        // commands is the cause recorded on the row, not the event that drives this resume.
        EpisodeStamp episode = requireStampedEpisode(sagaId, row, /* hasTriggeringEvent= */ true);
        requireFreshEpisodeKeys(
            sagaId, episode, fs.operatorForced(), /* hasTriggeringEvent= */ true);
        return compensateEpisode(
            sagaId,
            row.state(),
            episode,
            row.version(),
            new SagaCompensationResumeException(),
            null,
            /* catchPoison= */ false,
            fs.operatorForced());
      }
      if (fs.replayRedrive() && !fs.startPath() && !row.genesisApplied()) {
        // A correlated event is never applied before the genesis: the live path holds it
        // (GENESIS_PENDING) and a drain defers the entry. The drain's check and this read are two
        // reads, and a step run again reads the row afresh, so the row can be another one by now (a
        // row deleted and inserted again for the saga id). A claimed episode returned above.
        // Nothing is dispatched or written; the replayer keeps the entry.
        return StepOutcome.SKIPPED_GENESIS_PENDING;
      }
      if (fs.startPath() && row.genesisApplied()) {
        return StepOutcome.SKIPPED_DEDUP; // start dedup: the genesis is recorded as applied
      }
      if (!fs.startPath() && isRedelivery(row, fs)) {
        return StepOutcome.SKIPPED_DEDUP; // redelivery at or below the recorded maximum
      }
    } else if (!fs.startPath()) {
      return StepOutcome.SKIPPED_NO_ROW;
    }
    return fs.startPath()
        ? genesisStep(sagaId, type, loaded, fs)
        : correlatedStep(sagaId, type, loaded.orElseThrow(), fs);
  }

  /**
   * A live correlated event at or below the recorded {@code last_applied_offset} is a redelivery; a
   * replay feed is a rerun only when it carries EXACTLY the recorded {@code last_replayed_offset}
   * or EXACTLY the recorded {@code last_applied_offset} (a drain that later feeds an OLDER deferred
   * entry must still apply it). The second is an event the live path applied: a null-saga entry
   * recorded for it before its page was acknowledged, and a redelivery the routing then named the
   * saga for.
   */
  private static boolean isRedelivery(LoadedSaga<?> row, SagaTrigger.ForwardStep fs) {
    long offset = fs.event().globalOffset().value();
    if (fs.replayRedrive()) {
      return (row.lastReplayedOffset() != null && row.lastReplayedOffset() == offset)
          || (row.lastAppliedOffset() != null && row.lastAppliedOffset() == offset);
    }
    return row.lastAppliedOffset() != null && offset <= row.lastAppliedOffset();
  }

  /**
   * The genesis path: evolve from {@code initialState}, create the intent row BEFORE any command is
   * dispatched, dispatch, then {@code applyEvent(startPath=true)}. A re-drive (genesis-pending row
   * present, from a redelivery or a replay) re-evolves from {@code initialState} — start events are
   * genesis events; the recorded state on a genesis-pending row exists for the timeout runner's
   * compensation, not as a resume point.
   *
   * <p><b>The row is never inserted as {@code COMPENSATING}.</b> A start event whose evolve yields
   * {@code COMPENSATING} is inserted with {@code STARTED} and the evolved state, and the event
   * write after the forward loop lands {@code COMPENSATING} and stamps the episode with the start
   * event as its cause — the order a correlated event's step has. Only that one status is mapped:
   * any other non-terminal status is inserted as evolved, and a start whose evolve is terminal has
   * no command to dispatch and is written complete with {@link SagaStore#create}. Two writes can
   * land {@code COMPENSATING} before the event write: the claim after a rejected forward command,
   * and the timeout runner's claim. The row is visible to every path from the insert on, and a
   * {@code COMPENSATING} row is a claimed episode to all of them: inserted as {@code COMPENSATING}
   * it would be compensated by another path while this delivery still dispatches its forward
   * commands, and a redelivery after a retry-later failure or a crash would resume the compensation
   * and never finish the forward loop. {@code STARTED} is the status of a saga whose start step is
   * not applied yet; it is not a status this event's evolve produced, and every reader already has
   * a rule for a genesis-pending row in a forward status, none of which loses the transition the
   * evolved state asks for:
   *
   * <ul>
   *   <li>the redelivered start event, a second replica's delivery of it, a replayed start entry:
   *       re-evolve from {@code initialState}, dispatch the forward commands again (committed ones
   *       answer from the inbox), then the event write;
   *   <li>a correlated event: held as genesis-pending and fed after the genesis lands; it is never
   *       applied to this row;
   *   <li>the compensation-retry sweeper: does not see the row;
   *   <li>the timeout runner: claims the row at the saga's deadline, as it claims any start whose
   *       dispatch has not completed, and compensates the persisted evolved state. Commands not yet
   *       dispatched by a dead delivery are never dispatched. Within one process the claim waits
   *       for a delivery that is in its forward loop ({@link SagaStepLock}); a timeout runner of
   *       another process does not, and a command a live delivery is dispatching at that moment is
   *       refused at its commit when the runner fences its forward commands — the delivery then
   *       resumes the episode ({@link #routeFencedStep}) — and commits after that timeout's
   *       compensation when it does not;
   *   <li>a poison in {@code handle}: the fault of a genesis-pending forward row ({@code
   *       pre_fault_status} {@code NULL}); the replayed start entry re-evolves.
   * </ul>
   *
   * <p><b>Crash points of a start event whose evolve yields {@code COMPENSATING}.</b>
   *
   * <ul>
   *   <li>the insert is not committed: nothing is stored; the redelivery starts over;
   *   <li>the insert is committed and forward command <i>k</i> is not (a retry-later failure, which
   *       propagates, or a crash): the genesis-pending {@code STARTED} row; the redelivery
   *       re-evolves, the commands before <i>k</i> answer from the inbox, <i>k</i> and the rest
   *       run, then the event write;
   *   <li>forward command <i>k</i> is rejected: the claim at the row's version is the stamping
   *       write (cause: the start event), the compensation is dispatched under the stamp read back
   *       from the row, and the row is a claimed episode whose genesis is not applied — resumed by
   *       every path, re-driven forward by none;
   *   <li>the forward loop finished and the event write is not committed: as the second point, with
   *       every command answering from the inbox;
   *   <li>the event write is committed: {@code COMPENSATING}, stamped at the version it landed at
   *       with the start event as cause, genesis applied. This call dispatches no compensation
   *       command; the episode is driven by the sweeper, the timeout runner's re-pick or the saga's
   *       next event, and a redelivery of the start event resumes it.
   * </ul>
   */
  private StepOutcome genesisStep(
      SagaId sagaId, SagaType type, Optional<LoadedSaga<S>> loaded, SagaTrigger.ForwardStep fs) {
    EventEnvelope event = fs.event();
    // Every orchestrator SPI call routes through poison(), which turns a
    // deterministic throw AND a null return into a quarantine of the one event.
    S initial = poison(sagaId, "initialState", () -> orchestrator.initialState(sagaId));
    S state = poison(sagaId, "evolve", () -> orchestrator.evolve(initial, event));
    SagaStatus evolvedStatus = poison(sagaId, "SagaState.status", state::status);
    if (evolvedStatus.isTerminal() && loaded.isEmpty()) {
      // DONE at genesis: nothing to dispatch, so the row is complete from the start —
      // a genesis-pending create followed by a CAS would refuse the terminal row. Born
      // shielded when the saga already owns entries: the drain discards them as moot.
      try {
        sagaStore.create(sagaId, type, state, evolvedStatus, fs.sagaOwnsDeadLetterRecord());
      } catch (SagaStateSerializationException conversionFailed) {
        throw SagaStateConversion.classify(sagaId, conversionFailed);
      } catch (SagaTypeCollisionException collision) {
        throw genesisCollision(collision);
      } catch (OptimisticLockException _) {
        recordCasConflict(); // a concurrent deliverer created it: dedup
      }
      return evolvedStatus == SagaStatus.COMPLETED
          ? StepOutcome.COMPLETED
          : StepOutcome.FORWARD_PROGRESSED;
    }
    long rowVersion;
    if (loaded.isPresent()) {
      rowVersion = loaded.get().version();
    } else {
      try {
        // The row is born shielded when the saga already owns dead-letter
        // entries (the row-less residual and its held correlated events), so a live event is never
        // applied ahead of them and retention never prunes them — shielded from the first
        // statement. The inserted status is never COMPENSATING: an evolved COMPENSATING is
        // landed by the event write after the forward loop, so the insert opens no episode and
        // names no cause.
        sagaStore.createGenesisPending(
            sagaId,
            type,
            state,
            evolvedStatus == SagaStatus.COMPENSATING ? SagaStatus.STARTED : evolvedStatus,
            fs.sagaOwnsDeadLetterRecord(),
            /* episodeCause= */ null);
        rowVersion = 1L;
      } catch (SagaStateSerializationException conversionFailed) {
        throw SagaStateConversion.classify(sagaId, conversionFailed);
      } catch (SagaTypeCollisionException collision) {
        throw genesisCollision(collision);
      } catch (OptimisticLockException concurrentlyCreated) {
        recordCasConflict();
        Optional<LoadedSaga<S>> reloaded = reload(sagaId, type);
        if (reloaded.isEmpty()) {
          // created and deleted underneath us: the runner runs the step again
          throw new SagaRowConflictException(concurrentlyCreated);
        }
        return forwardStep(sagaId, reloaded, fs); // route on the recorded facts
      }
    }
    if (evolvedStatus.isTerminal()) {
      applyEvent(
          sagaId,
          type,
          state,
          evolvedStatus,
          rowVersion,
          fs,
          /* executedCommands= */ 0,
          /* afterForwardLoop= */ false);
      return evolvedStatus == SagaStatus.COMPLETED
          ? StepOutcome.COMPLETED
          : StepOutcome.FORWARD_PROGRESSED;
    }
    List<SagaCommand> commands =
        poisonCommands(sagaId, "handle", () -> orchestrator.handle(state, event));
    ForwardDispatch dispatched = dispatchForward(sagaId, type, state, rowVersion, fs, commands);
    if (dispatched.compensated() != null) {
      return dispatched.compensated();
    }
    applyEvent(
        sagaId,
        type,
        state,
        evolvedStatus,
        rowVersion,
        fs,
        dispatched.executedCommands(),
        !commands.isEmpty());
    return StepOutcome.FORWARD_PROGRESSED;
  }

  /**
   * The {@code ERROR} line of a start event quarantined over a row of another saga type: the
   * collision's message, then this saga's type. Quoted by the type names guide page.
   */
  static final String GENESIS_COLLISION_LOG =
      "{} The start event is quarantined as a null-saga dead-letter entry of the saga type {},"
          + " with the saga id as its target, so retention keeps it and the faulted backlog gauge"
          + " counts it, and the subscription goes on. Retype or delete the other saga type's row"
          + " (the drain-and-switch of the type names guide page), or give the two sagas distinct"
          + " saga ids, then replay the entry with SagaDeadLetterReplayer.replay(null, offset).";

  /**
   * A start event whose saga id is held by a row of another saga type: a saga that ended under a
   * former name and was not retyped (a skipped step of the drain-and-switch), or two saga types
   * that derive one saga id. Nothing was written and nothing dispatched. The event is quarantined
   * as a null-saga entry of this saga type at its offset, its target the colliding saga id, so
   * retention keeps it — the exception names the colliding id and the other type — and the
   * subscription moves on: the store would refuse the same create on every redelivery. Once the
   * other type's row is retyped (or deleted), a replay of the entry finds the row of its own type
   * and completes or discards it ({@link SagaRunner#feedReplay}).
   */
  private SagaPoisonException genesisCollision(SagaTypeCollisionException collision) {
    LOG.error(GENESIS_COLLISION_LOG, collision.getMessage(), sagaType.value());
    return new SagaPoisonException(null, collision);
  }

  /** A correlated event advances the already-loaded state (never {@code initialState}). */
  private StepOutcome correlatedStep(
      SagaId sagaId, SagaType type, LoadedSaga<S> row, SagaTrigger.ForwardStep fs) {
    EventEnvelope event = fs.event();
    S state = poison(sagaId, "evolve", () -> orchestrator.evolve(row.state(), event));
    SagaStatus evolvedStatus = poison(sagaId, "SagaState.status", state::status);
    if (evolvedStatus.isTerminal()) {
      applyEvent(
          sagaId,
          type,
          state,
          evolvedStatus,
          row.version(),
          fs,
          /* executedCommands= */ 0,
          /* afterForwardLoop= */ false);
      return evolvedStatus == SagaStatus.COMPLETED
          ? StepOutcome.COMPLETED
          : StepOutcome.FORWARD_PROGRESSED;
    }
    List<SagaCommand> commands =
        poisonCommands(sagaId, "handle", () -> orchestrator.handle(state, event));
    ForwardDispatch dispatched = dispatchForward(sagaId, type, state, row.version(), fs, commands);
    if (dispatched.compensated() != null) {
      return dispatched.compensated();
    }
    applyEvent(
        sagaId,
        type,
        state,
        evolvedStatus,
        row.version(),
        fs,
        dispatched.executedCommands(),
        !commands.isEmpty());
    return StepOutcome.FORWARD_PROGRESSED;
  }

  /**
   * Dispatches in order; the result carries the outcome the step ends in when a command failed —
   * the compensation after a deterministic failure, or the routing of a command the event store
   * refused at its commit — else none, and how many of the commands this call executed.
   *
   * <p>A failed forward command is classified BEFORE any decision to undo the business flow. A
   * command the event store refused because the saga left its forward phase is routed on the saga
   * row first ({@link #routeFencedStep}); it is neither a rejection nor a retry-later failure. A
   * PROVEN retry-later failure never compensates ({@link #forwardRetryLater}), and neither does a
   * naming or registration mistake, which quarantines the event ({@link #forwardQuarantined});
   * everything else (a business rejection, and any failure that cannot be proven retriable) keeps
   * the claim-first contract, so a deterministic non-business failure still terminalizes rather
   * than wedging the subscription on an unbounded batch retry.
   */
  private ForwardDispatch dispatchForward(
      SagaId sagaId,
      SagaType type,
      S state,
      long rowVersion,
      SagaTrigger.ForwardStep fs,
      List<SagaCommand> commands) {
    SagaOrigin origin = origin(sagaId);
    long triggerOffset = fs.event().globalOffset().value();
    int executedCommands = 0;
    for (int i = 0; i < commands.size(); i++) {
      final int index = i;
      SagaCommand sagaCommand = commands.get(i);
      try {
        boolean executed =
            SagaCommandDispatch.dispatch(
                commandBus,
                origin,
                fs.event().metadata().eventId(),
                sagaCommand.command(),
                SagaCommandDispatch.forwardKey(sagaType, sagaId, triggerOffset, index),
                forwardFence,
                fs.outlivedItsKeys());
        if (executed) {
          executedCommands++;
        }
      } catch (Exception primary) {
        if (SagaCommandDispatch.isForwardFenced(primary)) {
          return new ForwardDispatch(
              routeFencedStep(sagaId, type, rowVersion, fs, index, sagaCommand, executedCommands),
              executedCommands);
        }
        if (ReplayOutlivedItsKeyException.isCauseOf(primary)) {
          // The replayer's rule refused it: the command may have run, so nothing is undone either.
          // The saga and the entry stay as they are, and the replayer answers the operator.
          throw primary instanceof RuntimeException refused
              ? refused
              : new IllegalStateException(primary);
        }
        if (SagaCommandDispatch.isBindingRefusal(primary)) {
          throw forwardBindingRefused(sagaId, index, sagaCommand, primary);
        }
        switch (SagaCommandDispatch.forwardVerdict(primary)) {
          case RETRY_LATER -> throw forwardRetryLater(sagaId, index, sagaCommand, primary);
          case QUARANTINE ->
              throw forwardQuarantined(
                  sagaId, type, fs, index, sagaCommand, executedCommands, primary);
          case COMPENSATE -> {
            // the claim-first compensation below
          }
        }
        LOG.warn(
            "Saga {} forward command {} (index {}) failed and the failure is not provably"
                + " retriable; claiming the"
                + " compensation episode and undoing the flow. A business rejection is the"
                + " expected reason; any other failure type here is one the framework cannot"
                + " prove transient, and terminalizing is preferred to retrying a batch that"
                + " may never succeed — see SagaCommandDispatch.forwardVerdict.",
            LogSanitizer.sanitizeForLog(sagaId.value()),
            sagaCommand.command().getClass().getSimpleName(),
            index,
            primary);
        return new ForwardDispatch(
            claimFirstAndCompensate(
                sagaId,
                type,
                state,
                rowVersion,
                fs,
                new ForwardFailure(sagaCommand, primary, executedCommands)),
            executedCommands);
      }
    }
    return new ForwardDispatch(null, executedCommands);
  }

  /**
   * A forward command of this step was refused at its commit: the event store read the saga row in
   * the command's append and found it in a compensation episode, terminal or gone, so the command
   * stored nothing. Another path opened the episode or ended the saga while this step was in flight
   * — a timeout claim of another process, a delivery of another process whose own command was
   * rejected, an operator, a step nested on this thread. The commands before it were stored before
   * that write, which is the order a compensation computed from the row covers.
   *
   * <p>The step goes on from the row, read once more:
   *
   * <ul>
   *   <li>no row, or a row whose version is below the one this step read (the saga was deleted, and
   *       perhaps started again): the stale view propagates as {@link SagaRowConflictException},
   *       the exit a deleted row takes on every path; nothing more is dispatched;
   *   <li>a row that is neither terminal nor in its compensation episode ({@link
   *       LoadedSaga#effectiveStatus()} is a forward status): with no episode stamp the store
   *       refused a command it had no reason to refuse, so it does not keep the fence contract;
   *       with a stamp, the row was written outside the saga store's contract (a stamp on a forward
   *       status), and the store refuses every forward command of it. Either way the event is
   *       quarantined ({@link SagaPoisonException}): nothing is compensated, and the forward loop
   *       is not run again;
   *   <li>otherwise the row is routed as a fresh delivery of the event routes it ({@link
   *       #forwardStep}): a stamped {@code COMPENSATING} row — or one faulted inside its episode,
   *       on a replay feed — resumes the episode under its stamp; a terminal row, or a {@code
   *       FAULTED} row on a live event, is {@code SKIPPED_HALTED}. {@link #forwardStep} runs no
   *       forward loop for any of them, so the routing never comes back here: one refusal is routed
   *       once.
   * </ul>
   *
   * <p>The step claims nothing of its own and is not retried: the refusal is a fact about the row,
   * and a stamp or a terminal status never goes back to the forward phase.
   */
  private StepOutcome routeFencedStep(
      SagaId sagaId,
      SagaType type,
      long rowVersion,
      SagaTrigger.ForwardStep fs,
      int index,
      SagaCommand refusedCommand,
      int executedCommands) {
    String sanitized = LogSanitizer.sanitizeForLog(sagaId.value());
    LOG.info(
        "Saga {} {}: forward command {} (index {}) of the event at offset {} was refused at its"
            + " commit: the saga left its forward phase while this step was in flight. {} earlier"
            + " command(s) of the step were stored before that. The step goes on from the saga"
            + " row: it resumes the open compensation episode, or stops at a saga that has ended.",
        // The saga type is a class name, written whole; the saga id is a business id.
        type.value(),
        sanitized,
        refusedCommand.command().getClass().getSimpleName(),
        index,
        fs.event().globalOffset().value(),
        executedCommands);
    metrics.recordSagaForwardCommandFenced(sagaTypeTag());
    Optional<LoadedSaga<S>> reloaded = reloadAfterDispatch(sagaId, type);
    if (reloaded.isEmpty() || reloaded.get().version() < rowVersion) {
      recordCasConflict();
      throw new SagaRowConflictException(
          "Saga "
              + sanitized
              + " was removed while its forward step was in flight; nothing more was dispatched");
    }
    LoadedSaga<S> row = reloaded.get();
    // Only a row on which no forward step can run goes on to forwardStep: a terminal row
    // (skipped there) or a row in its compensation episode, also when it faulted inside it
    // (resumed on a replay feed, skipped on a live event). forwardStep runs no forward loop for
    // either, so a routed step never dispatches a forward command again and never comes back here.
    if (!row.status().isTerminal() && row.effectiveStatus() != SagaStatus.COMPENSATING) {
      // The commands before the refused one are stored.
      throw SagaPoisonException.afterDispatch(
          sagaId,
          new IllegalStateException(
              row.episodeVersion() == null
                  ? "The event store refused a forward command of saga "
                      + sanitized
                      + " as fenced, and the saga row is in its forward phase (status "
                      + row.status()
                      + ", no episode stamp): the store does not keep the fence contract"
                  : "The event store refused a forward command of saga "
                      + sanitized
                      + " as fenced, and the saga row is neither in a compensation episode the"
                      + " step can resume nor ended (status "
                      + row.status()
                      + ", episode stamp "
                      + row.episodeVersion()
                      + "): the row was written outside the saga store's contract"));
    }
    return forwardStep(sagaId, reloaded, fs);
  }

  /**
   * What a step's forward loop did.
   *
   * @param compensated the outcome the loop ended in after a failed command: the compensation after
   *     a rejected command, or the routing of a command refused at its commit; {@code null} when
   *     every command was dispatched
   * @param executedCommands how many forward commands this call executed. A command the inbox
   *     answered with the outcome of an earlier execution is not counted: its events were stored by
   *     that execution. A command that ran and stored no event is not counted either
   */
  private record ForwardDispatch(StepOutcome compensated, int executedCommands) {}

  /**
   * A forward command that failed without proof of retriability.
   *
   * @param command the command that failed
   * @param primary its failure
   * @param executedCommands how many forward commands the step executed in this call before it
   */
  private record ForwardFailure(SagaCommand command, Exception primary, int executedCommands) {}

  /**
   * A forward command failed with PROVEN retry-later evidence ({@link
   * SagaCommandDispatch#forwardVerdict}), so the saga is left exactly as it was and the failure is
   * propagated for redelivery instead of compensating.
   *
   * <p><b>Why propagating is the correct "retry", and why the saga is not modified.</b> The forward
   * loop runs BEFORE {@link #applyEvent}, so no {@code claimCompensating}, no status change and no
   * version bump have happened for this delivery. On a CORRELATED event nothing durable at all is
   * written; on a fresh START event the ONE durable write is the genesis-pending row ({@link
   * SagaStore#createGenesisPending} — version 1, a forward status, {@code genesis_applied = FALSE},
   * written BEFORE the first dispatch), which exists so the saga is visible to {@code
   * SagaTimeoutRunner} and so the redelivery has a recorded fact to route on; it is left untouched
   * here (no escape write, no CAS). Propagating leaves the subscription checkpoint unadvanced, so
   * the same event is redelivered; the executor re-loads the row, re-evolves to the same state (a
   * start event always evolves from genesis, and the row's recorded {@code genesis_applied = FALSE}
   * bypasses the start dedup), re-handles to the same command list, and re-dispatches under the
   * SAME deterministic forward keys {@code saga:<sagaType>:<sagaId>:<triggerOffset>:<index>}
   * ({@link SagaCommandDispatch#forwardKey}) — the indices that already committed dedup in the
   * command inbox and only the failed index re-runs. Returning a "skipped" outcome instead would
   * let the checkpoint advance past the event and lose it outright, which is the lost-event class.
   *
   * <p><b>Why the saga is deliberately left {@code RUNNING} rather than quarantined.</b> The
   * failure carries retry-later evidence, not a defect of this saga: it clears without the saga
   * changing (on its own, or once an operator restores the backend or key). Quarantining would
   * FAULT a healthy saga, and while it stayed FAULTED every correlated event arriving behind it
   * would pile up as held entries. If the outage instead outlives the saga's configured {@code
   * timeout()}, the saga is picked up by {@code SagaTimeoutRunner} and compensated on the
   * operator's own deadline — a bounded, configured escape, instead of a compensation taken
   * unilaterally on the very first blip. (On the start path that bound exists only BECAUSE the
   * genesis-pending row precedes the first dispatch — {@code SELECT_TIMED_OUT} selects rows, so
   * without that row the timeout runner would have nothing to select for exactly the deliveries
   * whose earlier indices had already moved money.)
   *
   * <p><b>Batch-level cost, stated honestly.</b> {@code PollingEventSubscription} checkpoints per
   * BATCH, so redelivery re-delivers the events that preceded this one in the batch. That is the
   * framework's existing at-least-once behaviour on every path that already propagates (a CAS
   * conflict from {@link #applyEvent}, any {@code SagaStore} infrastructure failure, a transient
   * state-conversion failure) — see {@code SagaRunner}'s concurrency contract. The commands of
   * those earlier events dedup on their own forward keys; their state advance dedups on the
   * recorded {@code last_applied_offset}.
   */
  private RuntimeException forwardRetryLater(
      SagaId sagaId, int index, SagaCommand sagaCommand, Exception failure) {
    LOG.warn(
        "Saga {} forward command {} (index {}) failed transiently, was refused admission by a"
            + " circuit breaker or an"
            + " interceptor veto, or loads an event stored at a schema version this replica does"
            + " not read yet; the saga is left untouched (RUNNING, same version, no"
            + " compensation claimed) and the failure propagates so the subscription redelivers"
            + " the event. Already-dispatched forward commands dedup on their forward keys, so"
            + " only this index re-runs.",
        LogSanitizer.sanitizeForLog(sagaId.value()),
        sagaCommand.command().getClass().getSimpleName(),
        index,
        failure);
    return failure instanceof RuntimeException re ? re : new RuntimeException(failure);
  }

  /**
   * A forward command was refused by the command bus for the bindings its dispatch made ({@link
   * SagaCommandDispatch#isBindingRefusal}): a framework invariant failed, and nothing about the
   * business was decided or attempted. The step ends as a retry-later failure does ({@link
   * #forwardRetryLater}): the saga is left exactly as it was — no compensation episode is claimed,
   * nothing is written for the delivery beyond the genesis-pending row a start event writes before
   * its first dispatch — and the failure propagates, so the subscription delivers the event again
   * and the forward commands already stored answer from the command inbox under their forward keys.
   * Undoing the flow here would cancel a business process in which nothing failed.
   *
   * <p>It is logged at {@code ERROR}, not as the retry-later {@code WARN}: it is a defect of the
   * framework or of the wiring around the bus, to be reported with the bus's refusal line, which
   * names the bindings it read. A refusal that persists holds the subscription — its poll loop
   * reports every failed delivery and its health records it — until the saga's deadline lets the
   * timeout runner claim it; it ends as the saga's timeout, or, for a saga that declares none
   * ({@code SagaDecider.timeout()} empty), holds the saga subscription until the cause is fixed.
   */
  private RuntimeException forwardBindingRefused(
      SagaId sagaId, int index, SagaCommand sagaCommand, Exception failure) {
    LOG.error(
        "Saga {} forward command {} (index {}) was refused by the command bus for the bindings its"
            + " dispatch made: a framework"
            + " invariant failed, not the business. The saga is left untouched (no compensation"
            + " claimed)"
            + " and the failure propagates so the subscription delivers the event again; the"
            + " forward commands already stored answer from the command inbox. The command bus's"
            + " refusal line, logged just before, names the bindings it read.",
        LogSanitizer.sanitizeForLog(sagaId.value()),
        sagaCommand.command().getClass().getSimpleName(),
        index,
        failure);
    return failure instanceof RuntimeException re ? re : new RuntimeException(failure);
  }

  /**
   * The line {@link #forwardQuarantined} logs at {@code ERROR}: the saga id, the saga type, the
   * command's simple class name, its index, the trigger's offset, how many commands of the step
   * this call executed, and the failure. Package-private for the guide's doc-lint.
   */
  static final String QUARANTINE_LOG =
      "Saga {} of type {}: forward command {} (index {}) of the event at offset {} was refused for"
          + " a type name or a registration: an event or command class has no registered name, a"
          + " command class has no decider, or a stored name is not known to the registry that"
          + " reads it. {} command(s) of the step ran before it in this delivery. Nothing is"
          + " compensated: the event is quarantined as a saga dead-letter entry and the saga is"
          + " FAULTED; the other sagas go on. Register the class or the name (a command renamed in"
          + " this release pins its stored name; once a release has stored its new name, it keeps"
          + " that name and adds the stored one as an alias), deploy, then run"
          + " SagaDeadLetterReplayer.replayAll for the saga: the step runs again under the same"
          + " keys and the commands already stored answer from the command inbox.";

  /**
   * A forward command failed with a naming or registration refusal ({@link
   * SagaCommandDispatch#namingRefusal}): the registry the command bus names events with has no name
   * for an event class a decider returned or cannot name it, the event store's registry does not
   * know the name the bus gave, a stored event of the command's aggregate carries a name this
   * release does not resolve, the command's class has no command name or no decider, or its
   * idempotency key is recorded on its stream under a command name this release does not know (a
   * command class renamed without its stored name kept). Each is a mistake of the running release,
   * refused before the command's events and inbox row were written, and a replay after the fix
   * completes the command.
   *
   * <p>The event is quarantined through the runner's poison path ({@link
   * SagaPoisonException#afterDispatch}, as {@link #routeFencedStep} does for a row it cannot
   * route): the runner records the event as a saga dead-letter entry whose error type is the class
   * of the failure the bus raised, anchored at the event's timestamp, and the saga {@code FAULTED}
   * with its status before the fault kept (none on a genesis-pending row, which a replay re-evolves
   * from the initial state). Nothing was written for this step beyond the commands before the
   * refused one, which committed with their inbox rows: the row still holds the state before the
   * event, so {@code SagaDeadLetterReplayer.replayAll} after the fix evolves the event from that
   * state, dispatches the same commands under the same forward keys — those already stored answer
   * from the inbox — and applies the event; that write restarts the saga's forward deadline. Other
   * sagas of the type are not held, and the timeout runner does not claim a {@code FAULTED} saga.
   * The entry's anchor bounds the replay to the command-inbox window counted from the event.
   */
  private SagaPoisonException forwardQuarantined(
      SagaId sagaId,
      SagaType type,
      SagaTrigger.ForwardStep fs,
      int index,
      SagaCommand sagaCommand,
      int executedCommands,
      Exception failure) {
    LOG.error(
        QUARANTINE_LOG,
        LogSanitizer.sanitizeForLog(sagaId.value()),
        type.value(),
        sagaCommand.command().getClass().getSimpleName(),
        index,
        fs.event().globalOffset().value(),
        executedCommands,
        failure);
    return SagaPoisonException.afterDispatch(sagaId, failure);
  }

  /**
   * The event CAS ({@link SagaStore#applyEvent}): status, state, version+1, {@code
   * last_applied_offset = GREATEST(old, offset)}, {@code genesis_applied} when {@code startPath},
   * {@code last_replayed_offset} when {@code replayRedrive}. A deterministic conversion failure
   * becomes poison (the adapter quarantines the triggering event); a transient one propagates. A
   * CAS conflict PROPAGATES as a {@link SagaRowConflictException}, which {@link SagaRunner} runs
   * the step again on — the run again reloads and dedups on the recorded offsets — on the start and
   * the correlated path alike (with create-first there is no "swallow the concurrent create" case
   * left here: the create happened in {@link #genesisStep}). Before it propagates, a conflict that
   * follows an executed forward command is checked for a compensation episode opened underneath the
   * step ({@link #reportCompensationUnderForwardStep}).
   *
   * @param executedCommands how many forward commands the step's loop executed in this call
   * @param afterForwardLoop whether the step ran a forward loop with at least one command, whose
   *     commands may be stored: a conversion poison of the write is then one raised after dispatch
   */
  private void applyEvent(
      SagaId sagaId,
      SagaType type,
      S state,
      SagaStatus status,
      long rowVersion,
      SagaTrigger.ForwardStep fs,
      int executedCommands,
      boolean afterForwardLoop) {
    try {
      sagaStore.applyEvent(sagaId, type, state, status, rowVersion, appliedEvent(fs));
    } catch (SagaStateSerializationException conversionFailed) {
      throw afterForwardLoop
          ? SagaStateConversion.classifyAfterDispatch(sagaId, conversionFailed)
          : SagaStateConversion.classify(sagaId, conversionFailed);
    } catch (OptimisticLockException conflict) {
      recordCasConflict();
      reportCompensationUnderForwardStep(
          sagaId, type, fs, executedCommands, /* lostItsOwnClaim= */ false);
      // the runner runs the step again: the reload dedups on the recorded offsets
      throw new SagaRowConflictException(conflict);
    }
  }

  /**
   * Reports a compensation episode opened underneath a forward step that executed a command: one
   * log line and one {@link StreamRuneMetrics#recordSagaCompensationUnderForwardStep} sample — at
   * INFO with the forward fence on, at WARN with it off. Called where the step's write after its
   * forward loop, or its own claim, is refused by the optimistic lock. It reports and changes
   * nothing: the caller's outcome stands whatever happens here.
   *
   * <p><b>What is reported.</b> A step reads the saga row, dispatches its forward commands and
   * writes the row; nothing it does between the read and the write is visible on the row. A
   * compensation claim by another path in that window — a timeout claim the step lock does not hold
   * back (a timeout runner of another node, or one given a lock of its own), a delivery of another
   * node whose own command was rejected, a step nested on the thread of this one — succeeds at the
   * version the step read, and the compensation is computed from a state that does not include the
   * step. With the forward fence off, a forward command the step commits after that compensation is
   * undone by nothing, and the redelivered event meets a row in its episode or a terminal row and
   * is not applied. The step learns of the claim when its own write loses.
   *
   * <p><b>With the forward fence on</b> ({@link #forwardFence()}), a forward command the step
   * dispatches after the claim is refused at its commit and the step goes on from the row ({@link
   * #routeFencedStep}) without reaching this report. A sample then means only commands the step
   * stored before the episode opened — the executed-but-unrecorded step a cancel/void compensation
   * covers — and the line is an INFO that says so. With the fence off the line is a WARN: the
   * framework cannot tell which of the two orders happened.
   *
   * <p><b>The condition</b>, all of it read from the row after the lost write:
   *
   * <ol>
   *   <li>this call executed at least one forward command that stored events. A command the inbox
   *       answered was committed by an earlier attempt, before this attempt read the row, so before
   *       any claim this attempt can lose to; a command that stored nothing left nothing to undo;
   *   <li>the row carries an episode stamp. A forward step never starts on a stamped row — a
   *       stamped row is {@code COMPENSATING}, {@code FAULTED} out of it, or terminal, and {@link
   *       #forwardStep} routes all three away before {@code evolve} — so a stamp found here was
   *       written after this step read the row. No clock is compared;
   *   <li>the row does not record this step's event as applied: the genesis is not applied for a
   *       start event; {@code last_applied_offset} is below the event's offset for a live
   *       correlated event; {@code last_replayed_offset} is not the event's offset for a replayed
   *       one. A twin delivery of the same event that won the event write recorded the event, also
   *       when that write is the one that stamped the episode; a claim records no event. A row that
   *       records the event holds a state that includes this step's commands, dispatched by the
   *       twin under the same keys;
   *   <li>for a lost claim only: the stamp names another cause than this step's event. A twin
   *       delivery of the same event that was rejected at the same command and claimed first
   *       dispatched the commands before the rejected one under the same keys before its claim.
   * </ol>
   *
   * <p><b>What the report means.</b> The framework sees that an episode was opened in the window
   * and that the step executed commands in it. It does not see the order of each command's commit
   * and the compensation: a command that committed before the compensation ran is the
   * executed-but-unrecorded step a cancel/void compensation covers, one that committed after it
   * stays. The report names the saga to inspect.
   *
   * <p><b>What it does not see.</b> Two cases. A step that does not reach a write: it fails with a
   * retry-later failure at a later command, or the process dies, after an earlier command committed
   * late; its redelivery meets a row in its episode or a terminal row and runs no forward step. And
   * a step whose own claim loses to a twin delivery of the same event whose rejection does not
   * repeat: the twin is rejected at an earlier command and claims, this step's earlier commands
   * then succeed, a later one is rejected, and its claim loses to a stamp that names its own event
   * (condition 4, which a twin rejected at the same command needs).
   *
   * <p>The reload is one read on a path that has already lost. A reload that fails — the store is
   * unreachable, the state does not convert — is logged at DEBUG and nothing is reported.
   *
   * @param executedCommands how many forward commands this call executed
   * @param lostItsOwnClaim {@code true} when the refused write is the step's claim after a rejected
   *     command, {@code false} when it is the event write after the forward loop
   */
  private void reportCompensationUnderForwardStep(
      SagaId sagaId,
      SagaType type,
      SagaTrigger.ForwardStep fs,
      int executedCommands,
      boolean lostItsOwnClaim) {
    if (executedCommands == 0) {
      return;
    }
    Optional<LoadedSaga<S>> reloaded;
    try {
      reloaded = sagaStore.load(sagaId, type, orchestrator.stateType());
    } catch (RuntimeException reloadFailed) {
      LOG.debug(
          "Saga {} could not be read after a lost write; the check for a compensation episode"
              + " opened underneath its forward step is skipped",
          LogSanitizer.sanitizeForLog(sagaId.value()),
          reloadFailed);
      return;
    }
    if (reloaded.isEmpty()) {
      return;
    }
    LoadedSaga<S> row = reloaded.get();
    if (row.episodeVersion() == null || recordsAsApplied(row, fs)) {
      return;
    }
    if (lostItsOwnClaim && fs.event().metadata().eventId().equals(row.episodeCauseEventId())) {
      return;
    }
    // The saga type is a class name, written whole as the sweeper and the timeout runner write
    // it; the saga id is a business id and is sanitised.
    if (forwardFence) {
      LOG.info(
          "Saga {} {}: a compensation episode was opened underneath the forward step of the event"
              + " at offset {}, which executed {} forward command(s) in this call. With the"
              + " forward fence on, each of them was stored before the episode opened (a later"
              + " one is refused), so the compensation has to cover it: compensate with"
              + " cancel/void commands.",
          type.value(),
          LogSanitizer.sanitizeForLog(sagaId.value()),
          fs.event().globalOffset().value(),
          executedCommands);
    } else {
      LOG.warn(
          "Saga {} {}: a compensation episode was opened underneath the forward step of the event"
              + " at offset {}, which executed {} forward command(s) in this call. The"
              + " compensation is computed from a state that does not include that step. A"
              + " command the step committed before the compensation ran is what a cancel/void"
              + " compensation covers; one it committed after it is undone by nothing, and the"
              + " framework does not know which of the two happened. Inspect the target"
              + " aggregates of this saga for an effect its compensation did not undo.",
          type.value(),
          LogSanitizer.sanitizeForLog(sagaId.value()),
          fs.event().globalOffset().value(),
          executedCommands);
    }
    metrics.recordSagaCompensationUnderForwardStep(sagaTypeTag());
  }

  /** Whether {@code row} records the event of {@code fs} as applied, on that step's own path. */
  private static boolean recordsAsApplied(LoadedSaga<?> row, SagaTrigger.ForwardStep fs) {
    return fs.startPath() ? row.genesisApplied() : isRedelivery(row, fs);
  }

  /**
   * The {@link AppliedEvent} naming this step's delivery path and the applied event's id. The id is
   * recorded only when the write stamps a compensation episode (an evolved {@code COMPENSATING}),
   * as that episode's cause.
   */
  private static AppliedEvent appliedEvent(SagaTrigger.ForwardStep fs) {
    GlobalOffset offset = fs.event().globalOffset();
    AppliedEvent applied;
    if (fs.replayRedrive()) {
      applied = fs.startPath() ? AppliedEvent.replayedStart(offset) : AppliedEvent.replayed(offset);
    } else {
      applied = fs.startPath() ? AppliedEvent.liveStart(offset) : AppliedEvent.live(offset);
    }
    return applied.withEventId(fs.event().metadata().eventId());
  }

  private Optional<LoadedSaga<S>> reload(SagaId sagaId, SagaType type) {
    try {
      return sagaStore.load(sagaId, type, orchestrator.stateType());
    } catch (SagaStateSerializationException conversionFailed) {
      throw SagaStateConversion.classify(sagaId, conversionFailed);
    }
  }

  /**
   * {@link #reload} for a read made after forward commands of the step may have been stored: a
   * deterministic conversion failure is a poison raised after dispatch.
   */
  private Optional<LoadedSaga<S>> reloadAfterDispatch(SagaId sagaId, SagaType type) {
    try {
      return sagaStore.load(sagaId, type, orchestrator.stateType());
    } catch (SagaStateSerializationException conversionFailed) {
      throw SagaStateConversion.classifyAfterDispatch(sagaId, conversionFailed);
    }
  }

  /**
   * Claim-first for a forward command that failed with NO proof of retriability — a business
   * rejection (the intended case) or an unclassifiable failure (a proven retry-later failure is
   * routed to {@link #forwardRetryLater} instead and never reaches here). The row always exists
   * (the genesis-pending row precedes the first dispatch), so both paths CAS-claim with {@link
   * SagaStore#claimCompensating} at the row version. Start path: a lost claim is SWALLOWED ->
   * {@code CLAIM_LOST} (no orphaned refund — claim-first). Correlated path: a lost claim is
   * RETHROWN as a {@link SagaRowConflictException} (the runner runs the step again). Claim
   * COMPENSATING BEFORE invoking compensate() or dispatching any compensation command.
   *
   * <p>The claim lands the row at {@code rowVersion + 1}; that number is the optimistic-lock token
   * of the terminal write and nothing more. The episode's stamp — the version that scopes the
   * compensation keys, and the cause — is read back from the row ({@link #readClaimedEpisode}). On
   * a row without a stamp the claim writes one ({@code rowVersion + 1}, {@code episodeCause}) — the
   * case for every row this executor wrote, a start event's genesis-pending row included. On a row
   * that already carries one (a row a tool wrote) the claim keeps it, and the commands are keyed
   * with the stamp the row carries. A row deleted since the claim has no stamp: nothing is
   * dispatched and the stale view propagates on both paths. The run again of a start event then
   * finds no row and starts the saga again; that of a correlated event finds no row and is dropped.
   *
   * <p>The id of the event whose forward command failed is handed to the claim to be recorded with
   * a stamp the claim writes. A lost claim that follows an executed forward command is checked for
   * a compensation episode opened underneath the step by another cause ({@link
   * #reportCompensationUnderForwardStep}) before it is swallowed or rethrown.
   *
   * @param failure the forward command that failed, its failure, and how many forward commands the
   *     step executed in this call before it
   */
  private StepOutcome claimFirstAndCompensate(
      SagaId sagaId,
      SagaType type,
      S state,
      long rowVersion,
      SagaTrigger.ForwardStep fs,
      ForwardFailure failure) {
    int executedCommands = failure.executedCommands();
    Exception primary = failure.primary();
    SagaCommand failedCommand = failure.command();
    boolean startPath = fs.startPath();
    EventId episodeCause = fs.event().metadata().eventId();
    try {
      // The row always exists.
      sagaStore.claimCompensating(sagaId, type, state, rowVersion, episodeCause);
    } catch (SagaStateSerializationException conversionFailed) {
      // A deterministic claim-write conversion failure quarantines the triggering event
      // rather than wedging the subscription. Claim-first still holds — no compensation was
      // dispatched; forward commands before the rejected one may be stored.
      throw SagaStateConversion.classifyAfterDispatch(sagaId, conversionFailed);
    } catch (OptimisticLockException claimLost) {
      recordCasConflict();
      reportCompensationUnderForwardStep(
          sagaId, type, fs, executedCommands, /* lostItsOwnClaim= */ true);
      if (startPath) {
        LOG.debug(
            "Saga already claimed concurrently; skipping start-event compensation: {}",
            LogSanitizer.sanitizeForLog(sagaId.value()));
        return StepOutcome.CLAIM_LOST; // start: SWALLOW (dedup) — no orphaned refund (claim-first)
      }
      throw new SagaRowConflictException(claimLost); // correlated: the runner runs the step again
    }
    long claimVersion = rowVersion + 1;
    EpisodeStamp episode =
        readClaimedEpisode(sagaId, type, claimVersion, /* hasTriggeringEvent= */ true)
            .orElseThrow(
                () -> {
                  recordCasConflict();
                  return new SagaRowConflictException(
                      "Saga "
                          + LogSanitizer.sanitizeForLog(sagaId.value())
                          + " was removed after its compensation claim; nothing dispatched");
                });
    return compensateEpisode(
        sagaId,
        state,
        episode,
        claimVersion,
        primary,
        failedCommand,
        /* catchPoison= */ false,
        /* operatorForced= */ false);
  }

  /**
   * Refuses a ForwardStep resume of a {@code COMPENSATING} episode whose command-inbox dedup keys
   * cannot be proven younger than the configured retention window, by throwing a {@link
   * SagaPoisonException} wrapping {@link SagaStaleCompensationEpisodeException}.
   *
   * <p>Raised as POISON rather than the siblings' bare CAS-FAULT because this is the one member of
   * the re-driver set that HAS a triggering event. {@code SagaRunner.asEventListener} then
   * quarantines that event and marks the saga {@code FAULTED} — the siblings' exact end state
   * (halted, zero dispatches) plus a durable record of the event, which would otherwise be dropped
   * behind an advancing subscription checkpoint and be unrecoverable (the event-path loss). The
   * fault write ({@code SagaStore.markFaulted}) records the ROW's {@code pre_fault_status =
   * COMPENSATING} (the status it replaced), which arms the replayer's own {@code
   * STALE_COMPENSATION_BLOCKED} guard on the same anchor: a plain replay is refused until the
   * operator reconciles and forces.
   *
   * <p><b>A forced replay passes.</b> {@code force} on {@code SagaDeadLetterReplayer.replay}/{@code
   * replayAll} is the operator's explicit, per-saga acknowledgement of at-least-once, and it
   * reaches this guard as {@code ForwardStep.operatorForced}: a stale episode is then resumed
   * rather than refused — every compensation command re-dispatches under its ORIGINAL episode key,
   * so one whose key was pruned executes again, which is exactly what the operator acknowledged. It
   * is loud: a WARNING naming the saga and {@link StreamRuneMetrics#recordSagaForcedStaleResume}. A
   * live delivery and a non-forced replay cannot set the flag, so for them the guard is unchanged.
   *
   * <p><b>No triggering event.</b> The operator's {@code SagaDeadLetterReplayer.resumeFaulted}
   * resumes a give-up FAULTED episode through {@link SagaTrigger.ResumeFaultedEpisode} with {@code
   * hasTriggeringEvent = false}: the same anchor, the same window and the same forced pass, but a
   * refusal has nothing to quarantine and the row is already FAULTED, so it throws the bare {@link
   * SagaStaleCompensationEpisodeException} — no dispatch, no write — and the replayer reports
   * {@code STALE_COMPENSATION_BLOCKED}. This is the second line behind the replayer's own refusal,
   * for a replayer built without the window.
   *
   * <p>Anchor: the durable, fault-cycle-immutable {@code episodeClaimedAt} — the earliest instant
   * any of the episode's keys can have been written — and nothing else: the SAME anchor as {@code
   * SagaTimeoutRunner}, {@code SagaCompensationRetrySweeper} and the replayer, never a third clock,
   * never the dead-letter entry's resettable {@code faultedAt}, and never the row's {@code
   * updatedAt}, which a fault refreshes and so would make a stale episode look fresh. Every row in
   * a compensation episode carries the stamp, and {@link #requireStampedEpisode} has already
   * refused one that does not on every path that reaches this guard, so there is no "no anchor ⇒
   * proceed unguarded" case.
   *
   * <p>Deliberately NOT unified with the three sibling guards into one implementation: they end in
   * a CAS-FAULT with no event to record, this one ends in a quarantine-and-fault driven by the
   * adapter. The shared, load-bearing part is the anchor and the remedy, both stated here and in
   * each sibling.
   */
  private void requireFreshEpisodeKeys(
      SagaId sagaId, EpisodeStamp episode, boolean operatorForced, boolean hasTriggeringEvent) {
    if (inboxRetentionMaxAge == null) {
      return;
    }
    if (!outlivedTheInboxWindow(episode)) {
      return;
    }
    Instant claimInstant = episode.claimedAt();
    Duration age = Duration.between(claimInstant, clock.instant());
    if (operatorForced) {
      LOG.warn(
          "Operator forced an at-least-once resume of a stale compensation episode for saga {}:"
              + " the episode has dwelled COMPENSATING for {}, past the command-inbox retention"
              + " window ({}), so its succeeded-compensation dedup keys may already be pruned."
              + " Resuming anyway because the operator forced it (replay(..., true) /"
              + " replayAll(sagaId, true) for a dead-letter replay, resumeFaulted(sagaId, true) for"
              + " a give-up fault): every compensation command is re-dispatched under its original"
              + " episode key, and any whose key was pruned EXECUTES AGAIN. This must match a"
              + " reconciliation an operator performed.",
          LogSanitizer.sanitizeForLog(sagaId.value()),
          age,
          inboxRetentionMaxAge);
      recordForcedStaleResume();
      return;
    }
    SagaStaleCompensationEpisodeException stale =
        new SagaStaleCompensationEpisodeException(sagaId, claimInstant, age, inboxRetentionMaxAge);
    if (!hasTriggeringEvent) {
      LOG.warn(
          "Refusing resumeFaulted for saga {}: its faulted compensation episode was claimed {}"
              + " ago, past the command-inbox retention window ({}), so its succeeded-compensation"
              + " dedup keys may already be pruned and a re-dispatch could re-execute them (double"
              + " refund). Nothing was dispatched and the row is unchanged. Reconcile what executed"
              + " downstream, then resumeFaulted(sagaId, true).",
          LogSanitizer.sanitizeForLog(sagaId.value()),
          age,
          inboxRetentionMaxAge);
      throw stale; // no event to quarantine: the replayer reports STALE_COMPENSATION_BLOCKED
    }
    LOG.warn(
        "Refusing event-path compensation resume for saga {}: the episode has dwelled COMPENSATING"
            + " for {}, past the command-inbox retention window ({}), so its succeeded-"
            + "compensation dedup keys may already be pruned and a re-dispatch could re-execute"
            + " them (double refund). Quarantining the triggering event and marking the saga"
            + " FAULTED WITHOUT dispatching anything.",
        LogSanitizer.sanitizeForLog(sagaId.value()),
        age,
        inboxRetentionMaxAge);
    throw new SagaPoisonException(sagaId, stale);
  }

  /** Whether the inbox may by now have pruned a key of {@code episode}. */
  private boolean outlivedTheInboxWindow(EpisodeStamp episode) {
    return inboxRetentionMaxAge != null
        && Duration.between(episode.claimedAt(), clock.instant()).compareTo(inboxRetentionMaxAge)
            > 0;
  }

  /**
   * The durable compensation-episode identity of a loaded row — its {@link EpisodeStamp}: the
   * stamped {@code episodeVersion}, the value the compensation idempotency key is scoped by, with
   * the claim instant and the cause recorded beside it. It is decoupled from the row version so a
   * fault->replay cycle (which bumps the row version but not {@code episode_version}) does not
   * shift the key and re-execute an already-executed compensation.
   *
   * <p><b>No fallback.</b> Every write that lands a row at {@code COMPENSATING} stamps the episode
   * in the same statement — the claim writes and, for an evolved {@code SagaState.status()} of
   * {@code COMPENSATING}, the {@code applyEvent} after the step's forward loop (the episode stamp
   * rule, {@link SagaStore#claimCompensating}) — so a row in a compensation episode without BOTH
   * {@code episodeVersion} and {@code episodeClaimedAt} violates the {@link SagaStore} contract.
   * Guessing either would be unsafe: a key derived from the row version re-executes a committed
   * compensation after the first fault->replay cycle, and an age measured from {@code updatedAt}
   * measures from the last fault. So the episode is REFUSED, nothing dispatched: as poison when a
   * triggering event is in scope (the adapter quarantines the event and marks the saga FAULTED,
   * exactly as the siblings' refusals end), bare otherwise (the sweeper, the timeout runner and the
   * replayer's {@code resumeFaulted} have no event to quarantine — they log it and leave the row
   * alone).
   */
  private static EpisodeStamp requireStampedEpisode(
      SagaId sagaId, LoadedSaga<?> row, boolean hasTriggeringEvent) {
    if (row.episodeVersion() == null || row.episodeClaimedAt() == null) {
      var unstamped = SagaUnstampedCompensationEpisodeException.ofRow(sagaId, row);
      if (hasTriggeringEvent) {
        throw new SagaPoisonException(sagaId, unstamped);
      }
      throw unstamped;
    }
    return new EpisodeStamp(
        row.episodeVersion(), row.episodeClaimedAt(), row.episodeCauseEventId());
  }

  /**
   * The stamp of a compensation episode exactly as a saga row carries it. {@link
   * #requireStampedEpisode} is the only place that creates one, and it copies the three values from
   * a {@link LoadedSaga}; {@link #compensateEpisode} and {@link #requireFreshEpisodeKeys} accept
   * nothing else, so no caller can hand them a version, an instant or a cause it worked out itself.
   *
   * @param version the episode version: the scope of the compensation idempotency keys
   * @param claimedAt the claim instant: the anchor of the key-age guards
   * @param causeEventId the id of the event that opened the episode, the causation id of its
   *     compensation commands; {@code null} when no event opened it
   */
  private record EpisodeStamp(long version, Instant claimedAt, EventId causeEventId) {}

  /**
   * Shared: compute compensations, dispatch under the episode-scoped key, transient -> leave
   * COMPENSATING ({@code COMPENSATING_LEFT}), terminal -> CAS-write (benign concurrent-terminalize
   * skipped). When {@code catchPoison}, a throwing {@code compensate()} is CAS-FAULTed here (no
   * event to quarantine); otherwise it propagates (adapter quarantines the triggering event).
   * Unifies the resume-compensation re-drive with the compensate tail of the two claim-first
   * variants — every adapter's compensation dispatch funnels through this one method.
   *
   * <p>{@code episode} is the stamp read from the saga row: its version scopes the compensation
   * idempotency key (the DURABLE episode identity) and its cause is the causation id of every
   * command dispatched here ({@code null} when no event opened the episode). {@code rowVersion} is
   * the CAS expected-version for the terminal / FAULT write: the row version a resume loaded, or
   * the version the caller's own claim landed at. The two versions are equal when a claim stamps a
   * row and DIFFER on a claim over a row that already carries a stamp and on a resume after a
   * fault->replay cycle bumped the row version — the whole point.
   *
   * @param operatorForced the operator's acknowledgement that a command whose key was pruned runs
   *     again
   */
  private StepOutcome compensateEpisode(
      SagaId sagaId,
      S state,
      EpisodeStamp episode,
      long rowVersion,
      Throwable cause,
      SagaCommand failedCommand,
      boolean catchPoison,
      boolean operatorForced) {
    SagaType type = sagaType;
    SagaOrigin origin = origin(sagaId);
    List<SagaCommand> compensations;
    try {
      compensations =
          poisonCommands(
              sagaId, "compensate", () -> orchestrator.compensate(state, cause, failedCommand));
    } catch (SagaPoisonException poison) {
      if (!catchPoison) {
        throw poison; // ForwardStep -> adapter quarantines
      }
      return faultEpisode(sagaId, rowVersion, poison); // resume/timeout -> FAULT
    }
    SagaCommandDispatch.CompensationOutcome outcome =
        SagaCommandDispatch.compensateAndClassify(
            compensations,
            commandBus,
            origin,
            episode.causeEventId(),
            i -> SagaCommandDispatch.episodeCompensationKey(sagaType, sagaId, episode.version(), i),
            // The commands go one after the other, and each can wait: the age checked before the
            // first one is asked again by the bus for a command the inbox has no row for.
            () -> !operatorForced && outlivedTheInboxWindow(episode),
            LOG,
            tracing);
    recordCompensation(outcome.name());
    if (!outcome.isTerminal()) {
      LOG.warn(
          "Saga {} compensation failed transiently; leaving COMPENSATING to resume",
          LogSanitizer.sanitizeForLog(sagaId.value()));
      // A wholly refused-admission re-drive attempted nothing — surface it distinctly so
      // the sweeper's give-up bookkeeping does not count it.
      return outcome == SagaCommandDispatch.CompensationOutcome.RETRY_REFUSED
          ? StepOutcome.COMPENSATING_REFUSED
          : StepOutcome.COMPENSATING_LEFT;
    }
    SagaStatus classified = outcome.terminalStatus();
    try {
      sagaStore.update(sagaId, type, state, classified, rowVersion);
    } catch (SagaStateSerializationException conversionFailed) {
      // On a resume by the sweeper or the timeout runner the caller faults the episode; after a
      // timeout claim the row is COMPENSATING and the next re-drive is that resume.
      throw SagaStateConversion.classify(sagaId, conversionFailed);
    } catch (OptimisticLockException _) {
      recordCasConflict();
      LOG.debug(
          "Saga {} advanced concurrently; skipping terminalization",
          LogSanitizer.sanitizeForLog(sagaId.value()));
    }
    return classified == SagaStatus.COMPENSATED ? StepOutcome.COMPENSATED : StepOutcome.FAILED;
  }

  /**
   * CAS-FAULT a COMPENSATING episode at its version (no event to quarantine) via {@link
   * SagaStore#markFaulted} — the single fault write: NO state write, {@code pre_fault_status}
   * records the status being replaced (COMPENSATING here) so a later replay re-drive resumes the
   * episode from {@link LoadedSaga#effectiveStatus()}. The metric counts the TRANSITION into
   * FAULTED only ({@code markFaulted} returns {@code false} on a still-poison refresh). Shared
   * FAULT path for the {@code catchPoison} resume/timeout triggers — parallels the sweeper's
   * give-up branch ({@code SagaRunner.faultStuckCompensation}).
   */
  private StepOutcome faultEpisode(SagaId sagaId, long version, Throwable cause) {
    LOG.warn(
        "Compensation threw while resuming saga {}; marking FAULTED — fix the orchestrator, then"
            + " resume the episode with"
            + " SagaDeadLetterReplayer.resumeFaulted(sagaId)",
        LogSanitizer.sanitizeForLog(sagaId.value()),
        cause);
    return markFaulted(sagaId, version);
  }

  /**
   * Faults a saga whose state no write can convert, on a path without an event to quarantine: the
   * claim of a timeout, or the terminal write of a resume. No later poll changes the failure, and a
   * FAULTED row is in no sweep. The write carries no state, so the stored state stays for the
   * repair; {@code pre_fault_status} and the episode's stamp tell the operator's call where to go
   * on.
   *
   * @param remedy the call of {@code SagaDeadLetterReplayer} that goes on after the repair
   */
  private StepOutcome faultUnwritableState(
      SagaId sagaId, long version, String remedy, Throwable cause) {
    LOG.warn(
        "The state of saga {} cannot be written, and no retry changes that; marking FAULTED, the"
            + " stored state is unchanged. Repair the stored state or its conversion, then call"
            + " SagaDeadLetterReplayer.{}",
        LogSanitizer.sanitizeForLog(sagaId.value()),
        remedy,
        cause);
    return markFaulted(sagaId, version);
  }

  /** The fault write of a path without an event; a lost one leaves the row to its other writer. */
  private StepOutcome markFaulted(SagaId sagaId, long version) {
    try {
      if (sagaStore.markFaulted(sagaId, sagaType, version)) {
        recordFaulted();
      }
    } catch (OptimisticLockException _) {
      recordCasConflict();
      LOG.debug(
          "Saga {} advanced concurrently; skipping FAULTED write",
          LogSanitizer.sanitizeForLog(sagaId.value()));
    }
    return StepOutcome.FAULTED;
  }

  /**
   * Runs one orchestrator pure-logic SPI call, converting BOTH failure modes of the SPI contract
   * into a {@link SagaPoisonException}: a thrown {@link RuntimeException} and a {@code null}
   * RETURN.
   *
   * <p><b>The executor's own SPI calls.</b> Converting only THROWS and handing {@code step.get()}
   * back unchecked is not enough. A {@code null} return — a deterministic user-logic contract
   * violation exactly like a throw, e.g. a {@code switch} arm that forgot to {@code return
   * List.of()} — would sail PAST the quarantine and NPE in this executor's own frame ({@code
   * state.status()} at the evolve site, {@code commands.size()} at the handle site, {@code
   * compensations.isEmpty()} inside {@code compensateAndClassify} at the compensate site). That NPE
   * is not a {@code SagaPoisonException}, so {@code SagaRunner.asEventListener}'s catch would never
   * see it: it would propagate out of {@code onEvents}, the subscription checkpoint would never
   * advance, and {@code ResilientPollLoop} would retry the identical batch forever — permanent
   * head-of-line blocking for every listener on that subscription, with no dead-letter entry and no
   * FAULTED saga.
   *
   * <p>Rejecting the null HERE, at the single choke point every SPI call in this class already
   * routes through, closes the whole class in one place: the violation becomes a poison quarantine
   * of the one offending event (entry written, saga FAULTED, batch continues) instead of an
   * infra-classified wedge. The message names the SPI method so the dead-letter entry tells the
   * operator which orchestrator method to fix. Deliberately a RUNTIME rejection rather than a
   * nullness-annotation pass: the orchestrator is compiled in the USER's build, where a static
   * checker in this build never runs.
   *
   * @param spiCall the SPI method being invoked, named in the recorded cause
   */
  private <T> T poison(SagaId sagaId, String spiCall, Supplier<T> step) {
    T value;
    try {
      value = step.get();
    } catch (RuntimeException e) {
      throw new SagaPoisonException(sagaId, e);
    }
    if (value == null) {
      throw new SagaPoisonException(
          sagaId,
          new NullPointerException(
              "SagaOrchestrator."
                  + spiCall
                  + " returned null — the SagaOrchestrator contract requires a non-null value"
                  + " (return an empty List, not null, when no action is needed). The offending"
                  + " event is quarantined rather than retried, so the subscription is not"
                  + " wedged."));
    }
    return value;
  }

  /**
   * {@link #poison} for the two SPI calls that return a command LIST, additionally rejecting a null
   * ELEMENT. A null element is the same contract violation one level down, and it escaped into a
   * WORSE outcome than a wedge — a silent misclassification. On the forward path the NPE from
   * {@code sagaCommand.command()} fires INSIDE the dispatch {@code try}, so {@code catch (Exception
   * primary)} read it as a failed forward command and drove a full claim-first COMPENSATION (a real
   * refund) for a command that never failed. On the compensation path {@code
   * compensateAndClassify}'s per-command catch classified it TRANSIENT, returning {@code RETRY} and
   * leaving the saga {@code COMPENSATING} forever behind a deterministic bug no re-drive can fix.
   * Validating the whole list BEFORE the first dispatch makes both a quarantine, and makes the
   * validation all-or-nothing: no command from a malformed list is dispatched.
   *
   * <p>{@code SagaCommand}'s compact constructor already rejects a null {@code command}/{@code
   * aggregateId}, so the element itself is the only reachable null.
   */
  private List<SagaCommand> poisonCommands(
      SagaId sagaId, String spiCall, Supplier<List<SagaCommand>> step) {
    List<SagaCommand> commands = poison(sagaId, spiCall, step);
    for (int i = 0; i < commands.size(); i++) {
      if (commands.get(i) == null) {
        throw new SagaPoisonException(
            sagaId,
            new NullPointerException(
                "SagaOrchestrator."
                    + spiCall
                    + " returned a null SagaCommand at index "
                    + i
                    + " — the SagaOrchestrator contract requires a list of non-null commands. No"
                    + " command from this list was dispatched; the offending event is"
                    + " quarantined."));
      }
    }
    return commands;
  }

  /**
   * The origin every command of saga {@code sagaId} is dispatched under: this executor's saga type
   * and the saga id, at hop 0. A function of those two alone, so every path that dispatches for the
   * saga (event delivery, redelivery, replay feed, timeout claim, sweeper resume) binds an equal
   * origin.
   */
  private SagaOrigin origin(SagaId sagaId) {
    return SagaOrigin.dispatchedBy(sagaType, sagaId);
  }

  /** The {@code saga.type} metric tag: the saga type name ({@link SagaType#value()}). */
  private String sagaTypeTag() {
    return sagaType.value();
  }

  private void recordCasConflict() {
    metrics.recordSagaCasConflict(sagaTypeTag());
  }

  private void recordCompensation(String outcome) {
    metrics.recordSagaCompensation(sagaTypeTag(), outcome);
  }

  private void recordForcedStaleResume() {
    metrics.recordSagaForcedStaleResume(sagaTypeTag());
  }

  private void recordFaulted() {
    metrics.recordSagaFaulted(sagaTypeTag());
  }
}
