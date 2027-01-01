package org.streamrune.runtime;

import java.sql.SQLException;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.BooleanSupplier;
import java.util.function.IntFunction;
import org.slf4j.Logger;
import org.streamrune.core.CircuitBreakerOpenException;
import org.streamrune.core.Command;
import org.streamrune.core.CommandBus;
import org.streamrune.core.CommandBusClosedException;
import org.streamrune.core.CommandBusOverloadedException;
import org.streamrune.core.CommandFailureClassification;
import org.streamrune.core.DomainException;
import org.streamrune.core.EventSchemaAheadException;
import org.streamrune.core.IdempotencyKeyConflictException;
import org.streamrune.core.LockException;
import org.streamrune.core.NoDeciderException;
import org.streamrune.core.OptimisticLockException;
import org.streamrune.core.ReservedCorrelationIdException;
import org.streamrune.core.StreamRuneContext;
import org.streamrune.core.UnknownEventTypeException;
import org.streamrune.core.UnregisteredCommandClassException;
import org.streamrune.core.UnregisteredEventClassException;
import org.streamrune.core.crypto.CryptoMappingException;
import org.streamrune.core.crypto.CryptoOperationException;
import org.streamrune.core.crypto.SubjectForgottenException;
import org.streamrune.core.saga.SagaCommand;
import org.streamrune.core.saga.SagaForwardFencedException;
import org.streamrune.core.saga.SagaId;
import org.streamrune.core.saga.SagaOrigin;
import org.streamrune.core.saga.SagaStatus;
import org.streamrune.core.tracing.SpanAttributes;
import org.streamrune.core.tracing.SpanKind;
import org.streamrune.core.tracing.StreamRuneTracing;
import org.streamrune.core.tracing.TraceAttributes;
import org.streamrune.core.tracing.TraceScope;
import org.streamrune.core.tracing.TracingArea;
import org.streamrune.core.types.CausationId;
import org.streamrune.core.types.EventId;
import org.streamrune.core.types.IdempotencyKey;
import org.streamrune.core.types.LogSanitizer;
import org.streamrune.core.types.SagaType;

/**
 * Shared saga command dispatch + compensation classification used by SagaRunner and
 * SagaTimeoutRunner.
 */
final class SagaCommandDispatch {

  /** Depth cap so a cyclic {@code getCause()} chain cannot loop forever (matches the siblings). */
  private static final int MAX_CAUSE_DEPTH = 50;

  private SagaCommandDispatch() {}

  /**
   * Executes a saga-issued command with the dispatching saga stated as its cause: {@code origin}
   * and {@code causingEvent} — for a forward command the id of the triggering event, for a
   * compensation command the id of the event that opened the compensation episode — are bound as
   * {@link StreamRuneContext#CAUSE}, and the command bus copies them into {@link
   * org.streamrune.core.EventMetadata#sagaOrigin()} and {@link
   * org.streamrune.core.EventMetadata#causationId()} of every event the command produces. The
   * request correlation id bound is the origin's ({@link SagaOrigin#correlationId()}, {@code
   * streamrune:saga:<sagaType>:<sagaId>}), a form the request edge refuses from a client; ambient
   * trace/user/baggage is preserved. The {@code key} is recorded atomically with the append so
   * redelivered correlated events short-circuit without re-running the handler.
   *
   * <p><b>The bound cause is the same on every attempt.</b> {@code origin} is a function of the
   * saga type and the saga id, and {@code causingEvent} is the id of a stored event — the
   * triggering event of a forward step, which is the same event on every delivery of it, or the
   * cause recorded with a compensation episode's stamp, which every resume reads from the saga row
   * ({@link org.streamrune.core.saga.LoadedSaga#episodeCauseEventId()}). A first attempt, a
   * redelivery, a replay feed, a timeout re-pick and a sweeper resume of the same command therefore
   * bind equal values: whichever attempt commits the command stores the same saga origin, the same
   * correlation id (a function of the origin's saga type and saga id) and the same causation id.
   * The idempotency keys are derived from the saga type and the saga id and not from the
   * correlation id ({@link #forwardKey}, {@link #episodeCompensationKey}), so the form of the
   * correlation id takes no part in what the command inbox deduplicates. The trace id, the user id
   * and the baggage of the stored events are those of the ambient context of the thread that
   * commits the command (none on a subscription thread, an operator's on a replay run from a
   * request). The ambient context is {@link StreamRuneContext#CURRENT}, or — with a {@link
   * VirtualThreadCommandBus} and {@code CURRENT} unbound — the bus's {@link
   * VirtualThreadCommandBus.Builder#unboundRequestContext unbound-request-context source}, so a
   * replay run from a request on a thread outside the request filter's binding records the operator
   * too. It contributes nothing else: the saga's correlation id, {@link
   * StreamRuneContext#SAGA_OWNED} and the saga origin are bound as always.
   *
   * <p><b>A VETO is never a silent success.</b> A user {@link
   * org.streamrune.core.CommandInterceptor} whose {@code before()} returns {@code false}
   * (maintenance mode / kill switch / rate limiter — a documented first-class bus feature) makes
   * the bus RETURN a {@code VETOED} {@link CommandBus.CommandResult} without throwing. Discarding
   * that result made a vetoed saga command indistinguishable from success: a vetoed compensation
   * terminal-wrote {@code COMPENSATED} with the refund never run (silent money loss), and a vetoed
   * forward command persisted forward progress with the side effect never executed. The result is
   * therefore captured and a veto surfaces as {@link SagaCommandVetoedException}. An {@code
   * IDEMPOTENT_REPLAY} short-circuit is a SUCCESS (its events were persisted by the prior keyed
   * execution) and returns normally. Consistent with the DLQ replay semantics. SAGA_OWNED semantics
   * are unchanged — the veto is made visible, interceptors are not bypassed.
   *
   * <p><b>And it is not a rejection either.</b> A veto refuses to ADMIT the command: the domain
   * never saw it, so no business answer exists, and no infrastructure was touched, so no health
   * evidence exists. That is exactly the reading the circuit breaker already gives it ("this
   * callback carries no evidence"), and exactly the reading given to the framework's OWN admission
   * gate, {@link CircuitBreakerOpenException} — a veto that happens to throw rather than return
   * {@code false}. Binning a user veto as a permanent business rejection would contradict both, and
   * one maintenance window would terminally FAIL every in-flight saga with its undo never run.
   * Every consumer abstains instead: the forward loop leaves the saga untouched and propagates for
   * redelivery ({@link #isRetryLater}), and {@link #compensateAndClassify} keeps the episode {@code
   * COMPENSATING} for the resume paths — never {@code COMPENSATED} (that protection holds) and
   * never terminal {@code FAILED}.
   *
   * <p><b>The context built here is a RECONSTRUCTION, not an ingress.</b> The correlation id is
   * {@code origin.correlationId()} — the reserved prefix, then the saga type and the saga id
   * verbatim — and every background entry point (timeout runner, compensation sweeper, dead-letter
   * replayer) got that {@code SagaId} out of {@code saga_state} / {@code saga_dead_letters} via
   * {@code PostgresSagaStore}; the trace/user fields are copied from an ambient context that may
   * itself be a reconstruction. So this uses the plain {@code RequestContext} constructor and NOT
   * {@code RequestContext.fromRequest} — the {@code IdConstraints} bound and the refusal of the
   * reserved prefix belong only where an unauthenticated header first enters the system. Through
   * {@code fromRequest} no saga could dispatch at all: the door refuses the very prefix this method
   * binds, and the reserved form of a saga id longer than 255 minus 17 minus the length of the saga
   * type exceeds its length bound. Enforcing it here threw before the bus was ever called, which
   * the forward classifier reads as permanent evidence ({@link #isRetryLater} is {@code false} for
   * {@code IllegalArgumentException}) → claim-first compensation → every compensation dispatch
   * fails identically at the identical point → terminal {@code FAILED} with the undo never
   * dispatched. {@code SagaId}s are business ids chosen by application code and are not bound by
   * {@code IdConstraints} (a saga id may carry a control character), so any such saga would take
   * exactly that path.
   *
   * <p>Note also why "sanitize instead of reject" would have been the worse answer here: {@link
   * #forwardKey} and {@link #episodeCompensationKey} both embed {@code sagaId.value()} verbatim, so
   * rewriting the id would change every idempotency key derived from it. During a rolling upgrade
   * the two node versions would derive DIFFERENT keys for the same logical command, the command
   * inbox would not dedup them, and the side effect — a refund — would execute twice.
   * Reconstruction must be verbatim.
   *
   * @param commandBus the bus the command is executed on
   * @param origin the dispatching saga (required)
   * @param causingEvent the id of the event the command reacts to: the triggering event of a
   *     forward command, the event that opened the episode of a compensation command; {@code null}
   *     for a compensation command of an episode opened with no event in hand (a timeout claim, an
   *     operator's compensation of a faulted forward step)
   *     <p><b>The forward fence.</b> With {@code forwardFenced}, the dispatch also binds {@link
   *     StreamRuneContext#SAGA_FORWARD} to {@code origin} and {@code key}: the command bus hands
   *     the origin to the event store with the command's keyed append, and the store refuses the
   *     append ({@link SagaForwardFencedException}) once the saga row carries a compensation
   *     episode, is terminal or is gone, in the same transaction that would store the command's
   *     events. Only a forward command of a runner whose fence is on is dispatched so; a
   *     compensation command never is ({@link #compensateAndClassify}).
   * @param command the saga-issued command
   * @param key the command's idempotency key
   * @param forwardFenced whether the command is a forward command that the event store fences
   *     against the saga row
   * @return {@code true} when this call executed the command and the command stored events; {@code
   *     false} when the command inbox answered it with the outcome of an earlier execution under
   *     the same key ({@link CommandBus.CommandResult#idempotentReplay()}), whose events were
   *     stored by that execution, and when the command ran and stored nothing. A bus that returns
   *     no result is taken to have executed the command
   * @throws NullPointerException when {@code origin} is {@code null}; the bus is not called
   * @throws SagaCommandVetoedException when an interceptor vetoed the command (it never executed)
   * @throws SagaForwardFencedException when the event store refused a fenced forward command; it
   *     stored nothing
   */
  static boolean dispatch(
      CommandBus commandBus,
      SagaOrigin origin,
      EventId causingEvent,
      Command command,
      IdempotencyKey key,
      boolean forwardFenced) {
    return dispatch(commandBus, origin, causingEvent, command, key, forwardFenced, () -> false);
  }

  /**
   * {@link #dispatch(CommandBus, SagaOrigin, EventId, Command, IdempotencyKey, boolean)} of a
   * command that may have run before. The command bus asks {@code outlivedItsKey} when the inbox
   * has no row under {@code key}, and runs the command only when the row cannot have been pruned.
   *
   * @throws ReplayOutlivedItsKeyException when it can; the command stored nothing
   */
  static boolean dispatch(
      CommandBus commandBus,
      SagaOrigin origin,
      EventId causingEvent,
      Command command,
      IdempotencyKey key,
      boolean forwardFenced,
      BooleanSupplier outlivedItsKey) {
    Objects.requireNonNull(origin, "origin is required");
    // The bus's view of the caller: CURRENT when bound, else (VirtualThreadCommandBus) its
    // unbound-request-context source — the request an operator replays a saga from, on a thread
    // outside the request filter's binding. Null on every background entry point either way.
    StreamRuneContext.RequestContext ambient =
        commandBus instanceof VirtualThreadCommandBus bus
            ? bus.callerRequestContext()
            : StreamRuneContext.capture();
    StreamRuneContext.RequestContext ctx =
        new StreamRuneContext.RequestContext(
            ambient != null ? ambient.traceId() : null,
            ambient != null ? ambient.userId() : null,
            origin.correlationId(),
            Instant.now(),
            ambient != null ? ambient.baggage() : Map.of(),
            // Carry the request edge's captured authority when a
            // saga is driven synchronously from a request thread (SagaDeadLetterReplayer's operator
            // path). SAGA_OWNED already short-circuits AnnotationAuthorizationInterceptor ahead of
            // it, so this matters only for a deployment that opted out with
            // honorSagaSystemPrincipal=false — there, dropping it would deny the saga's commands on
            // the very path where the caller IS authenticated. Null on every background entry point
            // (subscription poll, timeout runner, compensation sweeper), where ambient is null too.
            ambient != null ? ambient.authority() : null);
    CausationId causation = causingEvent == null ? null : CausationId.of(causingEvent.value());
    ScopedValue.Carrier carrier =
        ScopedValue.where(StreamRuneContext.CURRENT, ctx)
            .where(StreamRuneContext.SAGA_OWNED, Boolean.TRUE)
            .where(StreamRuneContext.CAUSE, new StreamRuneContext.DispatchCause(causation, origin));
    if (forwardFenced) {
      carrier =
          carrier.where(
              StreamRuneContext.SAGA_FORWARD, new StreamRuneContext.SagaForward(origin, key));
    }
    // Beside the scoped values, the bus is handed the saga in a field of this thread. It compares
    // the two before anything of the command runs (VirtualThreadCommandBus refuses a mismatch) and
    // takes the provenance of the command's events, and the forward fence, from the handed saga.
    new SagaDispatchOffer(origin, causation, command, key, forwardFenced, outlivedItsKey).offer();
    CommandBus.CommandResult result;
    try {
      result = carrier.call(() -> commandBus.execute(command, key));
    } finally {
      SagaDispatchOffer.withdraw();
    }
    // Null-tolerant like DeadLetterRetryRunner.processEntry: a third-party bus returning null is
    // treated as an executed command, never as a veto.
    if (result != null && result.vetoed()) {
      throw new SagaCommandVetoedException(
          result.shortCircuitedBy(), command.getClass().getSimpleName());
    }
    if (result == null) {
      return true;
    }
    return !result.idempotentReplay() && result.events() != null && !result.events().isEmpty();
  }

  /**
   * Forward command key: deterministic per (saga type, saga, triggering event offset, command
   * index), with the text {@code saga:<sagaType>:<sagaId>:<triggerOffset>:<index>}. The saga type
   * keeps two saga types that derive one saga id apart in the command inbox; a saga type name holds
   * no {@code ':'}, so the text parses unambiguously. The longest key (a 100-character type, a
   * 255-character id) fits the 512-character key.
   *
   * <p>Built through {@link IdempotencyKey}'s canonical constructor — its DECODE door — never
   * {@link IdempotencyKey#of}, the ingress factory that refuses control characters. The key is
   * derived from a stored saga id, and a {@code SagaId} is bounded in length, not in charset:
   * through {@code of}, a saga whose id carries a control character could never dispatch again, and
   * the derivation must stay byte-identical so a rerun presents the key an earlier run recorded.
   * The same holds for {@link #episodeCompensationKey}.
   */
  static IdempotencyKey forwardKey(
      SagaType sagaType, SagaId sagaId, long triggerOffset, int index) {
    return new IdempotencyKey(
        "saga:" + sagaType.value() + ":" + sagaId.value() + ":" + triggerOffset + ":" + index);
  }

  /**
   * The one compensation command key, shared by every path that dispatches a compensation command
   * of a saga: a start event's and a correlated event's delivery, a dead-letter replay feed, {@link
   * SagaTimeoutRunner}, {@link SagaCompensationRetrySweeper} and the operator's {@code
   * resumeFaulted} / {@code compensateFaulted}. A keyspace separate from the forward keys, scoped
   * by {@code episodeVersion} — the episode version stamped on the saga row by the write that
   * entered the episode ({@code LoadedSaga.episodeVersion()}). {@code SagaStepExecutor} reads it
   * from the row on every dispatch and never computes it.
   *
   * <p><b>Why every path must share this key:</b> more than one of them can drive compensation for
   * the same saga. The write that enters the episode — a claim, or a forward write that persists an
   * evolved {@code COMPENSATING} status — stamps the episode version on the row, and no later write
   * changes it. The path that opens the episode reads the stamp back before it dispatches; if it
   * then crashes (or loses the terminal write) before finishing, or while it is still dispatching,
   * another path resumes the <em>same</em> episode without re-claiming and reads the same stamp.
   * Because every path feeds the row's {@code episodeVersion} into this method, a genuine
   * double-delivery of the same logical compensation dedups in the command inbox instead of
   * double-executing the side effect.
   *
   * <p>The key text is {@code saga:<sagaType>:<sagaId>:episode:<episodeVersion>:comp:<index>}.
   */
  static IdempotencyKey episodeCompensationKey(
      SagaType sagaType, SagaId sagaId, long episodeVersion, int index) {
    // The decode door, as forwardKey explains.
    return new IdempotencyKey(
        "saga:"
            + sagaType.value()
            + ":"
            + sagaId.value()
            + ":episode:"
            + episodeVersion
            + ":comp:"
            + index);
  }

  /**
   * Whether {@code failure} is the event store's refusal of a fenced forward command: a {@link
   * SagaForwardFencedException} anywhere in the cause chain (bounded, so a cyclic chain cannot
   * loop). The command bus throws it unwrapped; an interceptor or a bus double may wrap it. The
   * step executor asks this before any other classification of a failed forward command: the
   * refusal is a fact about the saga row, not about the command, so it is neither a business
   * rejection to compensate nor a failure to retry.
   *
   * @param failure the exception a forward saga command dispatch threw (never null)
   */
  static boolean isForwardFenced(Throwable failure) {
    Throwable c = failure;
    for (int depth = 0; c != null && depth < MAX_CAUSE_DEPTH; depth++, c = c.getCause()) {
      if (c instanceof SagaForwardFencedException) {
        return true;
      }
    }
    return false;
  }

  /**
   * Whether {@code failure} is the command bus's refusal of the bindings a saga dispatch made: a
   * {@link ReservedCorrelationIdException} or a {@link SagaBindingsMismatchException} anywhere in
   * the cause chain (bounded, so a cyclic chain cannot loop). They are the refusals of a saga's own
   * command that are framework invariants and never an answer about the business.
   *
   * <p>{@link #dispatch} binds the saga's reserved correlation id ({@link
   * SagaOrigin#correlationId()}) and the saga's origin together, in one carrier, around the
   * command, and hands the saga to the bus beside them ({@link SagaDispatchOffer}). The bus refuses
   * a reserved correlation id that is not the bound origin's ({@link
   * StreamRuneContext#requireNoForeignReservedCorrelationId()}) and bindings that name another saga
   * than the one it was handed. So under a saga's dispatch either refusal says that the bindings
   * the bus read are not the ones the dispatch made: something between the two bound other values
   * (a decorator of the bus that rebinds the context, a dispatch nested in the command), or the
   * read did not return the values just bound. The bus refuses before the command is looked up,
   * authorized, executed, stored or dead-lettered, so nothing was attempted and nothing about the
   * business was decided. Each attempt binds afresh, so a later attempt is not refused for the same
   * reason unless the cause persists.
   *
   * <p>Both saga paths therefore keep the flow and retry: the forward path reads it as retry-later
   * ({@link #isRetryLater}) and the compensation path as an attempted, retried compensation ({@link
   * #compensateAndClassify}). Both log it at {@code ERROR}: it is a defect to report, not an
   * operational condition.
   *
   * @param failure the exception a saga command dispatch threw (never null)
   */
  static boolean isBindingRefusal(Throwable failure) {
    Throwable c = failure;
    for (int depth = 0; c != null && depth < MAX_CAUSE_DEPTH; depth++, c = c.getCause()) {
      if (c instanceof ReservedCorrelationIdException
          || c instanceof SagaBindingsMismatchException) {
        return true;
      }
    }
    return false;
  }

  /**
   * The verdict of the FORWARD dispatch classifier ({@link #forwardVerdict}) on a failed forward
   * saga command.
   */
  enum ForwardVerdict {
    /**
     * Proven retriable: the saga is left alone (nothing written) and the failure propagates, so the
     * subscription delivers the event again.
     */
    RETRY_LATER,
    /**
     * A naming or registration mistake of the running release ({@link #namingRefusal}): the event
     * becomes a saga dead-letter entry and the saga is {@code FAULTED}, through the runner's poison
     * path, raised after dispatch ({@link SagaPoisonException#afterDispatch}): the entry is
     * anchored at the event's timestamp. Nothing is compensated and the other sagas of the type go
     * on; {@code SagaDeadLetterReplayer.replayAll} completes the step on the same keys after the
     * fix.
     */
    QUARANTINE,
    /** Anything else: claim the compensation episode and undo the flow. */
    COMPENSATE
  }

  /**
   * The classes of the naming and registration refusals (an {@code IdempotencyKeyConflictException}
   * only as {@link #isNamingRefusal} reads it): a failure of one of them anywhere in a forward
   * command's cause chain quarantines its saga ({@link #forwardVerdict}), and a compensation
   * command that fails with one is retried and counted ({@link #compensationVerdict}). The guide's
   * verdict tables are held to this list.
   */
  static final List<Class<? extends Throwable>> NAMING_REFUSALS =
      List.of(
          UnregisteredEventClassException.class,
          UnknownEventTypeException.class,
          UnregisteredCommandClassException.class,
          NoDeciderException.class,
          IdempotencyKeyConflictException.class);

  /**
   * Whether {@code failure} itself is one of {@link #NAMING_REFUSALS} — an {@link
   * IdempotencyKeyConflictException} only on the command's own stream and stamped {@link
   * IdempotencyKeyConflictException.RecordedName#UNKNOWN}. {@link NoDeciderException} and the
   * conflict are {@code IllegalArgumentException}s, so this test runs before the permanent-evidence
   * test sees them.
   */
  private static boolean isNamingRefusal(Throwable failure) {
    if (failure instanceof IdempotencyKeyConflictException conflict) {
      return conflict.sameStream()
          && conflict.recordedName() == IdempotencyKeyConflictException.RecordedName.UNKNOWN;
    }
    for (Class<? extends Throwable> refusal : NAMING_REFUSALS) {
      if (refusal.isInstance(failure)) {
        return true;
      }
    }
    return false;
  }

  /**
   * The naming or registration refusal in {@code failure}'s cause chain (bounded), the outermost
   * one, or {@code null} when there is none:
   *
   * <ul>
   *   <li>an {@link UnregisteredEventClassException}: the bus has no name for an event class a
   *       decider returned, its registry cannot name the class (the bus raises the registry's
   *       {@code UnsupportedOperationException} as this exception), or the store's registry reads
   *       the name back as another class;
   *   <li>an {@link UnknownEventTypeException}: a stored name of the command's aggregate that this
   *       release does not resolve, or a name the store's registry does not know on the append;
   *   <li>an {@link UnregisteredCommandClassException}: the bus's command type registry has no name
   *       for the command's class;
   *   <li>a {@link NoDeciderException}: no decider is registered for the command's class;
   *   <li>an {@link IdempotencyKeyConflictException} on the command's own stream whose recorded
   *       command type no class of this release answers to ({@link
   *       IdempotencyKeyConflictException.RecordedName#UNKNOWN}, stamped by the bus): the command
   *       class was renamed without keeping its stored name as a pin or an alias. A conflict on
   *       another stream, or whose recorded name is another registered class's ({@code KNOWN}: the
   *       saga's {@code handle} changed), or that no bus stamped, is not one.
   * </ul>
   *
   * <p>Each is a deterministic mistake of the running release's registration or wiring, never an
   * answer about the business, and each is raised before the command's events and inbox row are
   * written: a redelivery meets it again, and a replay after the fix completes the command.
   *
   * @param failure the exception a saga command dispatch threw (never null)
   */
  static Throwable namingRefusal(Throwable failure) {
    Throwable c = failure;
    for (int depth = 0; c != null && depth < MAX_CAUSE_DEPTH; depth++, c = c.getCause()) {
      if (isNamingRefusal(c)) {
        return c;
      }
    }
    return null;
  }

  /**
   * The FORWARD dispatch classifier: what a failed forward saga command means for its saga — a
   * proven <b>retry-later</b> signal (the saga is left alone, nothing written, the failure
   * propagated so the subscription redelivers), a naming mistake to <b>quarantine</b> (the event
   * becomes a saga dead-letter entry and the saga {@code FAULTED}), or a failure to
   * <b>compensate</b>. The cause chain is walked once (bounded, so a self-referential chain cannot
   * spin).
   *
   * <p><b>Quarantine first.</b> A naming refusal anywhere in the chain ({@link #namingRefusal}) is
   * {@link ForwardVerdict#QUARANTINE}, whatever else the chain carries. The command is valid and a
   * replay succeeds once a deployment registers the class or the name, so undoing the flow would
   * compensate a step that did not fail; holding the event for redelivery would stop every saga of
   * the subscription until the fix, and the saga's deadline would compensate it anyway. The
   * quarantine stops one saga, leaves the rest running and keeps the event for {@code
   * SagaDeadLetterReplayer.replayAll}. The rest of this description is about the two other
   * verdicts.
   *
   * <p><b>Why the forward path needs its OWN predicate rather than {@link
   * VirtualThreadCommandBus#DEFAULT_DLQ_ELIGIBLE}, which {@link #compensateAndClassify} uses one
   * method away.</b> The two paths ask the same question but pay wildly different prices for the
   * same mistake, so they cannot share the same fail-safe direction:
   *
   * <ul>
   *   <li>On the COMPENSATION path, "transient" means RETRY: the saga stays {@code COMPENSATING}
   *       and is re-driven. Mis-binning a deterministic failure as transient costs ONE saga, and
   *       even that is bounded — {@code SagaCompensationRetrySweeper}'s age-based give-up FAULTs
   *       it. So that path can afford the generous rule "everything that is not a business
   *       rejection is transient".
   *   <li>On the FORWARD path, "transient" means PROPAGATE, and propagation is the only way to get
   *       the event redelivered (a return would let the subscription checkpoint advance past it —
   *       the lost-event class). Nothing bounds it: {@code ResilientPollLoop} retries the identical
   *       batch with capped backoff forever, so mis-binning a deterministic failure as transient
   *       wedges EVERY listener on that subscription, with nothing dead-lettered — the exact
   *       head-of-line class the saga runner's poison handling exists to close. The generous rule
   *       would do that for a plain handler {@code NullPointerException} or an {@code
   *       EventStoreException} wrapping a Jackson mapping defect, neither of which is a {@code
   *       DomainException}.
   * </ul>
   *
   * <p><b>Outside a quarantine the rule proves only the direction that CHANGES behaviour.</b> The
   * {@link ForwardVerdict#COMPENSATE} verdict is the framework's documented contract: claim {@code
   * COMPENSATING} first, then compensate and terminalize — a halted, durable, operator-visible
   * outcome that never wedges a subscription. Only provable retry-later evidence diverts to the
   * propagate branch ({@link ForwardVerdict#RETRY_LATER}). The whole cause chain is scanned
   * (bounded, so a self-referential chain cannot spin) and PERMANENT evidence outranks every
   * retry-later marker, so mixed evidence without a naming refusal falls to {@code COMPENSATE}:
   *
   * <ol>
   *   <li>{@link SubjectForgottenException} anywhere ⇒ {@code COMPENSATE}. The subject was
   *       crypto-shredded and the engine will refuse to re-encrypt until an operator calls {@code
   *       reinstate} — the same permanent verdict {@code DEFAULT_DLQ_ELIGIBLE} and {@link
   *       SagaStateConversion} already reach. Checked first because it surfaces wrapped, underneath
   *       infrastructure-looking frames.
   *   <li>A {@link DomainException} or an {@link IllegalArgumentException} anywhere ⇒ {@code
   *       COMPENSATE}. This is the ONE meaning of "a forward command failed" for which undoing the
   *       business flow is the correct answer, and it is exactly the set {@code
   *       DEFAULT_DLQ_ELIGIBLE} and {@code
   *       CircuitBreakerCommandInterceptor.INFRASTRUCTURE_FAILURES} both exclude.
   *   <li>Otherwise, any of the following anywhere in the chain ⇒ {@code RETRY_LATER}. Every member
   *       is a signal the framework ALREADY classifies as transient somewhere else, so this
   *       introduces no new judgement:
   *       <ul>
   *         <li>{@link CircuitBreakerOpenException} — the breaker refused the command in {@code
   *             before()}, so it was never attempted and no side effect can have occurred. A pure
   *             "later" gate, bounded by the breaker's own cooldown. This is the trigger for the
   *             retry-later verdict: the breaker is a DEFAULT bean in all three integrations, so
   *             classified otherwise, a downstream incident would silently refund every saga that
   *             touched it.
   *         <li>{@link SagaCommandVetoedException} — a USER interceptor refused the command in
   *             {@code before()} by returning {@code false}. Same event as the line above,
   *             different spelling: nothing was attempted, nothing was decided, nothing was
   *             touched. In the permanent bucket above (as a {@code DomainException}) it would let
   *             a rate limiter or maintenance-mode window terminally FAIL every saga that received
   *             an event while it was on — with forward side effects already applied and the undo,
   *             vetoed by the same gate, never run. See {@link SagaCommandVetoedException} for the
   *             full argument; the operator remedy is to have such a gate consult {@code
   *             StreamRuneContext.isSagaDispatch()}.
   *         <li>{@link CommandBusClosedException} — the bus is shutting down, so the command was
   *             refused ADMISSION exactly like the two entries above: nothing was attempted,
   *             nothing was decided, nothing was touched. As a bare {@code IllegalStateException}
   *             this classifier could not prove it retriable, so a graceful node shutdown mid-flow
   *             would claim a compensation episode and issue the undo for a healthy saga — while
   *             {@link #compensateAndClassify} bins the very same exception RETRY. The redelivered
   *             event converges on the deterministic forward keys after restart.
   *         <li>{@link CommandBusOverloadedException} — the bus's {@code executeAsync} in-flight
   *             admission budget is exhausted. Same ADMISSION refusal shape as {@link
   *             CommandBusClosedException} directly above (nothing was attempted), so it gets the
   *             identical treatment for the identical reason.
   *         <li>The bus's OTHER {@code IllegalStateException} ("requires a CommandInbox") stays the
   *             plain type and stays out of this set: misconfiguration is not a "later".
   *         <li>{@link OptimisticLockException} / {@link LockException} — the bus's own retry
   *             ladder calls both {@code transientFailure} and retries them before giving up.
   *         <li>{@link SagaStepLockException} — a saga step did not get its saga's {@link
   *             SagaStepLock} within the step bound, or was interrupted while it waited. It read
   *             nothing and dispatched nothing. A step raises it before its forward loop, so it
   *             reaches this classifier only when an application's listener plumbing delivers an
   *             event inside a forward command's dispatch and lets the failure out through it.
   *         <li>{@link SQLException} — JDBC evidence: connection reset, pool exhaustion, statement
   *             timeout, failover. The same fail-safe marker {@link SagaStateConversion} and {@code
   *             ReadPoisonClassifier} key on.
   *         <li>{@link EventSchemaAheadException} — this replica is behind the stored schema: the
   *             command's aggregate holds an event a newer release stored at a {@code
   *             schema_version} this replica's upcaster chain does not reach, which is what the
   *             replicas still on the previous release meet during a rolling deployment of an
   *             event-schema change. The store answered and refused the load before anything was
   *             appended, so nothing was attempted against the command; the same command succeeds
   *             on a replica that reads that version, so the redelivery after the upgrade completes
   *             the step under the same forward keys. A command a saga dispatches is never
   *             dead-lettered, so redelivery is its only way to an upgraded replica, and
   *             compensating would undo a flow in which nothing failed. It is the framework's
   *             retry-later verdict in {@code CommandFailureClassification}, {@code
   *             ReadPoisonClassifier} and {@code ProjectionErrorClassifier} as well. An {@link
   *             UnknownEventTypeException} is not in this set: a stored type the reader does not
   *             register is deterministic, because nothing stored tells a newer release's type
   *             apart from a forgotten registration, and propagating it would wedge the
   *             subscription for good. It is quarantined instead (see above). Deploying the readers
   *             of a new event type before any writer emits it keeps a saga's forward commands from
   *             meeting it.
   *         <li>A plain {@link CryptoOperationException} (i.e. NOT a {@link
   *             CryptoMappingException}) — an engine-raised backend or key-level failure: a
   *             key-store/Vault/KMS outage, or a key the engine cannot use until an operator acts
   *             (disabled, missing or inaccessible). Nothing in it proves the failure permanent, so
   *             it is retry-later like the rest of this set: the event is redelivered until the
   *             engine answers, which for a key an operator must fix means the subscription retries
   *             until the operator fixes it. Again the same rule as {@link SagaStateConversion}.
   *         <li>{@link ReservedCorrelationIdException} and {@link SagaBindingsMismatchException} —
   *             the bus refused the bindings the dispatch made ({@link #isBindingRefusal}): an
   *             ADMISSION refusal like the first entries of this set, raised before the command was
   *             looked up. It is a permanent rejection for a command a request, a listener or a
   *             dead-letter replay dispatches under bindings of its own, which a retry presents
   *             again; a saga binds its correlation id and its origin afresh on every attempt, from
   *             the saga id. The step executor logs it at {@code ERROR} instead of the retry-later
   *             {@code WARN}. A refusal that persists holds the subscription, which reports every
   *             failed delivery, until the saga's deadline claims it — or, for a saga that declares
   *             no timeout, until the cause is fixed.
   *       </ul>
   *   <li>Anything else ⇒ {@code COMPENSATE}. Never divert a failure that could not be
   *       <em>proven</em> retriable onto an unbounded batch retry.
   * </ol>
   *
   * @param failure the exception a forward saga command dispatch threw (never null)
   */
  static ForwardVerdict forwardVerdict(Throwable failure) {
    boolean sawPermanent = false;
    boolean sawRetryLater = false;
    Throwable c = failure;
    for (int depth = 0; c != null && depth < MAX_CAUSE_DEPTH; depth++, c = c.getCause()) {
      if (isNamingRefusal(c)) {
        return ForwardVerdict.QUARANTINE; // a naming mistake outranks every other marker
      }
      if (c instanceof SubjectForgottenException
          || c instanceof DomainException
          || c instanceof IllegalArgumentException) {
        sawPermanent = true; // permanent evidence outranks every retry-later marker
      } else if (c instanceof CircuitBreakerOpenException
          || c instanceof SagaCommandVetoedException
          || c instanceof CommandBusClosedException
          || c instanceof CommandBusOverloadedException
          || c instanceof OptimisticLockException
          || c instanceof LockException
          || c instanceof SagaStepLockException
          || c instanceof SQLException
          || c instanceof EventSchemaAheadException
          || c instanceof ReservedCorrelationIdException
          || c instanceof SagaBindingsMismatchException
          || (c instanceof CryptoOperationException && !(c instanceof CryptoMappingException))) {
        sawRetryLater = true;
      }
    }
    return sawRetryLater && !sawPermanent ? ForwardVerdict.RETRY_LATER : ForwardVerdict.COMPENSATE;
  }

  /**
   * Whether {@link #forwardVerdict} is {@link ForwardVerdict#RETRY_LATER} for {@code failure}.
   *
   * @param failure the exception a forward saga command dispatch threw (never null)
   */
  static boolean isRetryLater(Throwable failure) {
    return forwardVerdict(failure) == ForwardVerdict.RETRY_LATER;
  }

  /**
   * Outcome of dispatching a compensation episode's commands.
   *
   * <p>Distinguishing a transient/infra compensation failure from a permanent one is what stops a
   * momentary DB blip (connection reset, pool exhaustion, {@code EventStoreException}) from
   * force-terminalizing a saga {@code FAILED} and silently abandoning the undo (refund never
   * issued, stock never released). A transient failure is RETRIABLE: the saga stays {@code
   * COMPENSATING} and the shared, episode-scoped resume path re-drives it — already-succeeded
   * compensations dedup in the command inbox, only the failed one re-runs — until it durably
   * succeeds. Only an empty compensation list, or an episode whose failed commands were all
   * rejected deterministically (a business rejection), terminalizes {@code FAILED}.
   */
  enum CompensationOutcome {
    /** At least one command, all dispatched successfully → terminal {@code COMPENSATED}. */
    COMPENSATED(SagaStatus.COMPENSATED),
    /**
     * Every failed compensation command failed deterministically (or there was none to run) →
     * terminal {@code FAILED}.
     */
    FAILED(SagaStatus.FAILED),
    /**
     * A transient/infra compensation failure → NOT terminal, also when another command of the
     * episode was rejected deterministically: the saga must be left {@code COMPENSATING} so the
     * resume path re-drives it. Carries no terminal status. A command the bus refused for the
     * bindings its dispatch made ({@link #isBindingRefusal}) is such a failure, and an attempt.
     */
    RETRY(null),
    /**
     * Every transient failure of the episode is a compensation command that attempted nothing
     * ({@link #attemptedNothing}): it was REFUSED ADMISSION — an open circuit breaker, a closing
     * bus, or an interceptor veto — or the event store refused to load its aggregate because this
     * replica is behind the stored schema, so nothing can be learned about the compensation itself.
     * Semantically {@link #RETRY} (the episode stays {@code COMPENSATING} for the resume paths),
     * but callers that COUNT attempts toward a give-up bound ({@code SagaCompensationRetrySweeper})
     * must not count this one: a sweeper that recorded a refused re-drive as a real attempt would,
     * one cycle past {@code giveUpAfter}, FAULT the saga with ZERO actual dispatches — the same
     * class the dead-letter retry runner guards against in {@code DeadLetterRetryRunner}. A mix of
     * refusals and genuine transient failures stays {@link #RETRY}: a real attempt happened.
     */
    RETRY_REFUSED(null);

    private final SagaStatus terminalStatus;

    CompensationOutcome(SagaStatus terminalStatus) {
      this.terminalStatus = terminalStatus;
    }

    /**
     * Whether the caller must terminal-write {@link #terminalStatus()}. {@code false} for {@link
     * #RETRY}, which must leave the saga {@code COMPENSATING} for the resume path.
     */
    boolean isTerminal() {
      return terminalStatus != null;
    }

    /** Terminal status to persist; throws for {@link #RETRY} (never terminal-written). */
    SagaStatus terminalStatus() {
      if (terminalStatus == null) {
        throw new IllegalStateException("RETRY has no terminal status");
      }
      return terminalStatus;
    }
  }

  /**
   * Dispatches each compensation command through {@link #dispatch} under {@code origin} and {@code
   * causingEvent}, swallowing+classifying individual failures into a {@link CompensationOutcome}:
   * COMPENSATED if there was at least one command and all dispatched successfully; RETRY if any
   * command failed transiently (so the undo must not be abandoned — the saga stays {@code
   * COMPENSATING} for the resume path), RETRY_REFUSED when every transient failure attempted
   * nothing ({@link #attemptedNothing}); FAILED if deterministic failures (business rejections) are
   * all that is left, or the list was empty.
   *
   * <p>A transient failure decides over a deterministic one, because the command it hit can still
   * undo its part. Every re-drive dispatches the whole list again: a command that was executed is
   * answered from the command inbox under its episode-scoped key and runs no second time, and a
   * rejected one, which stored nothing, is offered again and rejected again. Once the transient
   * failures are over the rejection is what is left, and the episode ends FAILED. An outage that
   * lasts ends as it does without a rejection: {@code SagaCompensationRetrySweeper} gives up and
   * faults the saga for an operator.
   *
   * <p>A command the bus refused for the bindings its dispatch made ({@link #isBindingRefusal}) is
   * not a business rejection, although the dead letter queue reads a {@link
   * ReservedCorrelationIdException} as permanent: a saga binds its correlation id and its origin
   * afresh on every attempt. It is a transient failure that counts as an attempt ({@code RETRY}),
   * logged at {@code ERROR}: the episode stays {@code COMPENSATING}, the undo is never abandoned as
   * {@code FAILED}, and a refusal that persists is faulted for an operator by {@code
   * SagaCompensationRetrySweeper} once its give-up horizon has passed.
   *
   * <p>Caller-supplied key scheme: the one caller, {@code SagaStepExecutor}, supplies the shared,
   * episode-scoped {@link #episodeCompensationKey}-derived keys on every path, scoped by the
   * episode version the saga row carries (the row version at which {@code COMPENSATING} was first
   * persisted), so a genuine double-delivery across paths dedups in the command inbox instead of
   * double-executing the side effect. The classification logic is identical for all callers.
   */
  static CompensationOutcome compensateAndClassify(
      List<SagaCommand> compensations,
      CommandBus commandBus,
      SagaOrigin origin,
      EventId causingEvent,
      IntFunction<IdempotencyKey> keyForIndex,
      Logger log) {
    return compensateAndClassify(
        compensations,
        commandBus,
        origin,
        causingEvent,
        keyForIndex,
        () -> false,
        log,
        StreamRuneTracing.NOOP);
  }

  /**
   * Records a failed compensation on its span. A refused compensation is a failure of the saga, so
   * the span is ERROR either way; a {@link DomainException} is recorded by its type alone ({@link
   * TraceAttributes#COMMAND_REJECTION_TYPE} and a {@link CompensationRejectedException} with no
   * message around it), as the command span records it, so its message is not exported.
   */
  private static void recordCompensationFailure(TraceScope scope, Exception failure) {
    if (failure instanceof DomainException rejection) {
      scope.setAttribute(TraceAttributes.COMMAND_REJECTION_TYPE, rejection.getClass().getName());
      scope.recordError(new CompensationRejectedException(rejection));
    } else {
      scope.recordError(failure);
    }
  }

  /**
   * {@link #compensateAndClassify(List, CommandBus, SagaOrigin, EventId, IntFunction, Logger)},
   * with each compensation command dispatched inside the span {@code saga/{SagaType}/compensate}
   * when {@code tracing} records the saga area. A command that fails records its exception there.
   * {@code outlivedItsKeys} says whether the inbox may have pruned the episode's keys: a command it
   * has no row for is then refused, and attempts nothing.
   */
  static CompensationOutcome compensateAndClassify(
      List<SagaCommand> compensations,
      CommandBus commandBus,
      SagaOrigin origin,
      EventId causingEvent,
      IntFunction<IdempotencyKey> keyForIndex,
      BooleanSupplier outlivedItsKeys,
      Logger log,
      StreamRuneTracing tracing) {
    if (compensations.isEmpty()) {
      return CompensationOutcome.FAILED;
    }
    boolean hadTransientFailure = false;
    boolean hadPermanentFailure = false;
    boolean hadAttemptedTransientFailure = false;
    boolean traced = tracing.enabled(TracingArea.SAGA);
    for (int i = 0; i < compensations.size(); i++) {
      TraceScope scope = traced ? startCompensation(tracing, origin, i) : TraceScope.NOOP;
      try {
        // A compensation command is never fenced: it is the command the fence makes room for.
        dispatch(
            commandBus,
            origin,
            causingEvent,
            compensations.get(i).command(),
            keyForIndex.apply(i),
            /* forwardFenced= */ false,
            outlivedItsKeys);
        scope.recordSuccess();
      } catch (Exception e) {
        recordCompensationFailure(scope, e);
        // Reuse the bus's DLQ-eligibility split: a business rejection
        // (DomainException/IllegalArgumentException) is deterministic and can never succeed on
        // retry, so an episode with nothing else left to retry ends FAILED; everything else
        // (EventStoreException, a connection/pool
        // failure, any other infra RuntimeException) is transient and must be RETRIED so the undo
        // is never dropped on a momentary blip.
        //
        // An interceptor VETO surfaces here as SagaCommandVetoedException. It is deliberately NOT a
        // DomainException, so it lands in this RETRY branch: the episode stays COMPENSATING and the
        // resume paths re-drive it. A re-drive whose every failure is such a refusal attempts
        // nothing (attemptedNothing below), so SagaCompensationRetrySweeper does not count it
        // toward its give-up: the episode waits for an admitted re-drive or for the key-age guard
        // to fault it. Terminalizing FAILED on the argument that "a veto is deterministic, re-
        // driving would spin forever" would be wrong: a veto is a load-shedding GATE, and the two
        // ways it can be wrong are not symmetric: staying COMPENSATING through a maintenance window
        // costs a bounded dwell and then actually issues the refund, whereas terminalizing
        // abandoned the undo permanently for a gate that lifts in minutes. What is unchanged is the
        // guarantee that a veto is never COMPENSATED.
        CompensationOutcome verdict = compensationVerdict(e);
        if (verdict == CompensationOutcome.FAILED) {
          hadPermanentFailure = true;
          log.warn(
              "Saga {} compensation command {} (index {}) was rejected, and no retry changes that:"
                  + " the episode ends FAILED once none of its other commands is left to retry",
              LogSanitizer.sanitizeForLog(origin.sagaId().value()),
              compensations.get(i).command().getClass().getSimpleName(),
              i,
              e);
        } else {
          hadTransientFailure = true;
          if (verdict == CompensationOutcome.RETRY) {
            hadAttemptedTransientFailure = true;
          }
          logRetriedCompensation(log, origin, compensations.get(i), i, e);
        }
      } finally {
        scope.close();
      }
    }
    // A command that can still succeed keeps the episode, whatever became of the others: the next
    // re-drive answers the executed ones from the command inbox and offers the rejected ones again.
    if (hadAttemptedTransientFailure) {
      return CompensationOutcome.RETRY;
    }
    if (hadTransientFailure) {
      return CompensationOutcome.RETRY_REFUSED;
    }
    return hadPermanentFailure ? CompensationOutcome.FAILED : CompensationOutcome.COMPENSATED;
  }

  /**
   * The COMPENSATION dispatch classifier: what one failed compensation command means for its
   * episode — {@link CompensationOutcome#FAILED} (a deterministic, business failure: the episode
   * terminalizes {@code FAILED}), {@link CompensationOutcome#RETRY} (the episode stays {@code
   * COMPENSATING} and is re-driven, and the re-drive counts toward the compensation-retry sweeper's
   * give-up) or {@link CompensationOutcome#RETRY_REFUSED} (re-driven, and not counted: the command
   * attempted nothing, {@link #attemptedNothing}).
   *
   * <p>It reuses the bus's dead-letter split: a business rejection ({@code DomainException}, {@code
   * IllegalArgumentException}) can never succeed on a retry, so it fails the episode; everything
   * else (an {@code EventStoreException}, a connection or pool failure, any other infrastructure
   * failure) is retried, so the undo is never dropped on a momentary blip.
   *
   * <p>An interceptor VETO ({@link SagaCommandVetoedException}) is deliberately NOT a {@code
   * DomainException}, so it is retried: the episode stays {@code COMPENSATING} and the resume paths
   * re-drive it. A re-drive whose every failure is such a refusal attempts nothing, so {@code
   * SagaCompensationRetrySweeper} does not count it toward its give-up: the episode waits for an
   * admitted re-drive or for the key-age guard to fault it. Terminalizing {@code FAILED} on the
   * argument that "a veto is deterministic, re-driving would spin forever" would be wrong: a veto
   * is a load-shedding GATE, and the two ways it can be wrong are not symmetric: staying {@code
   * COMPENSATING} through a maintenance window costs a bounded dwell and then actually issues the
   * refund, whereas terminalizing abandons the undo permanently for a gate that lifts in minutes. A
   * veto is never {@code COMPENSATED} either.
   *
   * <p>Two refusals are not answers about the undo and are retried and counted ({@code RETRY}),
   * whatever the dead-letter split says of them: the bus's refusal of the bindings the dispatch
   * made ({@link #isBindingRefusal}), and a naming refusal ({@link #namingRefusal}: an event class
   * with no name, a name the store's registry does not know, a stored name this release does not
   * resolve, a command class with no name or no decider, a key recorded on the command's stream
   * under a command name this release does not know). Counted, a refusal that persists is faulted
   * for an operator past the sweeper's give-up horizon instead of being re-driven without end, and
   * {@code SagaDeadLetterReplayer.resumeFaulted} completes the episode after the fix.
   *
   * @param failure the exception a compensation command dispatch threw (never null)
   */
  static CompensationOutcome compensationVerdict(Throwable failure) {
    if (isBindingRefusal(failure) || namingRefusal(failure) != null) {
      return CompensationOutcome.RETRY;
    }
    if (!VirtualThreadCommandBus.DEFAULT_DLQ_ELIGIBLE.test(failure)) {
      return CompensationOutcome.FAILED;
    }
    // A refused admission attempted nothing, and neither did a load the store refused on a replica
    // behind the stored schema; only a failure that actually reached the command counts as an
    // attempt for the sweeper's give-up bookkeeping.
    return attemptedNothing(failure)
        ? CompensationOutcome.RETRY_REFUSED
        : CompensationOutcome.RETRY;
  }

  /** The log line of a compensation command {@link #compensationVerdict} retries. */
  private static void logRetriedCompensation(
      Logger log, SagaOrigin origin, SagaCommand command, int index, Exception failure) {
    String commandName = command.command().getClass().getSimpleName();
    if (isBindingRefusal(failure)) {
      log.error(
          "Saga {} compensation command {} (index {}) was refused by the command bus for the"
              + " bindings this dispatch made: a framework invariant failed, not the"
              + " compensation. The"
              + " episode stays COMPENSATING and is re-driven; a refusal that persists is"
              + " faulted for an operator once the compensation-retry give-up horizon has"
              + " passed. The command bus's refusal line, logged just before, names the"
              + " bindings it read.",
          LogSanitizer.sanitizeForLog(origin.sagaId().value()),
          commandName,
          index,
          failure);
    } else if (namingRefusal(failure) != null) {
      log.error(
          "Saga {} compensation command {} (index {}) was refused for a type name or a"
              + " registration: an event or command class has no registered name, a command class"
              + " has no decider, or a stored name is not known to the registry that reads it. The"
              + " episode stays COMPENSATING and is re-driven; a refusal that persists is faulted"
              + " for an operator once the compensation-retry give-up horizon has passed. Register"
              + " the class or the name (a renamed command keeps its stored name as a pin or an"
              + " alias), deploy, then run SagaDeadLetterReplayer.resumeFaulted for a faulted"
              + " episode.",
          LogSanitizer.sanitizeForLog(origin.sagaId().value()),
          commandName,
          index,
          failure);
    } else {
      log.warn(
          "Saga compensation command failed transiently (or was refused admission by an"
              + " interceptor veto); the episode will be retried (kept COMPENSATING), not"
              + " force-FAILED",
          failure);
    }
  }

  /** Starts the span of the compensation command at {@code index} of {@code origin}'s saga. */
  private static TraceScope startCompensation(
      StreamRuneTracing tracing, SagaOrigin origin, int index) {
    return tracing.start(
        TracingArea.SAGA,
        TraceAttributes.sagaCompensateSpanName(origin.sagaType()),
        SpanKind.INTERNAL,
        SpanAttributes.builder()
            .put(TraceAttributes.SAGA_TYPE, origin.sagaType().value())
            .put(TraceAttributes.SAGA_ID, LogSanitizer.sanitizeForTrace(origin.sagaId().value()))
            .put(TraceAttributes.SAGA_COMPENSATION_INDEX, index)
            .build());
  }

  /**
   * Whether {@code failure} proves that a compensation command attempted nothing: it was refused
   * admission ({@link #isRefusedAdmission}), its key may have been pruned while it waited ({@link
   * ReplayOutlivedItsKeyException}), or the event store refused to load its aggregate because this
   * replica is behind the stored schema ({@link
   * CommandFailureClassification#isReaderBehindStoredSchema}) — the refusal the forward path reads
   * as retry-later ({@link #isRetryLater}), met by a replica still on the previous release during a
   * rolling deployment of an event-schema change. Nothing was appended either way, and the same
   * command succeeds once the gate lifts or a replica that reads the stored version runs it, so the
   * compensation retry sweeper does not count such a re-drive toward its give-up horizon.
   */
  static boolean attemptedNothing(Throwable failure) {
    return ReplayOutlivedItsKeyException.isCauseOf(failure)
        || isRefusedAdmission(failure)
        || CommandFailureClassification.isReaderBehindStoredSchema(failure);
  }

  /**
   * Whether {@code failure}'s chain carries an ADMISSION refusal — the command was never handed to
   * its decider, so the failure says nothing about the compensation: an OPEN circuit breaker
   * ({@link CircuitBreakerOpenException}), a bus that is shutting down ({@link
   * CommandBusClosedException}), the bus's {@code executeAsync} in-flight budget being exhausted
   * ({@link CommandBusOverloadedException}), or an interceptor veto ({@link
   * SagaCommandVetoedException}, the same admission gate expressed by returning {@code false}). A
   * strict subset of {@link #isRetryLater}: a JDBC blip or a lost lock is retry-later too, but the
   * command WAS attempted.
   */
  static boolean isRefusedAdmission(Throwable failure) {
    Throwable c = failure;
    for (int depth = 0; c != null && depth < 50; depth++, c = c.getCause()) {
      if (c instanceof CircuitBreakerOpenException
          || c instanceof CommandBusClosedException
          || c instanceof CommandBusOverloadedException
          || c instanceof SagaCommandVetoedException) {
        return true;
      }
    }
    return false;
  }
}
